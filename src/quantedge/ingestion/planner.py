"""Deterministic, provider-independent historical ingestion planner.

Design guarantees:
- Half-open canonical UTC intervals `[start_time_utc, end_time_utc)` with zero overlaps or gaps.
- Explicit exclusion of future or currently unfinished candle intervals based on `as_of_utc`.
- Full-range symbol-mapping verification against `InstrumentRegistry` / `ProviderSymbolResolver`,
  splitting cleanly at specification symbol-change boundaries while failing loudly on gaps.
- Bounded windowing (`max_window_days <= capabilities`, `max_jobs`) and deterministic IDs.
- Distinguishes requested interval coverage from empirically verified market data coverage.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.ingestion.contracts import ProviderCapabilities, ProviderSymbolResolver
from quantedge.ingestion.exceptions import InvalidHistoryRequestError, InvalidSymbolError
from quantedge.market_data import (
    ExchangeCalendar,
    InstrumentNotFoundError,
    InstrumentRegistry,
    InstrumentTradingStatus,
    Timeframe,
)

_IST = ZoneInfo("Asia/Kolkata")


class SuspensionPolicy(StrEnum):
    """How `_split_symbol_segments` handles `TEMPORARILY_SUSPENDED` trading dates."""

    EXCLUDE = "EXCLUDE"
    REJECT = "REJECT"
    INCLUDE = "INCLUDE"


class SuspendedIntervalExclusion(BaseModel):
    """Explicit record of a temporarily suspended UTC range excluded from planned chunks."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    start_time_utc: datetime
    end_time_utc: datetime
    reason: str = Field(default="TEMPORARILY_SUSPENDED")


def _require_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware (UTC).")
    return value.astimezone(UTC)


def _sha256_json(payload: object) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_unfinished_candle_cutoff_utc(timeframe: Timeframe, as_of_utc: datetime) -> datetime:
    """Return exclusive upper UTC boundary excluding future or still-open candles."""
    ref_utc = _require_utc(as_of_utc, "as_of_utc")
    minutes = timeframe.minutes
    if minutes is not None:
        floored_minute = ref_utc.replace(second=0, microsecond=0)
        return floored_minute

    # Daily bars represent complete trading sessions in Asia/Kolkata (close <= 15:30 IST).
    as_of_ist = ref_utc.astimezone(_IST)
    if as_of_ist.time() >= time(15, 30):
        # Regular NSE session on as_of_ist.date() is complete; cutoff includes today's session.
        next_day = as_of_ist.date() + timedelta(days=1)
        return min(ref_utc, datetime.combine(next_day, time(0, 0), tzinfo=_IST).astimezone(UTC))
    today_midnight = datetime.combine(as_of_ist.date(), time(0, 0), tzinfo=_IST).astimezone(UTC)
    return min(ref_utc, today_midnight)


def translate_interval_to_provider_epochs(
    start_time_utc: datetime, end_time_utc: datetime
) -> tuple[int, int]:
    """Translate canonical `[start, end)` UTC bounds to inclusive `[from_epoch, to_epoch]`."""
    s_utc = _require_utc(start_time_utc, "start_time_utc")
    e_utc = _require_utc(end_time_utc, "end_time_utc")
    if e_utc <= s_utc:
        raise InvalidHistoryRequestError("end_time_utc must be strictly after start_time_utc.")
    from_epoch = int(s_utc.timestamp())
    to_epoch = max(from_epoch, int(e_utc.timestamp()) - 1)
    return from_epoch, to_epoch


class IngestionPlanSpec(BaseModel):
    """Typed, immutable input specification for deterministic historical request planning."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str = Field(min_length=1)
    dataset_version: str = Field(min_length=1)
    provider: str = Field(min_length=1)
    instrument_ids: tuple[str, ...] = Field(min_length=1)
    timeframe: Timeframe
    start_time_utc: datetime
    end_time_utc: datetime
    as_of_utc: datetime = Field(default_factory=lambda: datetime.now(UTC))
    max_window_days: int | None = Field(default=None, ge=1, le=3660)
    max_jobs: int = Field(default=500, ge=1, le=10_000)
    max_attempts_per_job: int = Field(default=3, ge=1, le=20)
    universe_provenance: str = Field(
        default="explicit_synthetic_universe_historical_constituents_unverified",
        min_length=1,
    )

    @field_validator("dataset_id", "dataset_version", "provider")
    @classmethod
    def _strip_tokens(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Identifier fields cannot be blank.")
        return stripped

    @field_validator("provider")
    @classmethod
    def _lower_provider(cls, value: str) -> str:
        return value.strip().lower()

    @field_validator("instrument_ids")
    @classmethod
    def _validate_instruments(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for raw in value:
            item = raw.strip()
            if not item:
                raise ValueError("instrument_ids entries must be non-empty.")
            if item in seen:
                raise ValueError(f"Duplicate instrument_id in plan spec: {item!r}")
            seen.add(item)
            cleaned.append(item)
        return tuple(cleaned)

    @field_validator("start_time_utc", "end_time_utc", "as_of_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: object) -> datetime:
        field_name = getattr(info, "field_name", "timestamp")
        return _require_utc(value, str(field_name))

    @model_validator(mode="after")
    def _validate_interval(self) -> IngestionPlanSpec:
        if self.end_time_utc <= self.start_time_utc:
            raise ValueError("end_time_utc must be strictly after start_time_utc.")
        return self


class PlannedIngestionJob(BaseModel):
    """Single deterministic chunk job emitted by the ingestion planner."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    job_id: str = Field(min_length=8)
    plan_id: str = Field(min_length=8)
    dedupe_key: str = Field(min_length=64, max_length=64)
    dataset_id: str
    dataset_version: str
    provider: str
    instrument_id: str
    provider_symbol: str
    timeframe: Timeframe
    start_time_utc: datetime
    end_time_utc: datetime
    provider_range_from_epoch: int
    provider_range_to_epoch: int
    max_attempts: int = Field(ge=1)


class IngestionPlan(BaseModel):
    """Immutable planned execution manifest distinguishing requested vs verified coverage."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str = Field(min_length=8)
    spec: IngestionPlanSpec
    effective_end_time_utc: datetime
    resolved_window_days: int = Field(ge=1)
    coverage_verified: bool = Field(default=False)
    reference_snapshot_id: str | None = Field(default=None)
    excluded_suspended_intervals: tuple[SuspendedIntervalExclusion, ...] = Field(default=())
    coverage_note: str = Field(
        default=(
            "Planned jobs represent requested intervals only; historical data completeness "
            "requires empirical verification and cannot be inferred from timestamp ranges."
        )
    )
    jobs: tuple[PlannedIngestionJob, ...] = Field(min_length=1)


def _split_symbol_segments(
    *,
    registry: InstrumentRegistry,
    symbol_resolver: ProviderSymbolResolver,
    instrument_id: str,
    start_utc: datetime,
    end_utc: datetime,
    allow_suspended_intervals: bool = False,
    suspension_policy: SuspensionPolicy | None = None,
) -> tuple[list[tuple[datetime, datetime, str]], list[SuspendedIntervalExclusion]]:
    """Split `[start_utc, end_utc)` across symbol/suspension boundaries without hiding gaps."""
    resolved_policy = (
        suspension_policy
        if suspension_policy is not None
        else (SuspensionPolicy.INCLUDE if allow_suspended_intervals else SuspensionPolicy.EXCLUDE)
    )
    try:
        instrument = registry.get(instrument_id)
    except InstrumentNotFoundError as exc:
        raise InvalidSymbolError(
            f"Instrument {instrument_id!r} is missing from InstrumentRegistry."
        ) from exc

    segments: list[tuple[datetime, datetime, str]] = []
    exclusions: list[SuspendedIntervalExclusion] = []
    cursor_utc = start_utc
    end_date_inclusive = (end_utc - timedelta(microseconds=1)).astimezone(_IST).date()

    while cursor_utc < end_utc:
        cur_date = cursor_utc.astimezone(_IST).date()
        status = instrument.trading_status_on(cur_date)
        if status == InstrumentTradingStatus.PRE_LISTING:
            raise InvalidSymbolError(
                f"Instrument {instrument_id!r} was not yet listed on {cur_date.isoformat()}."
            )
        if status == InstrumentTradingStatus.DELISTED:
            raise InvalidSymbolError(
                f"Instrument {instrument_id!r} is permanently delisted "
                f"(inactive on {cur_date.isoformat()})."
            )
        if status == InstrumentTradingStatus.MERGED_TERMINATED:
            raise InvalidSymbolError(
                f"Instrument {instrument_id!r} terminated via merger on or before "
                f"{cur_date.isoformat()}; predecessor and successor histories remain separate."
            )
        if status == InstrumentTradingStatus.TEMPORARILY_SUSPENDED:
            if resolved_policy == SuspensionPolicy.REJECT:
                raise InvalidSymbolError(
                    f"Instrument {instrument_id!r} is temporarily suspended on "
                    f"{cur_date.isoformat()}."
                )
            if resolved_policy == SuspensionPolicy.EXCLUDE:
                susp_end_date = cur_date
                while susp_end_date < end_date_inclusive:
                    next_d = susp_end_date + timedelta(days=1)
                    if instrument.trading_status_on(next_d) != (
                        InstrumentTradingStatus.TEMPORARILY_SUSPENDED
                    ):
                        break
                    susp_end_date = next_d
                if susp_end_date >= end_date_inclusive:
                    susp_end_utc = end_utc
                else:
                    susp_end_utc = min(
                        end_utc,
                        datetime.combine(
                            susp_end_date + timedelta(days=1), time(0, 0), tzinfo=_IST
                        ).astimezone(UTC),
                    )
                exclusions.append(
                    SuspendedIntervalExclusion(
                        instrument_id=instrument_id,
                        start_time_utc=cursor_utc,
                        end_time_utc=susp_end_utc,
                    )
                )
                cursor_utc = susp_end_utc
                continue

        try:
            spec = instrument.specification_on(cur_date)
        except InstrumentNotFoundError as exc:
            raise InvalidSymbolError(
                f"Instrument {instrument_id!r} is inactive on {cur_date.isoformat()} within "
                f"requested [{start_utc.isoformat()}, {end_utc.isoformat()})."
            ) from exc

        seg_end_date: date = end_date_inclusive
        if spec.spec_effective_to is not None:
            seg_end_date = min(seg_end_date, spec.spec_effective_to)
        if instrument.delisting_date is not None and seg_end_date > instrument.delisting_date:
            raise InvalidSymbolError(
                f"Requested range extends past delisting_date ({instrument.delisting_date}) "
                f"for {instrument_id!r}."
            )
        check_d = cur_date + timedelta(days=1)
        while check_d <= seg_end_date:
            day_status = instrument.trading_status_on(check_d)
            if day_status == InstrumentTradingStatus.DELISTED:
                raise InvalidSymbolError(
                    f"Instrument {instrument_id!r} is permanently delisted "
                    f"(inactive on {check_d.isoformat()})."
                )
            if day_status == InstrumentTradingStatus.MERGED_TERMINATED:
                raise InvalidSymbolError(
                    f"Instrument {instrument_id!r} terminated via merger on "
                    f"{check_d.isoformat()}; predecessor and successor histories remain separate."
                )
            if day_status == InstrumentTradingStatus.TEMPORARILY_SUSPENDED:
                if resolved_policy == SuspensionPolicy.REJECT:
                    raise InvalidSymbolError(
                        f"Instrument {instrument_id!r} is temporarily suspended on "
                        f"{check_d.isoformat()}."
                    )
                if resolved_policy == SuspensionPolicy.EXCLUDE:
                    seg_end_date = check_d - timedelta(days=1)
                    break
            check_d += timedelta(days=1)

        provider_symbol = symbol_resolver.resolve_provider_symbol_for_range(
            instrument_id,
            start_date=cur_date,
            end_date=seg_end_date,
        )

        if seg_end_date >= end_date_inclusive:
            seg_end_utc = end_utc
        else:
            next_ist_midnight = datetime.combine(
                seg_end_date + timedelta(days=1), time(0, 0), tzinfo=_IST
            ).astimezone(UTC)
            seg_end_utc = min(end_utc, next_ist_midnight)

        if seg_end_utc <= cursor_utc:  # pragma: no cover - defensive guard
            raise InvalidSymbolError(f"Non-positive symbol segment for {instrument_id!r}.")

        if segments and segments[-1][2] == provider_symbol and segments[-1][1] == cursor_utc:
            prev_start, _, _ = segments[-1]
            segments[-1] = (prev_start, seg_end_utc, provider_symbol)
        else:
            segments.append((cursor_utc, seg_end_utc, provider_symbol))
        cursor_utc = seg_end_utc

    if not segments:
        raise InvalidSymbolError(
            f"Entire requested interval for {instrument_id!r} is unavailable due to temporary "
            "suspension."
        )
    return segments, exclusions


class IngestionPlanner:
    """Builds deterministic, gap-free, bounded ingestion plans from typed inputs."""

    def build_plan(
        self,
        *,
        spec: IngestionPlanSpec,
        capabilities: ProviderCapabilities,
        registry: InstrumentRegistry,
        symbol_resolver: ProviderSymbolResolver,
        calendar: ExchangeCalendar | None = None,
        require_verified_calendar: bool = False,
        allow_suspended_intervals: bool = False,
        suspension_policy: SuspensionPolicy | None = None,
        reference_snapshot_id: str | None = None,
    ) -> IngestionPlan:
        """Validate capabilities, exclude unfinished intervals, verify symbols, and chunk."""
        if capabilities.provider_name.strip().lower() != spec.provider:
            raise InvalidHistoryRequestError(
                f"Provider mismatch: spec expects {spec.provider!r}, capabilities belong to "
                f"{capabilities.provider_name!r}."
            )
        if spec.timeframe not in capabilities.supported_timeframes:
            raise InvalidHistoryRequestError(
                f"Provider {spec.provider!r} does not support timeframe {spec.timeframe.value!r}."
            )

        cap_max_days = (
            capabilities.max_intraday_days_per_request
            if spec.timeframe.minutes is not None
            else capabilities.max_daily_days_per_request
        )
        window_days = spec.max_window_days if spec.max_window_days is not None else cap_max_days
        if window_days > cap_max_days:
            raise InvalidHistoryRequestError(
                f"Configured max_window_days ({window_days}) exceeds provider "
                f"{spec.provider!r} {spec.timeframe.value} limit ({cap_max_days})."
            )

        cutoff_utc = compute_unfinished_candle_cutoff_utc(spec.timeframe, spec.as_of_utc)
        effective_end = min(spec.end_time_utc, cutoff_utc)
        if effective_end <= spec.start_time_utc:
            raise InvalidHistoryRequestError(
                "Requested interval contains no completed candles before cutoff "
                f"({cutoff_utc.isoformat()})."
            )

        if require_verified_calendar:
            if calendar is None:
                raise InvalidHistoryRequestError(
                    "Authoritative ExchangeCalendar required when require_verified_calendar=True."
                )
            start_ist = spec.start_time_utc.astimezone(_IST).date()
            end_ist = (effective_end - timedelta(microseconds=1)).astimezone(_IST).date()
            cal_ok, missing_dates = calendar.has_full_coverage(start_ist, end_ist)
            if not cal_ok:
                preview = ", ".join(d.isoformat() for d in missing_dates[:5])
                raise InvalidHistoryRequestError(
                    f"Missing ExchangeCalendar coverage for {len(missing_dates)} dates "
                    f"(sample: {preview})."
                )

        for inst_id in spec.instrument_ids:
            try:
                inst = registry.get(inst_id)
            except InstrumentNotFoundError as exc:
                raise InvalidSymbolError(f"Unknown instrument_id in plan: {inst_id!r}") from exc
            if inst.instrument_type not in capabilities.supported_instrument_types:
                raise InvalidHistoryRequestError(
                    f"Provider {spec.provider!r} does not support instrument type "
                    f"{inst.instrument_type.value!r} ({inst_id!r})."
                )

        plan_payload = {
            "dataset_id": spec.dataset_id,
            "dataset_version": spec.dataset_version,
            "provider": spec.provider,
            "instrument_ids": sorted(spec.instrument_ids),
            "timeframe": spec.timeframe.value,
            "start_time_utc": spec.start_time_utc.isoformat(),
            "effective_end_time_utc": effective_end.isoformat(),
            "window_days": window_days,
        }
        plan_id = f"plan_{_sha256_json(plan_payload)[:16]}"

        window_delta = timedelta(days=window_days)
        jobs: list[PlannedIngestionJob] = []
        excluded_intervals: list[SuspendedIntervalExclusion] = []

        for inst_id in sorted(spec.instrument_ids):
            segments, inst_exclusions = _split_symbol_segments(
                registry=registry,
                symbol_resolver=symbol_resolver,
                instrument_id=inst_id,
                start_utc=spec.start_time_utc,
                end_utc=effective_end,
                allow_suspended_intervals=allow_suspended_intervals,
                suspension_policy=suspension_policy,
            )
            excluded_intervals.extend(inst_exclusions)
            for seg_start, seg_end, provider_symbol in segments:
                cursor = seg_start
                while cursor < seg_end:
                    chunk_end = min(seg_end, cursor + window_delta)
                    epoch_from, epoch_to = translate_interval_to_provider_epochs(cursor, chunk_end)
                    dedupe_key = _sha256_json(
                        {
                            "dataset_id": spec.dataset_id,
                            "dataset_version": spec.dataset_version,
                            "provider": spec.provider,
                            "instrument_id": inst_id,
                            "timeframe": spec.timeframe.value,
                            "start_time_utc": cursor.isoformat(),
                            "end_time_utc": chunk_end.isoformat(),
                        }
                    )
                    job_id = f"job_{_sha256_json({'plan_id': plan_id, 'd': dedupe_key})[:16]}"
                    jobs.append(
                        PlannedIngestionJob(
                            job_id=job_id,
                            plan_id=plan_id,
                            dedupe_key=dedupe_key,
                            dataset_id=spec.dataset_id,
                            dataset_version=spec.dataset_version,
                            provider=spec.provider,
                            instrument_id=inst_id,
                            provider_symbol=provider_symbol,
                            timeframe=spec.timeframe,
                            start_time_utc=cursor,
                            end_time_utc=chunk_end,
                            provider_range_from_epoch=epoch_from,
                            provider_range_to_epoch=epoch_to,
                            max_attempts=spec.max_attempts_per_job,
                        )
                    )
                    if len(jobs) > spec.max_jobs:
                        raise InvalidHistoryRequestError(
                            f"Planned job count exceeded bounded limit max_jobs={spec.max_jobs}."
                        )
                    cursor = chunk_end

        return IngestionPlan(
            plan_id=plan_id,
            spec=spec,
            effective_end_time_utc=effective_end,
            resolved_window_days=window_days,
            coverage_verified=False,
            reference_snapshot_id=reference_snapshot_id,
            excluded_suspended_intervals=tuple(excluded_intervals),
            jobs=tuple(jobs),
        )
