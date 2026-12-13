"""Controlled 20-day historical ingestion pilot specification and FYERS governance mapping.

Phase 1C.5A keeps real provider execution (`ingestion_allow_real_provider_execution`),
real archival (`ingestion_allow_real_provider_archival`), and live trading (`LIVE`)
strictly blocked by default. This module defines:
- Explicit written-response mapping checklist for FYERS licensing and data semantics.
- Configuration loader for `configs/pilot_fyers_standard.toml`.
- Deterministic offline preflight validator checking calendar coverage, registry
  symbol mappings across the pilot window, authentication readiness, quota headroom,
  governance gates, and abort conditions.
"""

from __future__ import annotations

import re
import tomllib
from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.core.config import AppSettings, FyersPlan
from quantedge.ingestion.contracts import (
    AuthenticationState,
    AuthStatus,
    ProviderCapabilities,
    RegistrySymbolResolver,
)
from quantedge.ingestion.planner import IngestionPlan, IngestionPlanner, IngestionPlanSpec
from quantedge.ingestion.rate_limiter import PersistentSQLiteRateLimiter
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SettlementType,
    Timeframe,
)
from quantedge.reference_data import SourceGovernanceRecord, VerificationStatus
from quantedge.reference_data.contracts import ProviderFindingStatus, ProviderGovernanceFinding
from quantedge.reference_data.governance import (
    FYERS_FOLLOWUP_REFERENCE,
    FYERS_WRITTEN_DATE,
    FYERS_WRITTEN_REFERENCE,
    fyers_confirmed_governance,
)

_SAFE_NAME_REGEX = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def _validate_pilot_token(value: str, *, field_name: str) -> str:
    stripped = value.strip()
    if not stripped or not _SAFE_NAME_REGEX.fullmatch(stripped):
        raise ValueError(
            f"{field_name} must be 1..64 safe token characters [A-Za-z0-9._-], got {value!r}."
        )
    return stripped


class FyersGovernancePermissionKey(StrEnum):
    """Granular FYERS licensing and semantic confirmation items (Phase 1C.5A Section 7)."""

    PAPER_OR_VIRTUAL_TRADING = "PAPER_OR_VIRTUAL_TRADING"
    SEPARATE_ACTIVATION_REQUIRED = "SEPARATE_ACTIVATION_REQUIRED"
    EQUITY_PRICE_ADJUSTMENT = "EQUITY_PRICE_ADJUSTMENT"
    RETROSPECTIVE_REVISIONS = "RETROSPECTIVE_REVISIONS"
    REALTIME_PAPER_RESTRICTION_SCOPE = "REALTIME_PAPER_RESTRICTION_SCOPE"
    CROSS_BROKER_SIGNALS = "CROSS_BROKER_SIGNALS"
    CROSS_BROKER_DERIVED_MODELS = "CROSS_BROKER_DERIVED_MODELS"
    LOCAL_HISTORICAL_STORAGE = "LOCAL_HISTORICAL_STORAGE"
    RETENTION_POST_SUBSCRIPTION_EXPIRY = "RETENTION_POST_SUBSCRIPTION_EXPIRY"
    PERSONAL_BACKTESTING_AND_ML = "PERSONAL_BACKTESTING_AND_ML"
    PRIVATE_CLOUD_STORAGE = "PRIVATE_CLOUD_STORAGE"
    RAW_PRICE_AVAILABILITY = "RAW_PRICE_AVAILABILITY"
    CORPORATE_ACTION_ADJUSTMENT_METHOD = "CORPORATE_ACTION_ADJUSTMENT_METHOD"
    HISTORICAL_VOLUME_ADJUSTMENT = "HISTORICAL_VOLUME_ADJUSTMENT"
    POST_CLOSE_CANDLE_INTERPRETATION = "POST_CLOSE_CANDLE_INTERPRETATION"


class FyersGovernanceChecklistItem(BaseModel):
    """Maps one expected written response from FYERS to QuantEdge governance flags."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    permission_key: FyersGovernancePermissionKey
    question_for_fyers: str = Field(min_length=1)
    verified: bool = Field(default=False)
    finding_status: ProviderFindingStatus | None = None
    written_response_date: date | None = None
    answer_summary: str = Field(default="PENDING_WRITTEN_RESPONSE")
    written_reference_id: str | None = Field(default=None)
    verified_at_utc: datetime | None = Field(default=None)
    maps_to_storage_governance_fields: tuple[str, ...]
    maps_to_reference_governance_fields: tuple[str, ...] = Field(default=())
    maps_to_readiness_effect: str = Field(min_length=1)
    pilot_blocking_if_false: bool = Field(default=True)

    @property
    def supports_operational_approval(self) -> bool:
        if not self.verified:
            return False
        if self.permission_key == FyersGovernancePermissionKey.RETENTION_POST_SUBSCRIPTION_EXPIRY:
            # The confirmed Prime-only finding cannot authorize the generic archival gate.
            return self.finding_status is None
        return self.finding_status in (None, ProviderFindingStatus.CONFIRMED)

    @model_validator(mode="after")
    def _require_written_evidence_when_verified(self) -> FyersGovernanceChecklistItem:
        if self.verified and (
            self.written_reference_id is None or not self.written_reference_id.strip()
        ):
            raise ValueError(
                f"{self.permission_key.value} cannot be marked verified=True without a "
                "non-empty written_reference_id."
            )
        if self.verified and self.verified_at_utc is None and self.written_response_date is None:
            raise ValueError(
                f"{self.permission_key.value} requires a dated written response when verified=True."
            )
        return self


def fyers_approval_mapping_checklist() -> tuple[FyersGovernanceChecklistItem, ...]:
    """Return the written findings alongside the existing operational checklist."""
    templates = (
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.LOCAL_HISTORICAL_STORAGE,
            question_for_fyers=(
                "Does FYERS API v3 Standard allow storing retrieved historical OHLCV candles "
                "in a private local research database for single-user quantitative analysis?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("fyers_licensing_verified",),
            maps_to_reference_governance_fields=("local_storage_approved",),
            maps_to_readiness_effect=(
                "Required for real provider archival (`ingestion_allow_real_provider_archival`) "
                "and REPRODUCIBLE_BACKTEST / POINT_IN_TIME / EXECUTION_SIM readiness."
            ),
            pilot_blocking_if_false=True,
        ),
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.RETENTION_POST_SUBSCRIPTION_EXPIRY,
            question_for_fyers=(
                "If an API subscription lapses or ends, may previously downloaded historical "
                "candles remain archived locally, or must they be purged?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("fyers_licensing_verified",),
            maps_to_reference_governance_fields=("historical_retrieval_approved",),
            maps_to_readiness_effect=(
                "Governs post-subscription retention policy and multi-year research archives."
            ),
            pilot_blocking_if_false=True,
        ),
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.PERSONAL_BACKTESTING_AND_ML,
            question_for_fyers=(
                "Are personal offline backtesting, statistical modeling, and non-redistributed "
                "ML feature generation explicitly permitted outputs under API v3 terms?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("fyers_licensing_verified",),
            maps_to_reference_governance_fields=("derived_research_approved",),
            maps_to_readiness_effect=(
                "Gates downstream strategy research and ML dataset promotion beyond exploratory."
            ),
            pilot_blocking_if_false=True,
        ),
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.PRIVATE_CLOUD_STORAGE,
            question_for_fyers=(
                "Is encrypted single-owner private cloud VPS storage permitted for backups "
                "and automated research execution, distinct from public redistribution?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("fyers_licensing_verified",),
            maps_to_reference_governance_fields=("notes",),
            maps_to_readiness_effect=(
                "Must remain False for cloud deployment planning until explicitly confirmed."
            ),
            pilot_blocking_if_false=False,
        ),
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.RAW_PRICE_AVAILABILITY,
            question_for_fyers=(
                "Does `/data/history` expose unadjusted raw historical prices/volumes, or only "
                "corporate-action-adjusted series?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("raw_execution_prices_available",),
            maps_to_readiness_effect=(
                "Strictly gates `EXECUTION_PRICE_SIMULATION` readiness and fill-realism claims."
            ),
            pilot_blocking_if_false=False,
        ),
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.CORPORATE_ACTION_ADJUSTMENT_METHOD,
            question_for_fyers=(
                "Which corporate actions (splits, bonuses, rights, dividends, demergers) are "
                "retroactively adjusted in FYERS `/data/history`, and using what formulas?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("cash_dividend_adjustment_verified",),
            maps_to_readiness_effect=(
                "Keeps `AdjustmentStatus.UNVERIFIED` until written rules confirm split/bonus/"
                "dividend treatment; blocks `SPLIT_ADJUSTED` and `TOTAL_RETURN` promotion."
            ),
            pilot_blocking_if_false=False,
        ),
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.HISTORICAL_VOLUME_ADJUSTMENT,
            question_for_fyers=(
                "Across splits and bonuses, are historical equity volumes scaled inversely to "
                "price ratios or left unadjusted as originally traded share counts?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("cash_dividend_adjustment_verified",),
            maps_to_readiness_effect=(
                "Affects turnover/liquidity filters and slippage estimation across historical "
                "corporate-action events."
            ),
            pilot_blocking_if_false=False,
        ),
        FyersGovernanceChecklistItem(
            permission_key=FyersGovernancePermissionKey.POST_CLOSE_CANDLE_INTERPRETATION,
            question_for_fyers=(
                "What market activity generates observed `15:30-15:39 IST` 1-minute candles "
                "returned by FYERS `/data/history` (e.g., NSE closing session `15:40-16:00` "
                "or post-close settlement ticks)?"
            ),
            verified=False,
            maps_to_storage_governance_fields=("official_nse_calendar_verified",),
            maps_to_readiness_effect=(
                "Determines whether 15:30-15:39 bars are quarantined/excluded from "
                "regular-session Silver datasets or retained with verified closing-session "
                "semantics."
            ),
            pilot_blocking_if_false=False,
        ),
    )

    by_key = {item.permission_key: item for item in templates}
    results = []
    for finding in fyers_confirmed_governance().provider_findings:
        key = FyersGovernancePermissionKey(finding.topic)
        template = by_key.get(key)
        results.append(
            FyersGovernanceChecklistItem(
                permission_key=key,
                question_for_fyers=template.question_for_fyers if template else finding.topic,
                verified=finding.status != ProviderFindingStatus.UNRESOLVED,
                finding_status=finding.status,
                answer_summary=finding.summary,
                written_reference_id=f"{FYERS_WRITTEN_REFERENCE}; {FYERS_FOLLOWUP_REFERENCE}",
                written_response_date=FYERS_WRITTEN_DATE,
                maps_to_storage_governance_fields=(),
                maps_to_reference_governance_fields=template.maps_to_reference_governance_fields
                if template
                else (),
                maps_to_readiness_effect="Scoped evidence. Operational approval is separate.",
                pilot_blocking_if_false=template.pilot_blocking_if_false if template else False,
            )
        )
    return tuple(results)


def map_fyers_checklist_to_source_governance(
    items: Sequence[FyersGovernanceChecklistItem],
) -> SourceGovernanceRecord:
    """Derive `SourceGovernanceRecord` strictly from attested checklist items."""
    by_key = {item.permission_key: item for item in items}

    def _is_ok(key: FyersGovernancePermissionKey) -> bool:
        item = by_key.get(key)
        return item is not None and item.supports_operational_approval

    local_ok = _is_ok(FyersGovernancePermissionKey.LOCAL_HISTORICAL_STORAGE)
    retention_ok = _is_ok(FyersGovernancePermissionKey.RETENTION_POST_SUBSCRIPTION_EXPIRY)
    research_ok = _is_ok(FyersGovernancePermissionKey.PERSONAL_BACKTESTING_AND_ML)
    cloud_ok = _is_ok(FyersGovernancePermissionKey.PRIVATE_CLOUD_STORAGE)
    licensing_verified = local_ok and retention_ok and research_ok

    all_refs = tuple(
        sorted(
            {
                item.written_reference_id
                for item in by_key.values()
                if item.verified and item.written_reference_id is not None
            }
        )
    )
    latest_verified_at = max(
        (i.verified_at_utc for i in by_key.values() if i.verified_at_utc is not None),
        default=None,
    )
    return SourceGovernanceRecord(
        schema_version="1.1.0" if any(i.finding_status for i in items) else "1.0.0",
        provider_findings=tuple(
            ProviderGovernanceFinding(
                topic=i.permission_key.value, status=i.finding_status, summary=i.answer_summary
            )
            for i in items
            if i.finding_status is not None
        ),
        written_response_date=max(
            (i.written_response_date for i in items if i.written_response_date), default=None
        ),
        source_id="fyers",
        source_name="FYERS API v3",
        verification_status=(
            VerificationStatus.VERIFIED
            if licensing_verified and latest_verified_at
            else (
                VerificationStatus.PARTIALLY_VERIFIED if all_refs else VerificationStatus.UNVERIFIED
            )
        ),
        historical_retrieval_approved=local_ok and retention_ok,
        local_storage_approved=local_ok,
        derived_research_approved=research_ok and local_ok,
        permission_evidence=all_refs,
        verified_at_utc=latest_verified_at,
        notes=(
            f"private_cloud_verified={cloud_ok}; "
            "post_close_verified="
            f"{_is_ok(FyersGovernancePermissionKey.POST_CLOSE_CANDLE_INTERPRETATION)}"
        ),
    )


class ControlledPilotInstrument(BaseModel):
    """Instrument specification entry inside `configs/pilot_fyers_standard.toml`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    symbol: str = Field(min_length=1)
    instrument_type: InstrumentType
    fyers_symbol: str = Field(min_length=1)
    lot_size: int = Field(default=1, ge=1)
    tick_size: Decimal = Field(default=Decimal("0.05"), gt=Decimal("0"))
    is_tradable: bool


class PilotAbortConditions(BaseModel):
    """Explicit fail-closed thresholds halting pilot execution on unsafe conditions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    abort_on_auth_failure: bool = Field(default=True)
    abort_on_plan_restriction: bool = Field(default=True)
    abort_on_unverified_calendar: bool = Field(default=True)
    abort_on_missing_governance_approval: bool = Field(default=True)
    abort_on_quota_exhaustion: bool = Field(default=True)
    max_consecutive_provider_failures: int = Field(default=3, ge=1, le=25)
    max_quarantine_rate_pct: float = Field(default=5.0, ge=0.0, le=100.0)
    max_unresolved_missing_rate_pct: float = Field(default=5.0, ge=0.0, le=100.0)


class ControlledPilotSpec(BaseModel):
    """Declarative specification for the bounded 20-trading-session FYERS Standard pilot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pilot_name: str
    dataset_id: str
    dataset_version: str
    compacted_version: str
    provider: str = Field(default="fyers")
    provider_plan: FyersPlan = Field(default=FyersPlan.STANDARD)
    trading_sessions_target: int = Field(default=20, ge=1, le=60)
    timeframes: tuple[Timeframe, ...] = Field(default=(Timeframe.M1, Timeframe.D1))
    adjustment_status: AdjustmentStatus = Field(default=AdjustmentStatus.UNVERIFIED)
    post_close_policy: str = Field(default="QUARANTINE_OR_EXCLUDE_POST_CLOSE")
    start_date_ist: date | None = Field(default=None)
    end_date_ist: date | None = Field(default=None)
    max_http_attempts: int = Field(default=200, ge=1, le=4_000)
    rate_limit_per_second: int = Field(default=4, ge=1, le=10)
    rate_limit_per_minute: int = Field(default=40, ge=1, le=500)
    rate_limit_per_day: int = Field(default=4_000, ge=1, le=500_000)
    require_verified_calendar: bool = Field(default=True)
    require_reference_snapshot: bool = Field(default=True)
    require_governance_approval: bool = Field(default=True)
    require_daily_auth_valid: bool = Field(default=True)
    allow_real_provider_execution: bool = Field(default=False)
    allow_real_provider_archival: bool = Field(default=False)
    abort_conditions: PilotAbortConditions = Field(default_factory=PilotAbortConditions)
    instruments: tuple[ControlledPilotInstrument, ...]

    @field_validator("pilot_name", "dataset_id", "dataset_version", "compacted_version", "provider")
    @classmethod
    def _validate_tokens(cls, value: str, info: Any) -> str:
        return _validate_pilot_token(value, field_name=str(info.field_name))

    @model_validator(mode="after")
    def _validate_dates_and_instruments(self) -> ControlledPilotSpec:
        if (self.start_date_ist is None) != (self.end_date_ist is None):
            raise ValueError("start_date_ist and end_date_ist must both be set or both omitted.")
        if (
            self.start_date_ist is not None
            and self.end_date_ist is not None
            and self.end_date_ist < self.start_date_ist
        ):
            raise ValueError("end_date_ist must be >= start_date_ist.")
        if not self.instruments:
            raise ValueError("Pilot specification requires at least one instrument.")
        ids = [inst.instrument_id for inst in self.instruments]
        if len(set(ids)) != len(ids):
            raise ValueError("Duplicate instrument_id entries in pilot specification.")
        return self

    def build_instrument_registry(
        self, *, effective_from: date = date(2020, 1, 1)
    ) -> InstrumentRegistry:
        """Build an `InstrumentRegistry` with configured FYERS symbol mappings."""
        items: list[Instrument] = []
        for entry in self.instruments:
            segment = (
                MarketSegment.INDEX
                if entry.instrument_type == InstrumentType.INDEX
                else MarketSegment.CM
            )
            settlement = (
                SettlementType.NONE
                if entry.instrument_type == InstrumentType.INDEX
                else SettlementType.PHYSICAL
            )
            spec = InstrumentSpecification(
                spec_effective_from=effective_from,
                lot_size=entry.lot_size,
                tick_size=entry.tick_size,
                is_tradable=entry.is_tradable,
                provider_symbols={self.provider: entry.fyers_symbol},
            )
            items.append(
                Instrument(
                    instrument_id=entry.instrument_id,
                    instrument_type=entry.instrument_type,
                    exchange=Exchange.NSE,
                    segment=segment,
                    symbol=entry.symbol,
                    settlement_type=settlement,
                    listing_date=effective_from,
                    specifications=(spec,),
                )
            )
        return InstrumentRegistry.from_instruments(items)


def load_pilot_spec(
    path: Path = Path("configs/pilot_fyers_standard.toml"),
) -> ControlledPilotSpec:
    """Load and validate `ControlledPilotSpec` from a non-secret TOML configuration file."""
    with path.open("rb") as handle:
        raw = tomllib.load(handle)
    pilot_section = dict(raw.get("pilot", {}))
    for date_key in ("start_date_ist", "end_date_ist"):
        val = pilot_section.get(date_key)
        if val == "" or val is None:
            pilot_section[date_key] = None
        elif isinstance(val, str):
            pilot_section[date_key] = date.fromisoformat(val)
    return ControlledPilotSpec.model_validate(pilot_section)


class PilotPreflightReport(BaseModel):
    """Typed gate-check summary deciding whether pilot execution is cleared or blocked."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pilot_name: str
    is_mocked_rehearsal: bool
    real_execution_allowed: bool
    real_archival_allowed: bool
    date_range_configured: bool
    start_date_ist: date | None
    end_date_ist: date | None
    calendar_full_coverage: bool
    verified_trading_days_count: int = Field(ge=0)
    missing_calendar_dates: tuple[date, ...]
    registry_resolved_count: int = Field(ge=0)
    reference_snapshot_id: str | None = Field(default=None)
    auth_status: AuthStatus
    quota_remaining_24h: int = Field(ge=0)
    planned_jobs_total: int = Field(ge=0)
    planned_plans: tuple[IngestionPlan, ...]
    max_http_attempts: int = Field(ge=1)
    governance_items_verified: int = Field(ge=0)
    governance_items_total: int = Field(ge=1)
    governance_approved_for_real_archival: bool
    cleared_to_run: bool
    blocking_reasons: tuple[str, ...]


def evaluate_pilot_preflight(
    spec: ControlledPilotSpec,
    *,
    settings: AppSettings,
    calendar: ExchangeCalendar,
    registry: InstrumentRegistry,
    capabilities: ProviderCapabilities,
    auth_state: AuthenticationState | None = None,
    rate_limiter: PersistentSQLiteRateLimiter | None = None,
    governance_checklist: Sequence[FyersGovernanceChecklistItem] | None = None,
    reference_snapshot_id: str | None = None,
    start_date_ist: date | None = None,
    end_date_ist: date | None = None,
    as_of_utc: datetime | None = None,
    is_mocked_rehearsal: bool = False,
) -> PilotPreflightReport:
    """Evaluate all safety, calendar, quota, registry, auth, and governance gates for the pilot.

    If `is_mocked_rehearsal=False`, real provider execution and archival gates are
    enforced strictly against `AppSettings` and written FYERS governance approvals.
    """
    eff_start = start_date_ist or spec.start_date_ist
    eff_end = end_date_ist or spec.end_date_ist
    now_ref = as_of_utc or datetime.now(UTC)

    checklist = tuple(governance_checklist or fyers_approval_mapping_checklist())
    gov_verified_cnt = sum(1 for item in checklist if item.verified)
    pilot_gov_ok = all(
        item.supports_operational_approval for item in checklist if item.pilot_blocking_if_false
    )

    reasons: list[str] = []

    if not is_mocked_rehearsal:
        if not settings.ingestion_allow_real_provider_execution:
            reasons.append(
                "Real provider execution is locked "
                "(`ingestion_allow_real_provider_execution=false`)."
            )
        if not settings.ingestion_allow_real_provider_archival:
            reasons.append(
                "Real provider archival is locked (`ingestion_allow_real_provider_archival=false`)."
            )
        if not spec.allow_real_provider_execution or not spec.allow_real_provider_archival:
            reasons.append("Pilot config keeps real provider execution/archival disabled.")

    if eff_start is None or eff_end is None:
        reasons.append(
            "Pilot start_date_ist / end_date_ist are unset; configure explicit completed trading "
            "session dates after verified NSE calendar import."
        )
        full_cal = False
        trading_days: tuple[date, ...] = ()
        missing_dates: tuple[date, ...] = ()
    else:
        full_cal, missing_raw = calendar.has_full_coverage(eff_start, eff_end)
        missing_dates = tuple(missing_raw)
        trading_days = tuple(
            d for d in calendar.verified_trading_dates() if eff_start <= d <= eff_end
        )
        if spec.require_verified_calendar and not full_cal:
            reasons.append(
                f"Calendar lacks full verified coverage ({len(missing_dates)} missing date(s))."
            )
        if len(trading_days) != spec.trading_sessions_target:
            reasons.append(
                f"Expected exactly {spec.trading_sessions_target} verified trading sessions, "
                f"found {len(trading_days)}."
            )

    if spec.require_reference_snapshot and (
        reference_snapshot_id is None or not reference_snapshot_id.strip()
    ):
        reasons.append("Required ReferenceSnapshot identity is missing.")

    eff_auth = auth_state.status if auth_state is not None else AuthStatus.UNAUTHENTICATED
    if spec.require_daily_auth_valid and eff_auth != AuthStatus.AUTHENTICATED:
        reasons.append(f"Provider authentication is {eff_auth.value}; AUTHENTICATED required.")

    if not is_mocked_rehearsal and spec.require_governance_approval and not pilot_gov_ok:
        unverified = [
            i.permission_key.value
            for i in checklist
            if i.pilot_blocking_if_false and not i.supports_operational_approval
        ]
        reasons.append(f"Pending written FYERS governance approvals: {unverified}")

    quota_rem = (
        rate_limiter.quota_status().remaining_24h
        if rate_limiter is not None
        else spec.rate_limit_per_day
    )

    resolver = RegistrySymbolResolver(registry, provider_name=spec.provider)
    resolved_count = 0
    inst_ids = tuple(entry.instrument_id for entry in spec.instruments)
    if eff_start is not None and eff_end is not None:
        for iid in inst_ids:
            try:
                symbol = resolver.resolve_provider_symbol_for_range(
                    iid, start_date=eff_start, end_date=eff_end
                )
                if symbol:
                    resolved_count += 1
            except Exception as exc:
                reasons.append(f"Symbol resolution failed for {iid}: {exc}")

    plans: list[IngestionPlan] = []
    if eff_start is not None and eff_end is not None and resolved_count == len(inst_ids):
        start_utc = datetime.combine(eff_start, time(9, 15), tzinfo=IST).astimezone(UTC)
        end_utc = datetime.combine(eff_end, time(15, 30), tzinfo=IST).astimezone(UTC)
        if as_of_utc is None:
            now_ref = end_utc + timedelta(hours=2)
        for tf in spec.timeframes:
            plan_spec = IngestionPlanSpec(
                dataset_id=spec.dataset_id,
                dataset_version=spec.dataset_version,
                provider=spec.provider,
                instrument_ids=inst_ids,
                timeframe=tf,
                start_time_utc=start_utc,
                end_time_utc=end_utc,
                as_of_utc=now_ref,
                max_attempts_per_job=3,
            )
            plans.append(
                IngestionPlanner().build_plan(
                    spec=plan_spec,
                    capabilities=capabilities,
                    registry=registry,
                    symbol_resolver=resolver,
                )
            )

    planned_jobs_total = sum(len(p.jobs) for p in plans)
    if planned_jobs_total > spec.max_http_attempts:
        reasons.append(
            f"Planned jobs ({planned_jobs_total}) exceed pilot max_http_attempts "
            f"({spec.max_http_attempts})."
        )
    if planned_jobs_total > quota_rem:
        reasons.append(
            f"Planned jobs ({planned_jobs_total}) exceed remaining daily quota ({quota_rem})."
        )

    return PilotPreflightReport(
        pilot_name=spec.pilot_name,
        is_mocked_rehearsal=is_mocked_rehearsal,
        real_execution_allowed=settings.ingestion_allow_real_provider_execution,
        real_archival_allowed=settings.ingestion_allow_real_provider_archival,
        date_range_configured=(eff_start is not None and eff_end is not None),
        start_date_ist=eff_start,
        end_date_ist=eff_end,
        calendar_full_coverage=full_cal,
        verified_trading_days_count=len(trading_days),
        missing_calendar_dates=missing_dates,
        registry_resolved_count=resolved_count,
        reference_snapshot_id=reference_snapshot_id,
        auth_status=eff_auth,
        quota_remaining_24h=quota_rem,
        planned_jobs_total=planned_jobs_total,
        planned_plans=tuple(plans),
        max_http_attempts=spec.max_http_attempts,
        governance_items_verified=gov_verified_cnt,
        governance_items_total=len(checklist),
        governance_approved_for_real_archival=pilot_gov_ok,
        cleared_to_run=(len(reasons) == 0),
        blocking_reasons=tuple(reasons),
    )
