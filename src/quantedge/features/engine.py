"""Bounded rolling windows over causal candle batches."""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from itertools import groupby, pairwise
from math import sqrt
from operator import attrgetter
from typing import cast

from quantedge.features.advanced import AdvancedState, Outcome, result, unavailable
from quantedge.features.alignment import AlignmentState
from quantedge.features.contracts import (
    ADVANCED_KINDS,
    DEPENDENT_KINDS,
    DIRECTIONAL_KINDS,
    OHLC_KINDS,
    ROLLING_PRICE_KINDS,
    VOLUME_KINDS,
    FeatureBatch,
    FeatureConfig,
    FeatureKind,
    FeatureManifest,
    FeatureObservation,
    FeatureSource,
    FeatureSpec,
    FeatureStatus,
    FeatureValue,
    OHLCFeatureObservation,
    VolumeFeatureObservation,
    feature_digest,
)
from quantedge.features.indicators import IndicatorState
from quantedge.features.output import FeatureView
from quantedge.features.regime_contracts import RegimeObservation
from quantedge.features.regimes import RegimeState
from quantedge.market_data import (
    INT64_MAX,
    IST,
    PRICE_SCALE,
    AdjustmentStatus,
    AvailabilitySource,
    DataQualityFlag,
    ExchangeCalendar,
    SessionSchedule,
    SessionType,
    Timeframe,
)

Key = tuple[str, Timeframe]
Bounds = tuple[datetime, datetime]
_EXCLUDED_FLAGS = frozenset(
    {
        DataQualityFlag.POST_CLOSE_SESSION.value,
        DataQualityFlag.CLOSING_AUCTION_SESSION.value,
        DataQualityFlag.UNRESOLVED_CLOSING_AUCTION.value,
        DataQualityFlag.UNKNOWN_SESSION_BAR.value,
        DataQualityFlag.UNVERIFIED_CALENDAR_DATE.value,
    }
)


@dataclass(slots=True)
class _Window:
    capacity: int
    values: deque[tuple[int, bool]] = field(default_factory=deque)
    total: int = 0
    estimated: int = 0
    squares: int = 0

    def append(self, close: int, estimated: bool) -> None:
        if len(self.values) == self.capacity:
            previous, was_estimated = self.values.popleft()
            self.total -= previous
            self.squares -= previous**2
            self.estimated -= was_estimated
        self.values.append((close, estimated))
        self.total += close
        self.squares += close**2
        self.estimated += estimated


@dataclass(slots=True)
class _Stream:
    windows: dict[int, _Window]
    indicators: IndicatorState | None
    last_open: datetime
    last_close: datetime
    session_bounds: Bounds | None
    session: SessionSchedule | None
    advanced: AdvancedState | None = None
    gap_close: tuple[int, bool] | None = None

    def reset(self) -> None:
        if self.advanced is not None:
            self.advanced.reset()
        if self.indicators is not None:
            self.indicators.reset()
        for window in self.windows.values():
            window.values.clear()
            window.total = 0
            window.squares = 0
            window.estimated = 0


def _calendar_digest(calendar: ExchangeCalendar, source: FeatureSource) -> str:
    first = source.start_time_utc.astimezone(IST).date()
    last = source.end_time_utc.astimezone(IST).date()
    return feature_digest(
        [
            entry.model_dump(mode="json")
            for offset in range((last - first).days + 1)
            for entry in calendar.revisions_for(first + timedelta(days=offset))
            if entry.availability_time_utc is not None
            and entry.availability_time_utc <= source.end_time_utc
        ]
    )


class FeatureEngine:
    """Replay-ordered updates, with storage bounded by configured series and lookbacks."""

    def __init__(self, *, config: FeatureConfig, source: FeatureSource, calendar: ExchangeCalendar):
        if any(spec.adjustment_status != source.adjustment_status for spec in config.specs):
            raise ValueError("Feature specification adjustment basis must match its dataset.")
        risk = (
            "retrospective_or_unverified_basis"
            if source.adjustment_status != AdjustmentStatus.RAW
            else None
        )
        # The literal is a limitation carried with the source, never a readiness grant.
        self.manifest = FeatureManifest(
            source=source,
            config=config,
            calendar_digest=_calendar_digest(calendar, source),
            adjusted_history_limitation=risk,
        )
        self._manifest_id = self.manifest.manifest_id
        self._calendar = calendar
        self._instruments = frozenset(source.instrument_ids)
        self._specs = {
            tf: tuple((spec.feature_id, spec) for spec in config.specs if spec.timeframe == tf)
            for tf in {spec.timeframe for spec in config.specs}
        }
        self._dependencies = {
            tf: tuple((identity, spec) for identity, spec in specs if spec.kind in DEPENDENT_KINDS)
            for tf, specs in self._specs.items()
        }
        self._alignment = (
            AlignmentState(config.specs, source.instrument_ids)
            if any(self._dependencies.values())
            else None
        )
        self._covered_timeframes = set(self._specs) | {
            spec.alignment.timeframe for spec in config.specs if spec.alignment is not None
        }
        self._gap_evidence = {
            (e.instrument_id, e.session_date): e for e in config.opening_gap_evidence
        }
        self._regimes = (
            RegimeState(config.regimes, source.instrument_ids) if config.regimes else None
        )
        self._regime_values: tuple[RegimeObservation, ...] = ()
        self._streams: dict[Key, _Stream] = {}
        self._decision_time: datetime | None = None

    @property
    def state_capacity(self) -> int:
        """Maximum retained price/return samples. Recursive nodes use fixed scalars."""
        return len(self._instruments) * sum(
            sum({spec.lookback for _, spec in specs if spec.kind in ROLLING_PRICE_KINDS})
            + IndicatorState(tuple(spec for _, spec in specs)).capacity
            + AdvancedState(tuple(spec for _, spec in specs)).capacity
            + int(any(spec.kind == FeatureKind.OPENING_GAP for _, spec in specs))
            for specs in self._specs.values()
        ) + (self._alignment.capacity if self._alignment else 0)

    @property
    def state_size(self) -> int:
        return sum(
            sum(len(window.values) for window in state.windows.values())
            + (state.indicators.size if state.indicators else 0)
            + (state.advanced.size if state.advanced else 0)
            + int(state.gap_close is not None)
            for state in self._streams.values()
        ) + (self._alignment.size if self._alignment else 0)

    @property
    def regime_reference_capacity(self) -> int:
        return self._regimes.capacity if self._regimes else 0

    @property
    def regime_reference_size(self) -> int:
        return self._regimes.size if self._regimes else 0

    def advance_view(self, batch: FeatureBatch) -> FeatureView:
        """Return immutable feature and regime observations for this decision."""
        return FeatureView.from_values(
            batch.decision_time_utc, self.advance(batch), self._regime_values
        )

    @property
    def recursive_nodes(self) -> int:
        return sum(
            (state.indicators.smoother_count if state.indicators else 0)
            + (state.advanced.smoother_count if state.advanced else 0)
            for state in self._streams.values()
        )

    def _status(
        self, bar: FeatureObservation, session: SessionSchedule | None, trading_date: date
    ) -> tuple[FeatureStatus, str | None]:
        source = self.manifest.source
        if bar.source != source.provider or bar.adjustment_status != source.adjustment_status:
            return FeatureStatus.INVALID, "source_or_adjustment_mismatch"
        if not bar.is_complete:
            return FeatureStatus.MISSING, "incomplete_candle"
        if bar.close_scaled is None:
            return FeatureStatus.MISSING, "missing_close"
        if not 0 < bar.close_scaled <= INT64_MAX:
            return FeatureStatus.INVALID, "invalid_close"
        if _EXCLUDED_FLAGS.intersection(bar.quality_flags):
            return FeatureStatus.UNAVAILABLE, "unverified_or_excluded_session"
        observed_at = bar.availability_time_utc
        if observed_at is None or bar.availability_source == AvailabilitySource.UNKNOWN:
            return FeatureStatus.UNAVAILABLE, "unknown_availability"
        effective = bar.effective_availability_time_utc
        if not (
            bar.bar_open_time_utc
            < bar.bar_close_time_utc
            <= bar.event_time_utc
            <= observed_at
            <= effective
        ):
            return FeatureStatus.INVALID, "invalid_candle_timing"
        if bar.availability_source == AvailabilitySource.OBSERVED and observed_at != effective:
            return FeatureStatus.INVALID, "observed_availability_mismatch"
        if (
            bar.availability_source == AvailabilitySource.ESTIMATED_RULE
            and not self.manifest.config.allow_estimated_availability
        ):
            return FeatureStatus.UNAVAILABLE, "estimated_availability_disabled"
        if session is None:
            return FeatureStatus.UNAVAILABLE, "calendar_unavailable_at_decision"
        opening, closing = bar.bar_open_time_utc, bar.bar_close_time_utc
        minutes = bar.timeframe.minutes
        if minutes is None:
            in_session = (opening, closing) == session.bounds_utc(trading_date)
        else:
            width = timedelta(minutes=minutes)
            in_session = any(
                start <= opening < closing <= end
                and (opening - start) % width == timedelta(0)
                and closing == min(opening + width, end)
                for start, end in session.segment_bounds_utc(trading_date)
            )
        if not in_session:
            return FeatureStatus.INVALID, "outside_canonical_session_bucket"
        return FeatureStatus.VALID, None

    def _continuous(
        self,
        prior: _Stream,
        bar: FeatureObservation,
        bounds: Bounds,
        session: SessionSchedule,
        decision: datetime,
        *,
        allow_session_carry: bool = False,
    ) -> bool:
        if prior.session_bounds == bounds:
            return prior.last_close == bar.bar_open_time_utc and prior.session == session
        if (
            self.manifest.config.session_policy == "reset" and not allow_session_carry
        ) or prior.session_bounds is None:
            return False
        if (
            prior.last_close != prior.session_bounds[1]
            or bar.bar_open_time_utc != bounds[0]
            or prior.last_close >= bar.bar_open_time_utc
        ):
            return False
        previous_date = prior.last_open.astimezone(IST).date()
        current_date = bar.bar_open_time_utc.astimezone(IST).date()
        previous = self._calendar.describe_date_as_of(previous_date, known_as_of_utc=decision)
        schedule = previous.entry.session if previous.entry and previous.is_trading_day else None
        if (
            previous.entry is None
            or previous.entry.availability_source != "OBSERVED"
            or schedule is None
            or schedule != prior.session
        ):
            return False
        # A missing calendar day or missing trading session breaks continuity.
        cursor = previous_date + timedelta(days=1)
        while cursor < current_date:
            coverage = self._calendar.describe_date_as_of(cursor, known_as_of_utc=decision)
            if (
                not coverage.entry
                or coverage.entry.availability_source != "OBSERVED"
                or coverage.is_trading_day
            ):
                return False
            cursor += timedelta(days=1)
        return previous_date < current_date

    def advance(self, batch: FeatureBatch) -> tuple[FeatureValue, ...]:
        """Consume one complete availability batch. Older arrivals never revise a window."""
        decision = batch.decision_time_utc
        source = self.manifest.source
        if (
            decision.utcoffset() is None
            or not source.start_time_utc <= decision <= source.end_time_utc
            or (self._decision_time is not None and decision <= self._decision_time)
        ):
            raise ValueError("Feature decisions require strictly increasing in-window times.")
        bars = [bar for bar in batch.observations if bar.timeframe in self._covered_timeframes]
        seen: set[tuple[str, Timeframe, datetime]] = set()
        for bar in bars:
            times = (
                bar.bar_open_time_utc,
                bar.bar_close_time_utc,
                bar.event_time_utc,
                bar.effective_availability_time_utc,
                bar.availability_time_utc,
            )
            if any(t is not None and (t.utcoffset() is None or t > decision) for t in times):
                raise ValueError("Feature candle timestamps are outside the causal decision.")
            identity = (bar.instrument_id, bar.timeframe, bar.bar_open_time_utc)
            if identity in seen:
                raise ValueError("Duplicate feature observation in one decision batch.")
            seen.add(identity)
            if bar.instrument_id not in self._instruments:
                raise ValueError(
                    "Feature observation is outside the configured instrument universe."
                )
            if bar.bar_open_time_utc < source.start_time_utc:
                raise ValueError("Feature observation is outside the causal source window.")
        self._decision_time = decision
        regime_inputs: list[tuple[Key, list[FeatureValue], bool]] = []
        schedules: dict[date, SessionSchedule | None] = {}
        if self._alignment is None:
            bars.sort(key=lambda bar: (bar.instrument_id, bar.timeframe, bar.bar_open_time_utc))
            values = tuple(self._advance_group(bars, decision, schedules, regime_inputs))
        else:
            bars.sort(
                key=lambda bar: (
                    bar.bar_close_time_utc,
                    bar.instrument_id,
                    bar.timeframe,
                    bar.bar_open_time_utc,
                )
            )
            values = tuple(
                value
                for _, group in groupby(bars, key=attrgetter("bar_close_time_utc"))
                for value in self._advance_group(group, decision, schedules, regime_inputs)
            )
        if self._regimes is not None:
            self._regime_values = self._regimes.advance(
                decision, self._manifest_id, source.adjustment_status, regime_inputs
            )
        return values

    def _advance_group(
        self,
        bars: Iterable[FeatureObservation],
        decision: datetime,
        schedules: dict[date, SessionSchedule | None],
        regime_inputs: list[tuple[Key, list[FeatureValue], bool]],
    ) -> list[FeatureValue]:
        out: list[FeatureValue] = []
        deferred = []
        for bar in bars:
            day = bar.bar_open_time_utc.astimezone(IST).date()
            if day not in schedules:
                coverage = self._calendar.describe_date_as_of(day, known_as_of_utc=decision)
                schedules[day] = (
                    coverage.entry.session
                    if coverage.entry
                    and coverage.is_trading_day
                    and coverage.entry.availability_source == "OBSERVED"
                    else None
                )
            values, status, reason, continuous = self._update(bar, decision, schedules[day], day)
            out.extend(values)
            if self._regimes is not None and reason != "late_duplicate_or_overlap":
                key = bar.instrument_id, bar.timeframe
                if key in self._regimes.streams:
                    regime_inputs.append((key, values, continuous))
            if self._alignment is not None:
                accepted = status == FeatureStatus.VALID
                point = (
                    self._alignment.record(
                        bar, accepted=accepted, continuous=continuous, values=tuple(values)
                    )
                    if reason != "late_duplicate_or_overlap"
                    else None
                )
                if specs := self._dependencies.get(bar.timeframe):
                    deferred.append((bar, specs, point, status, reason))
        if self._alignment is not None:
            for bar, specs, point, status, reason in deferred:
                if point is not None and status == FeatureStatus.VALID:
                    paired = self._alignment.evaluate(
                        specs, (bar.instrument_id, bar.timeframe), point, decision
                    )
                else:
                    paired = [
                        (identity, unavailable(reason or "unavailable_target", status), None)
                        for identity, _ in specs
                    ]
                out.extend(
                    self._value_row(bar, decision, identity, outcome, dependency_at)
                    for identity, outcome, dependency_at in paired
                )
        return out

    def _update(
        self,
        bar: FeatureObservation,
        decision: datetime,
        session: SessionSchedule | None,
        trading_date: date,
    ) -> tuple[list[FeatureValue], FeatureStatus, str | None, bool]:
        key = (bar.instrument_id, bar.timeframe)
        specs = self._specs.get(bar.timeframe, ())
        state = self._streams.get(key)
        bounds = session.bounds_utc(trading_date) if session else None
        range_status, range_reason = FeatureStatus.VALID, None
        volume_status, volume_reason = FeatureStatus.VALID, None
        continuous = False
        gap_output = unavailable("not_opening_bucket")
        progress = unavailable("calendar_unavailable_at_decision")
        # An interval that moves backward or overlaps is never merged into the current window.
        if state and (
            bar.bar_open_time_utc < state.last_close or bar.bar_open_time_utc == state.last_open
        ):
            status = FeatureStatus.UNAVAILABLE
            reason: str | None = "late_duplicate_or_overlap"
        else:
            status, reason = self._status(bar, session, trading_date)
            at_open = bounds is not None and bounds[0] == bar.bar_open_time_utc
            gap_requested = any(spec.kind == FeatureKind.OPENING_GAP for _, spec in specs)
            continuous = bool(
                state
                and bounds
                and session
                and self._continuous(state, bar, bounds, session, decision)
            )
            session_contiguous = bool(
                state
                and session
                and bounds == state.session_bounds
                and state.session == session
                and self._session_adjacent(state, bar, session, trading_date)
            )
            if gap_requested and at_open:
                gap_output = self._opening_gap(
                    state,
                    bar,
                    trading_date,
                    decision,
                    continuous=self._has_prior_tail(state, bar, session, bounds, decision),
                )
            if state is None:
                recursive = tuple(
                    spec
                    for _, spec in specs
                    if spec.kind not in ROLLING_PRICE_KINDS | ADVANCED_KINDS
                )
                widths = {spec.lookback for _, spec in specs if spec.kind in ROLLING_PRICE_KINDS}
                advanced = tuple(
                    spec for _, spec in specs if spec.kind in DIRECTIONAL_KINDS | VOLUME_KINDS
                )
                state = _Stream(
                    {width: _Window(width) for width in widths},
                    IndicatorState(recursive) if recursive else None,
                    bar.bar_open_time_utc,
                    bar.bar_close_time_utc,
                    bounds,
                    session,
                    AdvancedState(advanced) if advanced else None,
                )
                self._streams[key] = state
            elif not continuous:
                state.reset()
            state.last_open = bar.bar_open_time_utc
            state.last_close = (
                bar.bar_close_time_utc if status == FeatureStatus.VALID else bar.bar_open_time_utc
            )
            state.session_bounds = bounds
            state.session = session
            if status == FeatureStatus.VALID and bar.close_scaled is not None:
                is_estimated = bar.availability_source == AvailabilitySource.ESTIMATED_RULE
                for window in state.windows.values():
                    window.append(
                        bar.close_scaled,
                        is_estimated,
                    )
                range_bounds = None
                if (
                    (state.indicators is not None and state.indicators.has_range)
                    or state.advanced is not None
                    or gap_requested
                ):
                    range_bounds, range_status, range_reason = _range_input(bar, bar.close_scaled)
                if state.indicators is not None:
                    state.indicators.update(bar.close_scaled, is_estimated, range_bounds)
                if state.advanced is not None and session is not None:
                    volume = getattr(cast(VolumeFeatureObservation, bar), "volume", None)
                    if volume is None:
                        volume_status, volume_reason = FeatureStatus.MISSING, "missing_volume"
                    elif type(volume) is not int or not 0 <= volume <= INT64_MAX:
                        volume_status, volume_reason = FeatureStatus.INVALID, "invalid_volume"
                        volume = None
                    local = bar.bar_open_time_utc.astimezone(IST)
                    minutes = bar.timeframe.minutes
                    matching_slot = (
                        session.session_type == SessionType.REGULAR
                        and minutes is not None
                        and bar.bar_close_time_utc - bar.bar_open_time_utc
                        == timedelta(minutes=minutes)
                    )
                    state.advanced.update(
                        close=bar.close_scaled,
                        bounds=range_bounds,
                        volume=volume,
                        estimated=is_estimated,
                        slot=local.hour * 60 + local.minute,
                        regular=matching_slot,
                        at_open=at_open,
                        session_contiguous=session_contiguous,
                    )
                if gap_requested:
                    if at_open and range_status != FeatureStatus.VALID:
                        gap_output = unavailable(range_reason or "invalid_ohlc", range_status)
                    state.gap_close = (bar.close_scaled, is_estimated)
                if session is not None and any(
                    spec.kind == FeatureKind.SESSION_PROGRESS for _, spec in specs
                ):
                    segments = session.segment_bounds_utc(trading_date)
                    duration = sum((end - start).total_seconds() for start, end in segments)
                    elapsed = sum(
                        max(0, (min(end, bar.bar_close_time_utc) - start).total_seconds())
                        for start, end in segments
                    )
                    progress = result(elapsed / duration, is_estimated)
            else:
                state.reset()
                state.gap_close = None

        output = []
        for identity, spec in specs:
            if spec.kind in DEPENDENT_KINDS:
                continue
            value, estimated = None, None
            result_status, result_reason = status, reason
            if status == FeatureStatus.VALID:
                if spec.kind == FeatureKind.OPENING_GAP:
                    value, estimated, result_status, result_reason = gap_output
                elif spec.kind == FeatureKind.SESSION_PROGRESS:
                    value, estimated, result_status, result_reason = progress
                elif spec.kind in VOLUME_KINDS and volume_status != FeatureStatus.VALID:
                    result_status, result_reason = volume_status, volume_reason
                elif (
                    spec.kind
                    in OHLC_KINDS | DIRECTIONAL_KINDS | {FeatureKind.SESSION_VWAP, FeatureKind.MFI}
                    and range_status != FeatureStatus.VALID
                ):
                    result_status, result_reason = range_status, range_reason
                elif spec.kind in DIRECTIONAL_KINDS | VOLUME_KINDS:
                    if state.advanced is None:
                        raise RuntimeError("Advanced feature state is missing.")
                    value, estimated, result_status, result_reason = state.advanced.value(spec)
                elif spec.kind in ROLLING_PRICE_KINDS:
                    window = state.windows[spec.lookback]
                    if len(window.values) < spec.lookback:
                        result_status, result_reason = FeatureStatus.WARMUP, "window_not_full"
                    else:
                        value, estimated = _calculate(spec, window), window.estimated > 0
                else:
                    if state.indicators is None:
                        raise RuntimeError("Indicator state is missing.")
                    indicator = state.indicators.value(spec)
                    if indicator is None:
                        result_status, result_reason = FeatureStatus.WARMUP, "window_not_full"
                    else:
                        value, estimated = indicator
            output.append(
                self._value_row(
                    bar, decision, identity, (value, estimated, result_status, result_reason)
                )
            )
        return output, status, reason, continuous

    @staticmethod
    def _session_adjacent(
        state: _Stream,
        bar: FeatureObservation,
        session: SessionSchedule,
        day: date,
    ) -> bool:
        if state.last_close == bar.bar_open_time_utc:
            return True
        segments = session.segment_bounds_utc(day)
        return any(
            left[1] == state.last_close and right[0] == bar.bar_open_time_utc
            for left, right in pairwise(segments)
        )

    def _has_prior_tail(
        self,
        state: _Stream | None,
        bar: FeatureObservation,
        session: SessionSchedule | None,
        bounds: Bounds | None,
        decision: datetime,
    ) -> bool:
        return bool(
            state
            and bounds
            and session
            and self._continuous(state, bar, bounds, session, decision, allow_session_carry=True)
        )

    def _opening_gap(
        self,
        state: _Stream | None,
        bar: FeatureObservation,
        day: date,
        decision: datetime,
        *,
        continuous: bool,
    ) -> Outcome:
        if self.manifest.source.adjustment_status != AdjustmentStatus.RAW:
            return unavailable("opening_gap_requires_raw_basis")
        evidence = self._gap_evidence.get((bar.instrument_id, day))
        if (
            evidence is not None
            and evidence.known_at_utc <= decision
            and evidence.outcome == "corporate_action"
        ):
            return unavailable("corporate_action_discontinuity")
        if state is None or state.gap_close is None or not continuous:
            return unavailable("missing_previous_eligible_session_close")
        if evidence is None or evidence.known_at_utc > decision:
            return unavailable("missing_corporate_action_coverage")
        opening = getattr(bar, "open_scaled", None)
        if opening is None:
            return unavailable("missing_open", FeatureStatus.MISSING)
        prior, estimated = state.gap_close
        return result(
            (opening - prior) / prior,
            estimated or bar.availability_source == AvailabilitySource.ESTIMATED_RULE,
        )

    def _value_row(
        self,
        bar: FeatureObservation,
        decision: datetime,
        identity: str,
        outcome: Outcome,
        dependency_at: datetime | None = None,
    ) -> FeatureValue:
        value, estimated, status, reason = outcome
        return FeatureValue(
            self._manifest_id,
            identity,
            bar.instrument_id,
            bar.timeframe,
            self.manifest.source.adjustment_status,
            decision,
            bar.bar_close_time_utc,
            max(bar.effective_availability_time_utc, dependency_at)
            if dependency_at is not None
            else bar.effective_availability_time_utc,
            bar.availability_source,
            estimated,
            value,
            status,
            reason,
        )


def _range_input(
    bar: FeatureObservation,
    close: int,
) -> tuple[tuple[int, int] | None, FeatureStatus, str | None]:
    ohlc = cast(OHLCFeatureObservation, bar)
    opening, high, low = (
        getattr(ohlc, field, None) for field in ("open_scaled", "high_scaled", "low_scaled")
    )
    if opening is None or high is None or low is None:
        return None, FeatureStatus.MISSING, "missing_ohlc"
    if not 0 < low <= min(opening, close) <= max(opening, close) <= high <= INT64_MAX:
        return None, FeatureStatus.INVALID, "invalid_ohlc"
    return (high, low), FeatureStatus.VALID, None


def _calculate(spec: FeatureSpec, window: _Window) -> float:
    current = window.values[-1][0]
    kind = spec.kind
    if kind in {FeatureKind.PERCENT_RETURN, FeatureKind.ROC}:
        base = window.values[0][0]
        return (current - base) / base
    if kind == FeatureKind.PERCENT_DEVIATION:
        return (current * spec.periods - window.total) / window.total
    mean = window.total / spec.periods
    if kind in {FeatureKind.SMA, FeatureKind.BOLLINGER_MIDDLE}:
        return mean / PRICE_SCALE
    # Exact integer numerator prevents cancellation on high, near-constant prices.
    centered_sum = spec.periods * window.squares - window.total**2
    if kind == FeatureKind.Z_SCORE:
        return (current * spec.periods - window.total) / sqrt(centered_sum) if centered_sum else 0.0
    if spec.multiplier is None:
        raise ValueError("Bollinger multiplier is missing.")
    offset = spec.multiplier * sqrt(centered_sum) / spec.periods
    return (mean + (offset if kind == FeatureKind.BOLLINGER_UPPER else -offset)) / PRICE_SCALE


def compute_history(
    batches: Iterable[FeatureBatch],
    *,
    config: FeatureConfig,
    source: FeatureSource,
    calendar: ExchangeCalendar,
) -> Iterator[tuple[FeatureValue, ...]]:
    """Historical batch interface over the same streaming, availability-ordered engine."""
    engine = FeatureEngine(config=config, source=source, calendar=calendar)
    for batch in batches:
        yield engine.advance(batch)


def compute_views(
    batches: Iterable[FeatureBatch],
    *,
    config: FeatureConfig,
    source: FeatureSource,
    calendar: ExchangeCalendar,
) -> Iterator[FeatureView]:
    """Historical counterpart of the replay feature and regime view."""
    engine = FeatureEngine(config=config, source=source, calendar=calendar)
    for batch in batches:
        yield engine.advance_view(batch)
