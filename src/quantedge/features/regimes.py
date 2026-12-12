"""Deterministic classification of existing causal feature values."""

from bisect import bisect_left, insort
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from math import isfinite

from quantedge.features.alignment import is_stale
from quantedge.features.contracts import FeatureStatus, FeatureValue, regime_id
from quantedge.features.regime_contracts import (
    Evidence,
    EvidenceQuality,
    RegimeObservation,
    RegimeSpec,
    TrendDirection,
    TrendStrength,
    VolatilityRegime,
)
from quantedge.market_data import AdjustmentStatus, Timeframe

Key = tuple[str, Timeframe]
_DIRECTIONS = (TrendDirection.BEARISH, TrendDirection.NEUTRAL, TrendDirection.BULLISH)
_STRENGTHS = (TrendStrength.WEAK, TrendStrength.TRANSITIONAL, TrendStrength.STRONG)
_VOLATILITIES = (VolatilityRegime.LOW, VolatilityRegime.NORMAL, VolatilityRegime.HIGH)


@dataclass(slots=True)
class _Transition:
    confirmed: int | None = None
    pending: int | None = None
    count: int = 0

    def reset(self) -> None:
        self.confirmed = self.pending = None
        self.count = 0

    def classify(
        self, value: float, low: float, high: float, margin: float, confirmation: int
    ) -> int | None:
        if self.confirmed is not None:
            low += margin if self.confirmed == 0 else -margin
            high += -margin if self.confirmed == 2 else margin
        candidate = 0 if value < low else 2 if value > high else 1
        if candidate == self.confirmed:
            self.pending, self.count = None, 0
        else:
            self.count = self.count + 1 if candidate == self.pending else 1
            self.pending = candidate
            if self.count == confirmation:
                self.confirmed = candidate
                self.pending, self.count = None, 0
        return self.confirmed


@dataclass(slots=True)
class _Reference:
    window: deque[tuple[float, bool]] = field(default_factory=deque)
    ordered: list[float] = field(default_factory=list)
    estimated: int = 0

    def push(self, value: float, estimated: bool, capacity: int) -> None:
        if len(self.window) == capacity:
            old, was_estimated = self.window.popleft()
            self.ordered.pop(bisect_left(self.ordered, old))
            self.estimated -= was_estimated
        self.window.append((value, estimated))
        insort(self.ordered, value)
        self.estimated += estimated

    def percentile(self, p: float) -> float:
        index = (len(self.ordered) - 1) * p
        lower = int(index)
        weight = index - lower
        return self.ordered[lower] + weight * (
            self.ordered[min(lower + 1, len(self.ordered) - 1)] - self.ordered[lower]
        )


@dataclass(slots=True)
class _Stream:
    identity: str
    spec: RegimeSpec
    age: timedelta
    direction: _Transition = field(default_factory=_Transition)
    strength: _Transition = field(default_factory=_Transition)
    volatility: _Transition = field(default_factory=_Transition)
    reference: _Reference = field(default_factory=_Reference)
    last_times: tuple[datetime, datetime] | None = None

    def reset(self) -> None:
        self.direction.reset()
        self.strength.reset()
        self.volatility.reset()
        self.reference = _Reference()


def _evidence(
    rows: Iterable[FeatureValue], *, stale: bool, minimum: float = 0, maximum: float = float("inf")
) -> Evidence:
    if stale:
        return Evidence(EvidenceQuality.STALE, "dependency_freshness_exceeded")
    estimated = False
    value = None
    incomplete = None
    for row in rows:
        if row.status == FeatureStatus.INVALID:
            return Evidence(EvidenceQuality.INVALID, row.reason)
        if row.status != FeatureStatus.VALID:
            incomplete = row.reason or row.status.value
        elif row.value is None or not isfinite(row.value) or not minimum <= row.value <= maximum:
            return Evidence(EvidenceQuality.INVALID, "dependency_outside_domain")
        else:
            estimated |= bool(row.includes_estimated_inputs)
            value = row.value
    if incomplete is not None:
        return Evidence(EvidenceQuality.INSUFFICIENT, incomplete)
    return Evidence(EvidenceQuality.SUFFICIENT, value=value, includes_estimated_inputs=estimated)


def _label(
    state: _Transition,
    evidence: Evidence,
    low: float,
    high: float,
    margin: float,
    confirmation: int,
) -> int | None:
    if evidence.quality != EvidenceQuality.SUFFICIENT or evidence.value is None:
        state.reset()
        return None
    return state.classify(evidence.value, low, high, margin, confirmation)


class RegimeState:
    """Fixed registration and per-stream state. Evaluation sees each native candle once."""

    def __init__(self, specs: tuple[RegimeSpec, ...], instruments: tuple[str, ...]):
        self.streams: dict[Key, list[_Stream]] = {}
        for spec in specs:
            names = (spec.instrument_id,) if spec.instrument_id else instruments
            identity = regime_id(spec)
            for name in names:
                if name not in instruments:
                    raise ValueError("Regime instrument is outside the feature universe.")
                self.streams.setdefault((name, spec.timeframe), []).append(
                    _Stream(identity, spec, timedelta(seconds=spec.max_age_seconds))
                )

    @property
    def capacity(self) -> int:
        return sum(s.spec.reference_window for group in self.streams.values() for s in group)

    @property
    def size(self) -> int:
        return sum(len(s.reference.window) for group in self.streams.values() for s in group)

    def advance(
        self,
        decision: datetime,
        manifest_id: str,
        adjustment_status: AdjustmentStatus,
        observed: list[tuple[Key, list[FeatureValue], bool]],
    ) -> tuple[RegimeObservation, ...]:
        results: dict[Key, list[RegimeObservation]] = {}
        for key, rows, continuous in observed:
            clocks = rows[0].bar_close_time_utc, rows[0].effective_availability_time_utc
            close, available = clocks
            if close is None or available is None:
                raise ValueError("Regime observations require native feature timestamps.")
            by_id = {row.feature_id: row for row in rows}
            current = []
            for state in self.streams[key]:
                if not continuous:
                    state.reset()
                state.last_times = close, available
                current.append(
                    self._evaluate(state, key, by_id, decision, manifest_id, adjustment_status)
                )
            results[key] = current
        for key, states in self.streams.items():
            if key not in results:
                results[key] = [
                    self._missing(state, key, decision, manifest_id, adjustment_status)
                    for state in states
                ]
        return tuple(item for key in self.streams for item in results[key])

    @staticmethod
    def _evaluate(
        state: _Stream,
        key: Key,
        values: dict[str, FeatureValue],
        decision: datetime,
        manifest_id: str,
        basis: AdjustmentStatus,
    ) -> RegimeObservation:
        spec = state.spec
        if state.last_times is None:
            raise ValueError("Missing timestamps for observed regime inputs.")
        stale = is_stale(*state.last_times, decision, state.age)
        fast, slow = values[spec.fast_ema_id], values[spec.slow_ema_id]
        direction = _evidence((fast, slow), stale=stale)
        if direction.quality == EvidenceQuality.SUFFICIENT:
            if fast.value is None or slow.value is None or min(fast.value, slow.value) <= 0:
                direction = Evidence(EvidenceQuality.INVALID, "nonpositive_ema")
            else:
                direction = Evidence(
                    EvidenceQuality.SUFFICIENT,
                    value=(fast.value - slow.value) / slow.value,
                    includes_estimated_inputs=direction.includes_estimated_inputs,
                )
        strength = _evidence((values[spec.adx_id],), stale=stale, maximum=100)
        vol_input = _evidence((values[spec.volatility_id],), stale=stale)
        reference_size = len(state.reference.window)
        low = high = None
        volatility = vol_input
        if vol_input.value is None:
            state.reference = _Reference()
        else:
            if reference_size < spec.reference_window:
                volatility = Evidence(
                    EvidenceQuality.INSUFFICIENT,
                    "volatility_reference_warmup",
                    vol_input.value,
                    vol_input.includes_estimated_inputs or bool(state.reference.estimated),
                )
            else:
                low = state.reference.percentile(spec.low_percentile)
                high = state.reference.percentile(spec.high_percentile)
                volatility = Evidence(
                    EvidenceQuality.SUFFICIENT,
                    value=vol_input.value,
                    includes_estimated_inputs=bool(
                        vol_input.includes_estimated_inputs or state.reference.estimated
                    ),
                )
            state.reference.push(
                vol_input.value, bool(vol_input.includes_estimated_inputs), spec.reference_window
            )

        d = _label(
            state.direction,
            direction,
            -spec.trend_threshold,
            spec.trend_threshold,
            spec.trend_hysteresis,
            spec.confirmation,
        )
        s = _label(
            state.strength,
            strength,
            spec.adx_weak,
            spec.adx_strong,
            spec.adx_hysteresis,
            spec.confirmation,
        )
        vl, vh = low or 0.0, high or 0.0
        v = _label(
            state.volatility,
            volatility,
            vl,
            vh,
            (vh - vl) * spec.volatility_hysteresis,
            spec.confirmation,
        )
        return RegimeObservation(
            manifest_id,
            state.identity,
            spec.scope,
            key[0],
            key[1],
            basis,
            decision,
            *state.last_times,
            _DIRECTIONS[d] if d is not None else TrendDirection.UNKNOWN,
            _STRENGTHS[s] if s is not None else TrendStrength.UNKNOWN,
            _VOLATILITIES[v] if v is not None else VolatilityRegime.UNKNOWN,
            direction,
            strength,
            volatility,
            reference_size,
            low,
            high,
        )

    @staticmethod
    def _missing(
        state: _Stream,
        key: Key,
        decision: datetime,
        manifest_id: str,
        basis: AdjustmentStatus,
    ) -> RegimeObservation:
        stale = state.last_times is not None and is_stale(*state.last_times, decision, state.age)
        evidence = (
            Evidence(EvidenceQuality.STALE, "dependency_freshness_exceeded")
            if stale
            else Evidence(EvidenceQuality.INSUFFICIENT, "no_native_observation")
        )
        close, available = state.last_times if state.last_times else (None, None)
        return RegimeObservation(
            manifest_id,
            state.identity,
            state.spec.scope,
            key[0],
            key[1],
            basis,
            decision,
            close,
            available,
            TrendDirection.UNKNOWN,
            TrendStrength.UNKNOWN,
            VolatilityRegime.UNKNOWN,
            evidence,
            evidence,
            evidence,
            len(state.reference.window),
        )
