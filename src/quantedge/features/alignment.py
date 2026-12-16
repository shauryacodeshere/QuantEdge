"""Backward availability joins and exact-interval return pairs for FeatureEngine."""

from collections import deque
from collections.abc import Sequence
from datetime import datetime, timedelta
from math import fsum, sqrt
from typing import NamedTuple

from quantedge.features.advanced import Outcome, result, unavailable
from quantedge.features.contracts import (
    DEPENDENT_KINDS,
    AlignmentSpec,
    FeatureKind,
    FeatureObservation,
    FeatureSpec,
    FeatureStatus,
    FeatureValue,
)
from quantedge.market_data import IST, PRICE_SCALE, AvailabilitySource, Timeframe

StreamKey = tuple[str, Timeframe]
HistoryKey = tuple[StreamKey, str | None]


class _Point(NamedTuple):
    close_time: datetime
    available: datetime
    value: float | None
    estimated: bool
    return_start: datetime | None = None
    interval_return: float | None = None
    return_estimated: bool = False


def is_stale(close: datetime, available: datetime, decision: datetime, limit: timedelta) -> bool:
    return decision - available > limit or decision - close > limit


class AlignmentState:
    def __init__(self, specs: tuple[FeatureSpec, ...], instruments: tuple[str, ...]):
        targets = [spec for spec in specs if spec.kind in DEPENDENT_KINDS]
        self.histories: dict[HistoryKey, deque[_Point]] = {}
        self.return_keys = {
            (instrument, spec.timeframe)
            for spec in targets
            if spec.kind != FeatureKind.ALIGNED_VALUE
            for instrument in instruments
        }
        self.previous: dict[StreamKey, tuple[datetime, int, bool]] = {}
        self.pairs: dict[
            tuple[StreamKey, AlignmentSpec, int], deque[tuple[float, float, bool]]
        ] = {}
        self.pair_capacity = 0
        windows = set()
        for spec in targets:
            dependency = spec.alignment
            if dependency is None:
                raise ValueError("Missing alignment specification.")
            names = (dependency.instrument_id,) if dependency.instrument_id else instruments
            for name in names:
                if name not in instruments:
                    raise ValueError("Alignment dependency is outside the feature universe.")
                stream = name, dependency.timeframe
                key = stream, dependency.feature_id
                existing = self.histories.get(key)
                if existing is None or (existing.maxlen or 0) < dependency.max_points:
                    self.histories[key] = deque(maxlen=dependency.max_points)
                if spec.kind != FeatureKind.ALIGNED_VALUE:
                    self.return_keys.add(stream)
            if spec.kind in {FeatureKind.PEARSON, FeatureKind.BETA}:
                windows.add((spec.timeframe, dependency, spec.periods))
        self.pair_capacity = len(instruments) * sum(n for _, _, n in windows)

    @property
    def capacity(self) -> int:
        return sum(history.maxlen or 0 for history in self.histories.values()) + (
            len(self.return_keys) + self.pair_capacity
        )

    @property
    def size(self) -> int:
        return (
            sum(map(len, self.histories.values()))
            + len(self.previous)
            + sum(map(len, self.pairs.values()))
        )

    def record(
        self,
        bar: FeatureObservation,
        *,
        accepted: bool,
        continuous: bool,
        values: tuple[FeatureValue, ...],
    ) -> _Point:
        key = bar.instrument_id, bar.timeframe
        if not continuous or not accepted:
            self.previous.pop(key, None)
        prior = self.previous.get(key)
        close = bar.close_scaled
        estimated = bar.availability_source == AvailabilitySource.ESTIMATED_RULE
        returns = None
        if accepted and close is not None and key in self.return_keys:
            self.previous[key] = bar.bar_close_time_utc, close, estimated
            if prior:
                returns = (close - prior[1]) / prior[1]
        point = _Point(
            bar.bar_close_time_utc,
            bar.effective_availability_time_utc,
            close / PRICE_SCALE if accepted and close is not None else None,
            estimated,
            prior[0] if prior else None,
            returns,
            estimated or (prior[2] if prior else False),
        )
        if (history := self.histories.get((key, None))) is not None:
            history.append(point)
        for value in values:
            if (history := self.histories.get((key, value.feature_id))) is not None:
                history.append(
                    _Point(
                        point.close_time,
                        point.available,
                        value.value,
                        bool(value.includes_estimated_inputs),
                    )
                )
        return point

    def _latest(
        self,
        dependency: AlignmentSpec,
        asset: StreamKey,
        target: _Point,
        decision: datetime,
    ) -> tuple[_Point | None, str]:
        history = self.histories.get(
            ((dependency.instrument_id or asset[0], dependency.timeframe), dependency.feature_id)
        )
        age = timedelta(seconds=dependency.max_age_seconds)
        for offset, point in enumerate(reversed(history or ())):
            if offset >= dependency.max_points:
                break
            if point.close_time > target.close_time or point.available > decision:
                continue
            if dependency.session_carry == "same_session" and (
                point.close_time.astimezone(IST).date() != target.close_time.astimezone(IST).date()
            ):
                return None, "dependency_session_mismatch"
            if is_stale(point.close_time, point.available, decision, age):
                return None, "stale_dependency"
            if point.value is None:
                return None, "unavailable_dependency"
            return point, ""
        return None, "missing_dependency"

    def evaluate(
        self,
        specs: tuple[tuple[str, FeatureSpec], ...],
        asset: StreamKey,
        target: _Point,
        decision: datetime,
    ) -> list[tuple[str, Outcome, datetime | None]]:
        outcomes = []
        moments: dict[tuple[AlignmentSpec, int], tuple[float, float, float, bool] | None] = {}
        for identity, spec in specs:
            dependency = spec.alignment
            if dependency is None:
                continue
            point, reason = self._latest(dependency, asset, target, decision)
            kind = spec.kind
            if kind == FeatureKind.ALIGNED_VALUE:
                value = point.value if point else None
                out = (
                    result(value, bool(point and point.estimated))
                    if value is not None
                    else unavailable(reason)
                )
            else:
                key = asset, dependency, spec.periods
                if (
                    target.value is None
                    or not point
                    or (
                        target.return_start is None
                        or point.return_start != target.return_start
                        or point.close_time != target.close_time
                        or target.interval_return is None
                        or point.interval_return is None
                    )
                ):
                    self.pairs.pop(key, None)
                    out = unavailable(reason or "unmatched_return_interval")
                else:
                    x, y = target.interval_return, point.interval_return
                    estimated = target.return_estimated or point.return_estimated
                    if kind == FeatureKind.ARITHMETIC_EXCESS:
                        out = result(x - y, estimated)
                    elif kind == FeatureKind.GEOMETRIC_RELATIVE:
                        out = (
                            result((x - y) / (1 + y), estimated)
                            if 1 + y > 0
                            else unavailable("zero_benchmark_growth")
                        )
                    else:
                        cache_key = dependency, spec.periods
                        if cache_key not in moments:
                            window = self.pairs.setdefault(key, deque(maxlen=spec.periods))
                            window.append((x, y, estimated))
                            moments[cache_key] = (
                                return_pair_moments(window) if len(window) == spec.periods else None
                            )
                        local = moments[cache_key]
                        if local is None:
                            out = unavailable("window_not_full", FeatureStatus.WARMUP)
                        else:
                            cov, var_asset, var_benchmark, any_estimated = local
                            if not var_benchmark or (kind == FeatureKind.PEARSON and not var_asset):
                                out = unavailable("zero_return_variance")
                            else:
                                denom = (
                                    sqrt(var_asset * var_benchmark)
                                    if kind == FeatureKind.PEARSON
                                    else var_benchmark
                                )
                                out = result(cov / denom, any_estimated)
            outcomes.append(
                (identity, out, point.available if point and out[0] is not None else None)
            )
        return outcomes


def return_pair_moments(
    window: Sequence[tuple[float, float, bool]],
) -> tuple[float, float, float, bool]:
    x0, y0, _ = window[0]
    mx = fsum(x - x0 for x, _, _ in window) / len(window)
    my = fsum(y - y0 for _, y, _ in window) / len(window)
    pairs = [(x - x0 - mx, y - y0 - my) for x, y, _ in window]
    return (
        fsum(x * y for x, y in pairs),
        fsum(x * x for x, _ in pairs),
        fsum(y * y for _, y in pairs),
        any(e for _, _, e in window),
    )
