"""Volume and directional kernels owned by an existing causal feature stream."""

from collections import deque
from dataclasses import dataclass

from quantedge.features.contracts import DIRECTIONAL_KINDS, FeatureKind, FeatureSpec, FeatureStatus
from quantedge.features.indicators import _Smooth, true_range_scaled
from quantedge.market_data import PRICE_SCALE

Outcome = tuple[float | None, bool | None, FeatureStatus, str | None]


def result(value: float, estimated: bool) -> Outcome:
    return value, estimated, FeatureStatus.VALID, None


def unavailable(reason: str, status: FeatureStatus = FeatureStatus.UNAVAILABLE) -> Outcome:
    return None, None, status, reason


_WARMUP = unavailable("window_not_full", FeatureStatus.WARMUP)


@dataclass(slots=True)
class _Directional:
    ranges: _Smooth
    plus: _Smooth
    minus: _Smooth
    adx: _Smooth | None

    @classmethod
    def build(cls, period: int, adx: bool) -> "_Directional":
        return cls(
            _Smooth(period, 1 / period),
            _Smooth(period, 1 / period),
            _Smooth(period, 1 / period),
            _Smooth(period, 1 / period) if adx else None,
        )

    def components(self) -> tuple[float, float]:
        if not self.ranges.value:
            return 0.0, 0.0
        return 100 * self.plus.value / self.ranges.value, 100 * self.minus.value / self.ranges.value

    def update(self, distance: int, plus: int, minus: int, estimated: bool) -> None:
        self.ranges.update(distance, estimated)
        self.plus.update(plus, estimated)
        self.minus.update(minus, estimated)
        if self.adx is not None and self.ranges.ready:
            p, m = self.components()
            self.adx.update(100 * abs(p - m) / (p + m) if p + m else 0, self.ranges.estimated)

    def reset(self) -> None:
        for node in (self.ranges, self.plus, self.minus, self.adx):
            if node is not None:
                node.reset()


class AdvancedState:
    def __init__(self, specs: tuple[FeatureSpec, ...]):
        kinds = {spec.kind for spec in specs}
        self.trailing = {
            s.periods: deque[tuple[int, bool]](maxlen=s.periods)
            for s in specs
            if s.kind == FeatureKind.RVOL
        }
        self.slot_periods = {s.periods for s in specs if s.kind == FeatureKind.SLOT_RVOL}
        self.slot_depth = max(self.slot_periods, default=0)
        self.slots: dict[int, deque[tuple[int, bool]]] = {}
        self.money_flow = {
            s.periods: deque[tuple[int, int, bool]](maxlen=s.periods)
            for s in specs
            if s.kind == FeatureKind.MFI
        }
        adx_periods = {s.periods for s in specs if s.kind == FeatureKind.ADX}
        self.directional = {
            s.periods: _Directional.build(s.periods, s.periods in adx_periods)
            for s in specs
            if s.kind in DIRECTIONAL_KINDS
        }
        self.has_obv = FeatureKind.OBV in kinds
        self.has_vwap = FeatureKind.SESSION_VWAP in kinds
        self.obv = 0
        self.obv_previous: tuple[int, bool] | None = None
        self.obv_estimated = False
        self.typical_previous: tuple[int, bool] | None = None
        self.direction_previous: tuple[int, int, int, bool] | None = None
        self.vwap_numerator = self.vwap_volume = 0
        self.vwap_estimated = False
        self.vwap_complete = False
        self.rvol: dict[tuple[FeatureKind, int], Outcome] = {}

    @property
    def capacity(self) -> int:
        return (
            sum(self.trailing)
            + 1440 * self.slot_depth
            + sum(self.money_flow)
            + int(self.has_obv)
            + int(bool(self.money_flow))
            + int(bool(self.directional))
        )

    @property
    def size(self) -> int:
        return (
            sum(map(len, self.trailing.values()))
            + sum(map(len, self.slots.values()))
            + sum(map(len, self.money_flow.values()))
            + int(self.obv_previous is not None)
            + int(self.typical_previous is not None)
            + int(self.direction_previous is not None)
        )

    @property
    def smoother_count(self) -> int:
        return sum(3 + int(node.adx is not None) for node in self.directional.values())

    def reset(self) -> None:
        """Reset contiguous computations. Slot history intentionally spans sessions."""
        for window in self.trailing.values():
            window.clear()
        for flow_window in self.money_flow.values():
            flow_window.clear()
        self.obv = 0
        self.obv_estimated = False
        self.typical_previous = self.obv_previous = self.direction_previous = None
        for node in self.directional.values():
            node.reset()
        self.rvol.clear()

    def update(
        self,
        *,
        close: int,
        bounds: tuple[int, int] | None,
        volume: int | None,
        estimated: bool,
        slot: int,
        regular: bool,
        at_open: bool,
        session_contiguous: bool,
    ) -> None:
        self._direction(close, bounds, estimated)
        if at_open:
            self.vwap_numerator = self.vwap_volume = 0
            self.vwap_estimated = False
            self.vwap_complete = True
        elif not session_contiguous:
            self.vwap_complete = False
        self.rvol.clear()
        if volume is None:
            self.vwap_complete = False
            self.obv_previous, self.obv, self.obv_estimated = None, 0, False
            self.typical_previous = None
            for window in self.trailing.values():
                window.clear()
            for flow_window in self.money_flow.values():
                flow_window.clear()
            return

        for period, window in self.trailing.items():
            self.rvol[(FeatureKind.RVOL, period)] = self._relative_volume(
                window, period, volume, estimated
            )
            window.append((volume, estimated))
        if self.slot_depth and regular:
            window = self.slots.setdefault(slot, deque(maxlen=self.slot_depth))
            for period in self.slot_periods:
                self.rvol[(FeatureKind.SLOT_RVOL, period)] = self._relative_volume(
                    window, period, volume, estimated
                )
            window.append((volume, estimated))
        if self.has_obv:
            if self.obv_previous is not None:
                prior, was_estimated = self.obv_previous
                self.obv += volume * ((close > prior) - (close < prior))
                self.obv_estimated |= was_estimated
            self.obv_estimated |= estimated
            self.obv_previous = close, estimated
        if bounds is None:
            self.vwap_complete = False
            self.typical_previous = None
            for flow_window in self.money_flow.values():
                flow_window.clear()
            return
        typical = sum(bounds) + close
        if self.has_vwap and self.vwap_complete:
            self.vwap_numerator += typical * volume
            self.vwap_volume += volume
            self.vwap_estimated |= estimated
        if self.money_flow:
            if self.typical_previous is not None:
                prior, was_estimated = self.typical_previous
                flow = typical * volume
                for flow_window in self.money_flow.values():
                    flow_window.append(
                        (
                            flow if typical > prior else 0,
                            flow if typical < prior else 0,
                            estimated or was_estimated,
                        )
                    )
            self.typical_previous = typical, estimated

    @staticmethod
    def _relative_volume(
        window: deque[tuple[int, bool]],
        period: int,
        volume: int,
        estimated: bool,
    ) -> Outcome:
        if len(window) < period:
            return _WARMUP
        baseline = list(window)[-period:]
        total = sum(v for v, _ in baseline)
        if not total:
            return unavailable("zero_volume_baseline")
        return result(volume * period / total, estimated or any(flag for _, flag in baseline))

    def _direction(self, close: int, bounds: tuple[int, int] | None, estimated: bool) -> None:
        if not self.directional:
            return
        if bounds is None:
            self.direction_previous = None
            for node in self.directional.values():
                node.reset()
            return
        high, low = bounds
        if self.direction_previous is not None:
            previous_high, previous_low, prior, was_estimated = self.direction_previous
            up, down = high - previous_high, previous_low - low
            plus = up if up > max(down, 0) else 0
            minus = down if down > max(up, 0) else 0
            for node in self.directional.values():
                node.update(
                    true_range_scaled(high, low, prior), plus, minus, estimated or was_estimated
                )
        self.direction_previous = high, low, close, estimated

    def value(self, spec: FeatureSpec) -> Outcome:
        kind = spec.kind
        if kind in {FeatureKind.RVOL, FeatureKind.SLOT_RVOL}:
            return self.rvol.get(
                (kind, spec.periods), unavailable("no_compatible_regular_session_slot")
            )
        if kind == FeatureKind.OBV:
            return result(float(self.obv), self.obv_estimated)
        if kind == FeatureKind.SESSION_VWAP:
            if not self.vwap_complete:
                return unavailable("incomplete_session_prefix")
            if not self.vwap_volume:
                return unavailable("zero_session_volume")
            return result(
                self.vwap_numerator / (3 * PRICE_SCALE * self.vwap_volume), self.vwap_estimated
            )
        if kind == FeatureKind.MFI:
            flows = self.money_flow[spec.periods]
            if len(flows) < spec.periods:
                return _WARMUP
            positive = sum(p for p, _, _ in flows)
            total = positive + sum(n for _, n, _ in flows)
            return result(
                100 * positive / total if total else 50.0, any(flag for _, _, flag in flows)
            )
        node = self.directional[spec.periods]
        if kind == FeatureKind.ADX:
            return (
                result(node.adx.value, node.adx.estimated)
                if node.adx and node.adx.ready
                else _WARMUP
            )
        if not node.ranges.ready:
            return _WARMUP
        plus, minus = node.components()
        return result(plus if kind == FeatureKind.PLUS_DI else minus, node.ranges.estimated)
