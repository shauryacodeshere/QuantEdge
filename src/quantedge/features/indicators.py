"""Bounded state for recursive and return-window features in the causal engine."""

from collections import deque
from dataclasses import dataclass
from math import fsum, sqrt

from quantedge.features.contracts import MACD_KINDS, OHLC_KINDS, FeatureKind, FeatureSpec
from quantedge.market_data import PRICE_SCALE


def true_range_scaled(high: int, low: int, prior_close: int) -> int:
    return max(high - low, abs(high - prior_close), abs(low - prior_close))


@dataclass(slots=True)
class _Smooth:
    period: int
    alpha: float
    count: int = 0
    value: float = 0.0
    estimated: bool = False

    def update(self, value: float, estimated: bool) -> None:
        self.estimated |= estimated
        if self.count < self.period:
            self.count += 1
            self.value += value
            if self.count == self.period:
                self.value /= self.period
        else:
            self.value += self.alpha * (value - self.value)

    @property
    def ready(self) -> bool:
        return self.count == self.period

    def reset(self) -> None:
        self.count, self.value, self.estimated = 0, 0.0, False


class _Returns:
    def __init__(self, period: int):
        self.values: deque[tuple[float, bool]] = deque(maxlen=period)
        self.estimated = 0
        self.value: float | None = None

    def update(self, value: float, estimated: bool) -> None:
        if len(self.values) == self.values.maxlen:
            self.estimated -= self.values[0][1]
        self.values.append((value, estimated))
        self.estimated += estimated
        if len(self.values) == self.values.maxlen:
            origin = self.values[0][0]
            offset = fsum(item - origin for item, _ in self.values) / len(self.values)
            self.value = sqrt(
                fsum((item - origin - offset) ** 2 for item, _ in self.values)
                / (len(self.values) - 1)
            )

    def reset(self) -> None:
        self.values.clear()
        self.estimated, self.value = 0, None


class IndicatorState:
    """One stream's kernels, shared across features with matching parameters."""

    def __init__(self, specs: tuple[FeatureSpec, ...]):
        ema_periods = {spec.periods for spec in specs if spec.kind == FeatureKind.EMA}
        macd_periods = {self.macd_key(spec) for spec in specs if spec.kind in MACD_KINDS}
        self.emas = {
            period: _Smooth(period, 2 / (period + 1))
            for period in sorted(
                ema_periods | {p for fast, slow, _ in macd_periods for p in (fast, slow)}
            )
        }
        signal_periods = {
            self.macd_key(spec)
            for spec in specs
            if spec.kind in {FeatureKind.MACD_SIGNAL, FeatureKind.MACD_HISTOGRAM}
        }
        self.signals = {key: _Smooth(key[2], 2 / (key[2] + 1)) for key in sorted(signal_periods)}
        self.rsi = {
            n: (_Smooth(n, 1 / n), _Smooth(n, 1 / n))
            for n in {spec.periods for spec in specs if spec.kind == FeatureKind.RSI}
        }
        self.atrs = {
            n: _Smooth(n, 1 / n)
            for n in {
                spec.periods
                for spec in specs
                if spec.kind in {FeatureKind.ATR, FeatureKind.NORMALIZED_ATR}
            }
        }
        self.volatility = {
            spec.periods: _Returns(spec.periods)
            for spec in specs
            if spec.kind == FeatureKind.RETURN_VOLATILITY
        }
        self.has_range = any(spec.kind in OHLC_KINDS for spec in specs)
        self.previous: tuple[int, bool] | None = None
        self.previous_range_close: tuple[int, bool] | None = None
        self.true_range: tuple[float, bool] | None = None

    @staticmethod
    def macd_key(spec: FeatureSpec) -> tuple[int, int, int]:
        if spec.fast_period is None or spec.slow_period is None or spec.signal_period is None:
            raise ValueError("MACD periods are missing.")
        return spec.fast_period, spec.slow_period, spec.signal_period

    @property
    def capacity(self) -> int:
        return sum(self.volatility) + int(bool(self.rsi or self.volatility)) + int(self.has_range)

    @property
    def size(self) -> int:
        return sum(len(window.values) for window in self.volatility.values()) + (
            int(self.previous is not None) + int(self.previous_range_close is not None)
        )

    @property
    def smoother_count(self) -> int:
        return len(self.emas) + len(self.signals) + 2 * len(self.rsi) + len(self.atrs)

    def reset(self) -> None:
        for window in self.volatility.values():
            window.reset()
        for smoother in self.emas.values():
            smoother.reset()
        for smoother in self.signals.values():
            smoother.reset()
        for gain, loss in self.rsi.values():
            gain.reset()
            loss.reset()
        self.previous = None
        self.reset_range()

    def reset_range(self) -> None:
        self.previous_range_close = self.true_range = None
        for smoother in self.atrs.values():
            smoother.reset()

    def update(self, close: int, estimated: bool, bounds: tuple[int, int] | None) -> None:
        for smoother in self.emas.values():
            smoother.update(close, estimated)
        for (fast, slow, _), signal in self.signals.items():
            fast_ema, slow_ema = self.emas[fast], self.emas[slow]
            if fast_ema.ready and slow_ema.ready:
                signal.update(
                    fast_ema.value - slow_ema.value, fast_ema.estimated or slow_ema.estimated
                )

        if self.rsi or self.volatility:
            if self.previous is not None:
                prior, was_estimated = self.previous
                step_estimated = estimated or was_estimated
                delta = close - prior
                for gain, loss in self.rsi.values():
                    gain.update(max(delta, 0), step_estimated)
                    loss.update(max(-delta, 0), step_estimated)
                for window in self.volatility.values():
                    window.update(delta / prior, step_estimated)
            self.previous = (close, estimated)

        if self.has_range:
            if bounds is None:
                self.reset_range()
                return
            high, low = bounds
            distance, range_estimated = high - low, estimated
            if self.previous_range_close is not None:
                prior, was_estimated = self.previous_range_close
                distance = true_range_scaled(high, low, prior)
                range_estimated |= was_estimated
            self.previous_range_close = (close, estimated)
            self.true_range = distance / PRICE_SCALE, range_estimated
            for atr in self.atrs.values():
                atr.update(distance, range_estimated)

    def value(self, spec: FeatureSpec) -> tuple[float, bool] | None:
        kind = spec.kind
        if kind == FeatureKind.TRUE_RANGE:
            return self.true_range
        if kind == FeatureKind.NORMALIZED_ATR:
            atr = self.atrs[spec.periods]
            close = self.previous_range_close
            return (atr.value / close[0], atr.estimated) if atr.ready and close else None
        if kind == FeatureKind.ATR or kind == FeatureKind.EMA:
            smoothers = self.atrs if kind == FeatureKind.ATR else self.emas
            smoother = smoothers[spec.periods]
            return (smoother.value / PRICE_SCALE, smoother.estimated) if smoother.ready else None
        if kind == FeatureKind.RETURN_VOLATILITY:
            window = self.volatility[spec.periods]
            return (window.value, bool(window.estimated)) if window.value is not None else None
        if kind == FeatureKind.RSI:
            gain, loss = self.rsi[spec.periods]
            if not gain.ready:
                return None
            total = gain.value + loss.value
            return (100 * gain.value / total if total else 50.0), gain.estimated or loss.estimated

        fast, slow, signal_period = self.macd_key(spec)
        fast_ema, slow_ema = self.emas[fast], self.emas[slow]
        if not (fast_ema.ready and slow_ema.ready):
            return None
        spread = fast_ema.value - slow_ema.value
        estimated = fast_ema.estimated or slow_ema.estimated
        if kind == FeatureKind.MACD:
            return spread / PRICE_SCALE, estimated
        signal = self.signals[(fast, slow, signal_period)]
        if not signal.ready:
            return None
        result = signal.value if kind == FeatureKind.MACD_SIGNAL else spread - signal.value
        return result / PRICE_SCALE, estimated or signal.estimated
