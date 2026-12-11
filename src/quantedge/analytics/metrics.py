"""Decimal return, path-risk and offline exact-interval benchmark statistics."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from datetime import datetime
from decimal import Decimal
from itertools import groupby, pairwise
from statistics import mean, stdev

from quantedge.analytics.contracts import (
    AnalyticsConfig,
    BenchmarkInput,
    BenchmarkMetrics,
    DrawdownMetrics,
    MetricResult,
    Point,
    RiskMetrics,
    absent,
    valid,
)
from quantedge.market_data import IST
from quantedge.portfolio import PortfolioEquitySnapshot

ZERO = Decimal(0)
ONE = Decimal(1)


def ratio(numerator: Decimal, denominator: Decimal, reason: str) -> MetricResult:
    if denominator:
        return valid(numerator / denominator)
    return absent("unbounded" if numerator else "undefined", reason)


def cagr(growth: Decimal, seconds: float, minimum_days: int) -> MetricResult:
    days = Decimal(str(seconds)) / 86400
    if days <= 0 or growth < 0:
        return absent("undefined", "invalid_elapsed_time_or_wealth")
    if days < minimum_days:
        return absent("insufficient", "short_evaluation")
    return valid(growth ** (Decimal("365.2425") / days) - 1)


def aggregate(points: list[Point], monthly: bool) -> list[Point]:
    def key(p: Point) -> tuple[int, int]:
        local = p.end.astimezone(IST)
        return local.year, local.month if monthly else 0

    out = []
    for _, group in groupby(points, key):
        first, *remaining = group
        start, previous, growth = first.start, first, ONE + first.value
        for point in remaining:
            if previous.end != point.start:
                out.append(Point(start=start, end=previous.end, value=growth - 1))
                start, growth = point.start, ONE
            growth *= ONE + point.value
            previous = point
        out.append(Point(start=start, end=previous.end, value=growth - 1))
    return out


def risk(
    values: list[Decimal],
    daily: list[Point],
    cfg: AnalyticsConfig,
    annual: MetricResult,
    drawdown: Decimal,
) -> RiskMetrics:
    unavailable = absent("insufficient", "minimum_periodic_returns")
    result = dict.fromkeys(RiskMetrics.model_fields, unavailable)
    daily_values = [p.value for p in daily]
    if daily_values:
        result.update(
            best_daily=valid(max(daily_values)),
            worst_daily=valid(min(daily_values)),
            positive_sessions=valid(sum(v > 0 for v in daily_values)),
            negative_sessions=valid(sum(v < 0 for v in daily_values)),
            flat_sessions=valid(sum(v == 0 for v in daily_values)),
            negative_frequency=valid(Decimal(sum(v < 0 for v in daily_values)) / len(daily_values)),
        )
    if len(values) >= cfg.min_observations:
        factor = cfg.factor
        root = factor.sqrt()
        rf = (1 + cfg.annual_risk_free) ** (1 / factor) - 1
        target = (1 + cfg.annual_target) ** (1 / factor) - 1
        volatility = stdev(values)
        downside = mean([min(ZERO, r - target) ** 2 for r in values]).sqrt()
        result.update(
            volatility=valid(volatility * root),
            sharpe=ratio((mean(values) - rf) * root, volatility, "zero_volatility"),
            sortino=ratio((mean(values) - target) * root, downside, "no_downside"),
            downside_deviation=valid(downside),
            annualized_downside=valid(downside * root),
        )
    result["calmar"] = (
        annual if annual.value is None else ratio(annual.value, abs(drawdown), "zero_drawdown")
    )
    return RiskMetrics.model_validate(result)


class Drawdowns:
    """Update one observation at a time. Equal peaks reset the start of the next episode."""

    def __init__(self, start: datetime, equity: Decimal, session_steps: bool) -> None:
        self.high = equity
        self.peak = start
        self.low = equity
        self.low_time = start
        self.last = start
        self.value = equity
        self.day_index = 0
        self.peak_index = 0
        self.low_index = 0
        self.session_steps = session_steps
        self.worst = ZERO
        self.money = ZERO
        self.worst_peak: datetime | None = None
        self.trough: datetime | None = None
        self.recovery: datetime | None = None
        self.money_peak: datetime | None = None
        self.money_trough: datetime | None = None
        self.episodes = 0
        self.active = False
        self.longest = ZERO
        self.longest_recovery = ZERO
        self.total_closed_duration = ZERO
        self.descent = ZERO
        self.rebound: Decimal | None = None

    def elapsed(self, start: datetime, index: int, end: datetime) -> Decimal:
        if self.session_steps:
            return Decimal(self.day_index - index)
        return Decimal(str((end - start).total_seconds()))

    def update(self, t: datetime, e: Decimal) -> None:
        if t.astimezone(IST).date() != self.last.astimezone(IST).date():
            self.day_index += 1
        self.last, self.value = t, e
        duration = self.elapsed(self.peak, self.peak_index, t)
        if e >= self.high:
            if self.active:
                recovery = self.elapsed(self.low_time, self.low_index, t)
                self.longest_recovery = max(self.longest_recovery, recovery)
                self.longest = max(self.longest, duration)
                self.total_closed_duration += duration
                if self.worst_peak == self.peak:
                    self.recovery, self.rebound = t, recovery
            self.high = self.low = e
            self.peak, self.peak_index = t, self.day_index
            self.active = False
            return
        if not self.active:
            self.episodes += 1
            self.active = True
        if e < self.low:
            self.low, self.low_time, self.low_index = e, t, self.day_index
        loss = self.high - e
        fraction = -loss / self.high
        if fraction < self.worst:
            self.worst, self.worst_peak, self.trough = fraction, self.peak, t
            self.descent = duration
            self.recovery = self.rebound = None
        if loss > self.money:
            self.money, self.money_peak, self.money_trough = loss, self.peak, t
        self.longest = max(self.longest, duration)

    def report(self) -> DrawdownMetrics:
        active_duration = (
            self.elapsed(self.peak, self.peak_index, self.last) if self.active else ZERO
        )
        return DrawdownMetrics(
            maximum_fraction=valid(self.worst),
            maximum_inr=valid(self.money),
            current_fraction=valid(self.value / self.high - 1),
            maximum_duration=valid(self.longest),
            maximum_recovery_duration=valid(self.longest_recovery)
            if self.episodes > int(self.active)
            else absent("not_applicable", "no_recovery"),
            peak_to_trough_duration=valid(self.descent)
            if self.episodes
            else absent("not_applicable", "no_drawdown"),
            trough_to_recovery_duration=valid(self.rebound)
            if self.rebound is not None
            else absent("not_applicable", "no_recovery"),
            underwater_duration=valid(self.total_closed_duration + active_duration),
            episodes=valid(self.episodes),
            unrecovered=valid(int(self.active)),
            peak=self.worst_peak,
            trough=self.trough,
            recovery=self.recovery,
            monetary_peak=self.money_peak,
            monetary_trough=self.money_trough,
        )


def relative(
    daily: list[Point], benchmark: BenchmarkInput | None, cfg: AnalyticsConfig
) -> tuple[BenchmarkMetrics, int, int]:
    out = dict.fromkeys(BenchmarkMetrics.model_fields, absent("missing", "no_benchmark"))
    if benchmark is None:
        return BenchmarkMetrics.model_validate(out), 0, 0
    if cfg.benchmark_id and cfg.benchmark_id != benchmark.identifier:
        raise ValueError("Benchmark identity mismatch.")
    if cfg.benchmark_convention and cfg.benchmark_convention != benchmark.convention:
        raise ValueError("Incompatible benchmark return convention.")
    levels = {p.timestamp: p.level for p in benchmark.points}
    pairs = [
        (p, levels[p.end] / levels[p.start] - 1)
        for p in daily
        if p.start in levels and p.end in levels
    ]
    missing = len(daily) - len(pairs)
    out = dict.fromkeys(out, absent("insufficient", "aligned_sessions"))
    if pairs:
        pg = bg = ONE
        for p, b in pairs:
            pg *= 1 + p.value
            bg *= 1 + b
        out.update(
            cumulative_return=valid(bg - 1),
            relative_wealth=valid(pg / bg - 1),
            excess_return=valid(pg - bg),
        )
        contiguous = all(a[0].end == b[0].start for a, b in pairwise(pairs))
        out["cagr"] = (
            cagr(bg, (pairs[-1][0].end - pairs[0][0].start).total_seconds(), cfg.min_cagr_days)
            if contiguous
            else absent("missing", "noncontiguous_intervals")
        )
    if len(pairs) >= cfg.min_observations:
        factor = cfg.benchmark_factor
        rf = (1 + cfg.annual_risk_free) ** (1 / factor) - 1
        x = [b - rf for _, b in pairs]
        y = [p.value - rf for p, _ in pairs]
        active = [a - b for a, b in zip(y, x, strict=True)]
        tracking = stdev(active)
        out.update(
            tracking_error=valid(tracking * factor.sqrt()),
            information_ratio=ratio(mean(active) * factor.sqrt(), tracking, "zero_tracking_error"),
        )
        mx, my = mean(x), mean(y)
        xx = sum(((v - mx) ** 2 for v in x), ZERO)
        yy = sum(((v - my) ** 2 for v in y), ZERO)
        xy = sum(((a - mx) * (b - my) for a, b in zip(x, y, strict=True)), ZERO)
        if xx:
            beta = xy / xx
            alpha = my - beta * mx
            out.update(
                beta=valid(beta), alpha_periodic=valid(alpha), alpha_annual=valid(alpha * factor)
            )
        else:
            for name in ("beta", "alpha_periodic", "alpha_annual"):
                out[name] = absent("undefined", "zero_benchmark_variance")
        corr = ratio(xy, (xx * yy).sqrt(), "zero_variance")
        out.update(
            correlation=corr, r_squared=valid(corr.value**2) if corr.value is not None else corr
        )
    return BenchmarkMetrics.model_validate(out), missing, len(pairs)


def observation_returns(history: Iterable[PortfolioEquitySnapshot]) -> Iterator[Point]:
    """Stream diagnostic returns at distinct observation times, including overnight changes."""
    previous: PortfolioEquitySnapshot | None = None
    for row in history:
        if (
            not row.valuation_complete
            or row.total_equity is None
            or row.stale_instrument_ids
            or row.unvalued_instrument_ids
            or row.total_equity < 0
        ):
            raise ValueError("An observation return requires reliable nonnegative valuations.")
        if previous is not None:
            if row.snapshot_time_utc < previous.snapshot_time_utc:
                raise ValueError("Equity history is unordered.")
            if row.snapshot_time_utc == previous.snapshot_time_utc:
                if row.total_equity != previous.total_equity:
                    raise ValueError("Conflicting valuations at one timestamp.")
            elif previous.total_equity:
                yield Point(
                    start=previous.snapshot_time_utc,
                    end=row.snapshot_time_utc,
                    value=row.total_equity / previous.total_equity - 1,
                )
            else:
                raise ValueError("Cannot form a return from zero wealth.")
        previous = row
