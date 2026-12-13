"""Exact theoretical close-reference labels over calendar-indexed daily observations."""

from collections.abc import Sequence
from datetime import datetime
from decimal import ROUND_HALF_EVEN, Decimal, localcontext

from quantedge.market_data import AvailabilitySource
from quantedge.research.ml_dataset.contracts import LabelKind, LabelResult, LabelSpec
from quantedge.strategies import CandleObservation

RETURN_QUANTUM = Decimal("0.000000000001")


def _valid(bar: CandleObservation) -> bool:
    return (
        bar.is_complete
        and bar.availability_source == AvailabilitySource.OBSERVED
        and bar.availability_time_utc is not None
        and bar.bar_close_time_utc <= bar.effective_availability_time_utc
        and 0
        < bar.low_scaled
        <= min(bar.open_scaled, bar.close_scaled)
        <= max(bar.open_scaled, bar.close_scaled)
        <= bar.high_scaled
    )


def label(
    spec: LabelSpec,
    anchor: CandleObservation,
    forward: Sequence[CandleObservation | None],
    *,
    complete_horizon: bool,
) -> LabelResult:
    """Consume expected calendar slots in nominal order and stop at the first resolved outcome."""
    with localcontext() as arithmetic:
        arithmetic.prec = 50
        return _evaluate(spec, anchor, forward, complete_horizon=complete_horizon)


def _evaluate(
    spec: LabelSpec,
    anchor: CandleObservation,
    forward: Sequence[CandleObservation | None],
    *,
    complete_horizon: bool,
) -> LabelResult:
    if not _valid(anchor):
        return LabelResult(reason="invalid_entry_price")
    entry = Decimal(anchor.close_scaled)
    highest = entry * (1 + spec.upper) if spec.upper is not None else None
    lowest = entry * (1 + spec.lower) if spec.lower is not None else None
    available = anchor.effective_availability_time_utc
    prior = anchor.bar_close_time_utc
    for offset, bar in enumerate(forward[: spec.horizon_sessions], 1):
        if bar is None:
            return LabelResult(reason="missing_candle")
        if (
            not _valid(bar)
            or bar.instrument_id != anchor.instrument_id
            or bar.timeframe != anchor.timeframe
            or bar.adjustment_status != anchor.adjustment_status
            or bar.bar_open_time_utc <= prior
        ):
            return LabelResult(reason="invalid_future_price")
        prior = bar.bar_close_time_utc
        available = max(available, bar.effective_availability_time_utc)
        if spec.kind == LabelKind.TRIPLE_BARRIER and highest is not None and lowest is not None:
            opening = Decimal(bar.open_scaled)
            if opening >= highest or opening <= lowest:
                side = "upper" if opening >= highest else "lower"
                return _result(
                    opening / entry - 1, side, "opening_gap", bar, available, opening=True
                )
            upper_hit = bar.high_scaled >= highest
            lower_hit = bar.low_scaled <= lowest
            if upper_hit and lower_hit:
                return LabelResult("ambiguous_barriers", prior, available, event="ambiguous")
            if upper_hit or lower_hit:
                side = "upper" if upper_hit else "lower"
                crossed = highest if upper_hit else lowest
                return _result(crossed / entry - 1, side, "barrier_touch", bar, available)
        if offset == spec.horizon_sessions and complete_horizon:
            change = Decimal(bar.close_scaled) / entry - 1
            direction = _classify(spec, change)
            return _result(change, direction, "vertical", bar, available)
    return LabelResult(reason="incomplete_horizon")


def _classify(spec: LabelSpec, change: Decimal) -> str | None:
    if spec.kind == LabelKind.TRIPLE_BARRIER:
        return "vertical"
    if spec.kind == LabelKind.BINARY and spec.upper is not None:
        return "positive" if change > spec.upper else "non_positive"
    if spec.kind == LabelKind.THREE_CLASS and spec.upper is not None and spec.lower is not None:
        if change > spec.upper:
            return "bullish"
        return "bearish" if change < spec.lower else "neutral"
    return None


def _result(
    change: Decimal,
    direction: str | None,
    event: str,
    bar: CandleObservation,
    available: datetime,
    *,
    opening: bool = False,
) -> LabelResult:
    return LabelResult(
        outcome_at=bar.bar_open_time_utc if opening else bar.bar_close_time_utc,
        available_at=available,
        reference_return=change.quantize(RETURN_QUANTUM, rounding=ROUND_HALF_EVEN),
        target_class=direction,
        event=event,
    )
