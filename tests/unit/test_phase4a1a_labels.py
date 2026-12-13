"""Independent financial label arithmetic and causal outcome cases."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from quantedge.market_data import AdjustmentStatus, AvailabilitySource, Timeframe
from quantedge.research.ml_dataset.contracts import LabelSpec
from quantedge.research.ml_dataset.labels import label
from quantedge.strategies import CandleObservation


def candle(index, *, opening=100, high=102, low=98, close=100, delay=0, name="A"):
    start = datetime(2025, 1, 1, 4, tzinfo=UTC) + timedelta(days=index)
    end = start + timedelta(hours=6)
    availability = end + timedelta(seconds=delay)
    return CandleObservation(
        instrument_id=name,
        timeframe=Timeframe.D1,
        bar_open_time_utc=start,
        bar_close_time_utc=end,
        event_time_utc=end,
        availability_time_utc=availability,
        effective_availability_time_utc=availability,
        availability_source=AvailabilitySource.OBSERVED,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
        open_scaled=opening * 10_000,
        high_scaled=high * 10_000,
        low_scaled=low * 10_000,
        close_scaled=close * 10_000,
        volume=100,
        is_complete=True,
        quality_flags=(),
        sequence_number=index,
    )


def definition(kind, **kwargs):
    return LabelSpec(
        name="fixture", kind=kind, horizon_sessions=kwargs.pop("horizon_sessions", 1), **kwargs
    )


@pytest.mark.parametrize(
    ("close", "expected", "binary", "direction"),
    [
        (110, ".10", "positive", "bullish"),
        (105, ".05", "non_positive", "neutral"),
        (95, "-.05", "non_positive", "neutral"),
        (90, "-.10", "non_positive", "bearish"),
    ],
)
def test_forward_and_direction_thresholds(close, expected, binary, direction):
    target = candle(1, high=max(102, close), low=min(98, close), close=close, delay=60)
    raw = label(definition("forward_return"), candle(0), [target], complete_horizon=True)
    assert raw.reference_return == Decimal(expected)
    assert raw.outcome_at == target.bar_close_time_utc
    assert raw.available_at == target.effective_availability_time_utc
    assert (
        label(
            definition("binary", upper=".05"), candle(0), [target], complete_horizon=True
        ).target_class
        == binary
    )
    assert (
        label(
            definition("three_class", upper=".05", lower="-.05"),
            candle(0),
            [target],
            complete_horizon=True,
        ).target_class
        == direction
    )


@pytest.mark.parametrize(
    ("bar", "side", "event", "expected"),
    [
        (candle(1, high=106), "upper", "barrier_touch", ".05"),
        (candle(1, low=94), "lower", "barrier_touch", "-.05"),
        (candle(1, close=102), "vertical", "vertical", ".02"),
        (candle(1, opening=110, high=112, low=90), "upper", "opening_gap", ".10"),
        (candle(1, opening=90, high=110, low=88), "lower", "opening_gap", "-.10"),
        (candle(1, high=107, low=93), None, "ambiguous", None),
    ],
)
def test_barrier_event_conventions(bar, side, event, expected):
    spec = definition("triple_barrier", upper=".05", lower="-.05")
    result = label(spec, candle(0), [bar], complete_horizon=True)
    assert result.event == event and result.target_class == side
    assert result.reference_return == (Decimal(expected) if expected is not None else None)
    assert result.reason == ("ambiguous_barriers" if expected is None else None)
    assert result.available_at == bar.effective_availability_time_utc
    nominal = bar.bar_open_time_utc if event == "opening_gap" else bar.bar_close_time_utc
    assert result.outcome_at == nominal


def test_missing_invalid_truncated_and_cross_instrument_paths():
    spec = definition("forward_return", horizon_sessions=2)
    assert (
        label(spec, candle(0), [None, candle(2)], complete_horizon=True).reason == "missing_candle"
    )
    assert (
        label(spec, candle(0), [candle(1)], complete_horizon=False).reason == "incomplete_horizon"
    )
    invalid = replace(candle(1), close_scaled=0)
    assert (
        label(spec, candle(0), [invalid, candle(2)], complete_horizon=True).reason
        == "invalid_future_price"
    )
    assert (
        label(spec, candle(0), [candle(1, name="B"), candle(2)], complete_horizon=True).reason
        == "invalid_future_price"
    )
    assert (
        label(spec, replace(candle(0), close_scaled=0), [], complete_horizon=False).reason
        == "invalid_entry_price"
    )
