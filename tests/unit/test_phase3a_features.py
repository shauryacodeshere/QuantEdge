"""Numerical and causal checks for the Phase 3A feature reference set."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import pairwise

import polars as pl
import pytest

from quantedge.features import (
    FEATURE_SCHEMA,
    FeatureConfig,
    FeatureEngine,
    FeatureKind,
    FeatureSource,
    FeatureSpec,
    FeatureStatus,
    FeatureView,
    compute_history,
    feature_frame,
)
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    ExchangeCalendar,
    SessionSchedule,
    Timeframe,
    TradingDayEntry,
)
from quantedge.strategies import CandleObservation, ObservationBatch

# Thursday 15:00 IST
OPEN = datetime(2025, 1, 2, 9, 30, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
RETURN = FeatureSpec(kind=FeatureKind.PERCENT_RETURN, timeframe=Timeframe.M1)


def calendar(*, future: bool = False):
    days = (0, 1, 2, 3, 4)
    return ExchangeCalendar.from_entries(
        TradingDayEntry(
            trading_date=(OPEN + timedelta(days=day)).date(),
            is_trading_day=day not in (2, 3),
            session=SessionSchedule() if day not in (2, 3) else None,
            availability_source="OBSERVED",
            availability_time_utc=OPEN + timedelta(days=1) if future else OPEN - MINUTE,
        )
        for day in days
    )


def source(**updates):
    data = dict(
        dataset_id="fixture",
        dataset_version="v1",
        snapshot_digest="a" * 64,
        provider="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
        input_policy_digest="b" * 64,
        implementation_digest="c" * 64,
        instrument_ids=("A", "B"),
        start_time_utc=OPEN - timedelta(hours=6),
        end_time_utc=OPEN + timedelta(days=5),
    )
    return FeatureSource.model_validate({**data, **updates})


def candle(index, price, *, instrument="A", timeframe=Timeframe.M1, opening=OPEN, delay=0):
    start = opening + index * MINUTE
    close = start + timedelta(minutes=timeframe.minutes or 375)
    available = close + timedelta(seconds=delay)
    return CandleObservation(
        instrument,
        timeframe,
        start,
        close,
        close,
        available,
        AvailabilitySource.OBSERVED,
        available,
        "synthetic",
        AdjustmentStatus.RAW,
        price,
        price,
        price,
        price,
        1,
        True,
        (),
        index,
    )


def tick(*bars, decision=None):
    when = decision or max(bar.effective_availability_time_utc for bar in bars)
    return ObservationBatch(when, when, False, bars)


def engine(*, config=None, cal=None, src=None):
    return FeatureEngine(
        config=config or FeatureConfig(specs=(RETURN,)),
        calendar=cal or calendar(),
        source=src or source(),
    )


def test_reference_values_and_batch_incremental_parity(tmp_path):
    two = RETURN.model_copy(update={"periods": 2})
    sma = FeatureSpec(kind=FeatureKind.SMA, timeframe=Timeframe.M1, periods=3)
    dev = FeatureSpec(kind=FeatureKind.PERCENT_DEVIATION, timeframe=Timeframe.M1, periods=3)
    config = FeatureConfig(specs=(RETURN, two, sma, dev))
    bars = [tick(candle(i, price)) for i, price in enumerate([100_0000, 110_0000, 121_0000])]
    runner = engine(config=config)
    incremental = [runner.advance(batch) for batch in bars]
    streaming = list(compute_history(bars, config=config, source=source(), calendar=calendar()))
    assert (
        incremental == streaming
    )  # same arithmetic and serialization, zero batch/incremental tolerance
    assert all(value.status == FeatureStatus.WARMUP for value in incremental[0])
    values = {row.feature_id: row.value for row in incremental[-1]}
    assert values == pytest.approx(
        {
            RETURN.feature_id: 0.10,
            two.feature_id: 0.21,
            sma.feature_id: 331 / 3,
            dev.feature_id: 32 / 331,
        },
        rel=1e-12,
        abs=1e-12,
    )
    assert runner.state_size == 5 and runner.state_capacity == 10
    frame = feature_frame(row for group in streaming for row in group)
    assert frame.schema == FEATURE_SCHEMA and frame.height == 12
    path = tmp_path / "feature-fixture.parquet"
    frame.write_parquet(path)
    assert pl.read_parquet(path).equals(frame)


def test_late_gap_duplicate_and_future_mutation():
    bars = [
        tick(candle(0, 100)),
        tick(candle(2, 200)),
        tick(candle(1, 150, delay=95)),
        tick(candle(3, 220)),
    ]
    baseline = engine()
    emitted = [baseline.advance(batch)[0] for batch in bars]
    assert [value.status for value in emitted] == [
        FeatureStatus.WARMUP,
        FeatureStatus.WARMUP,
        FeatureStatus.UNAVAILABLE,
        FeatureStatus.VALID,
    ]
    assert emitted[2].reason == "late_duplicate_or_overlap"
    assert emitted[-1].value == pytest.approx(0.1)
    edited = engine()
    modified = [*bars[:3], tick(candle(3, 240))]
    new = [edited.advance(batch)[0] for batch in modified]
    assert new[:3] == emitted[:3] and new[-1].value == pytest.approx(0.2)
    revision = replace(
        candle(3, 500),
        availability_time_utc=OPEN + 5 * MINUTE,
        effective_availability_time_utc=OPEN + 5 * MINUTE,
    )
    assert baseline.advance(tick(revision))[0].status == FeatureStatus.UNAVAILABLE
    with pytest.raises(ValueError, match="Duplicate"):
        baseline.advance(tick(candle(5, 10), candle(5, 20)))
    with pytest.raises(ValueError, match="causal"):
        baseline.advance(tick(candle(6, 20, delay=10), decision=OPEN + 7 * MINUTE))
    misdated = replace(candle(6, 20), event_time_utc=OPEN + 8 * MINUTE)
    with pytest.raises(ValueError, match="causal"):
        baseline.advance(tick(misdated))
    with pytest.raises(ValueError, match="increasing"):
        baseline.advance(bars[0])


def test_delayed_estimate_policy_and_missing_inputs():
    delayed = candle(0, 100, delay=10)
    estimated = replace(
        delayed,
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        availability_time_utc=delayed.bar_close_time_utc,
    )
    runner = engine()
    assert runner.advance(tick(estimated))[0].status == FeatureStatus.WARMUP
    value = runner.advance(tick(candle(1, 120)))[0]
    assert value.includes_estimated_inputs and value.value == pytest.approx(0.2)
    strict = engine(config=FeatureConfig(specs=(RETURN,), allow_estimated_availability=False))
    assert strict.advance(tick(estimated))[0].reason == "estimated_availability_disabled"
    unknown = replace(
        candle(2, 130), availability_source=AvailabilitySource.UNKNOWN, availability_time_utc=None
    )
    assert runner.advance(tick(unknown))[0].reason == "unknown_availability"
    assert runner.advance(tick(candle(3, 140)))[0].status == FeatureStatus.WARMUP
    missing = replace(candle(4, 130), close_scaled=None)
    assert runner.advance(tick(missing))[0].reason == "missing_close"
    incomplete = replace(candle(5, 130), is_complete=False)
    assert runner.advance(tick(incomplete))[0].status == FeatureStatus.MISSING
    assert runner.advance(tick(candle(6, 0)))[0].status == FeatureStatus.INVALID
    assert engine(cal=calendar(future=True)).advance(tick(candle(0, 20)))[0].reason == (
        "calendar_unavailable_at_decision"
    )


def test_multi_instrument_and_timeframe_isolation():
    five = FeatureSpec(kind=FeatureKind.PERCENT_RETURN, timeframe=Timeframe.M5)
    runner = engine(config=FeatureConfig(specs=(RETURN, five)))
    runner.advance(tick(candle(0, 100), candle(0, 900, instrument="B")))
    batch = tick(candle(1, 125), candle(1, 900, instrument="B"))
    output = runner.advance(batch)
    view = FeatureView.from_values(batch.decision_time_utc, output)
    assert view.get("A", Timeframe.M1, RETURN.feature_id).value == 0.25
    assert view.get("B", Timeframe.M1, RETURN.feature_id).value == 0
    assert view.get("A", Timeframe.M5, five.feature_id) is None
    # 15:00 starts a canonical 5-minute bucket. No 1m bar becomes part of its lookback.
    first_five = candle(0, 550, timeframe=Timeframe.M5)
    assert runner.advance(tick(first_five))[0].status == FeatureStatus.WARMUP
    assert runner.advance(tick(candle(5, 660, timeframe=Timeframe.M5)))[0].value == 0.2


def test_session_reset_and_carry_requires_verified_adjacent_sessions():
    cal = calendar()
    d1 = RETURN.model_copy(update={"timeframe": Timeframe.D1})
    first_open, _ = cal.session_bounds_utc(OPEN.date())
    friday_open, _ = cal.session_bounds_utc((OPEN + timedelta(days=1)).date())
    monday_open, _ = cal.session_bounds_utc((OPEN + timedelta(days=4)).date())
    bars = [
        tick(candle(0, n, opening=t, timeframe=Timeframe.D1))
        for n, t in ((100, first_open), (110, friday_open), (121, monday_open))
    ]
    reset = engine(config=FeatureConfig(specs=(d1,)), cal=cal)
    assert all(reset.advance(b)[0].status == FeatureStatus.WARMUP for b in bars)
    carry = FeatureConfig(specs=(d1,), session_policy="carry_adjacent_sessions")
    runner = engine(config=carry, cal=cal)
    assert [runner.advance(b)[0].value for b in bars] == [None, 0.1, 0.1]
    runner = engine(config=carry, cal=cal)
    runner.advance(bars[0])
    assert runner.advance(bars[-1])[0].status == FeatureStatus.WARMUP
    incomplete_calendar = ExchangeCalendar.from_entries(
        [cal.get_entry((OPEN + timedelta(days=i)).date()) for i in (0, 1, 3, 4)]
    )
    runner = engine(config=carry, cal=incomplete_calendar)
    runner.advance(bars[1])
    assert runner.advance(bars[2])[0].status == FeatureStatus.WARMUP


def test_identity_validation_and_adjustment_provenance():
    alternate = FeatureSpec(kind=FeatureKind.SMA, timeframe=Timeframe.M1, periods=2)
    assert len(RETURN.feature_id) == 64 and RETURN.lookback == 2
    assert alternate.feature_id != RETURN.feature_id
    with pytest.raises(ValueError, match="Duplicate"):
        FeatureConfig(specs=(RETURN, RETURN))
    with pytest.raises(ValueError):
        FeatureSpec(kind=FeatureKind.SMA, timeframe=Timeframe.M1, periods=0)
    first = engine(config=FeatureConfig(specs=(RETURN, alternate)))
    reordered = engine(config=FeatureConfig(specs=(alternate, RETURN)))
    assert first.manifest.manifest_id == reordered.manifest.manifest_id
    assert (
        engine(src=source(dataset_version="v2")).manifest.manifest_id
        != engine().manifest.manifest_id
    )
    assert (
        engine(src=source(implementation_digest="d" * 64)).manifest.manifest_id
        != engine().manifest.manifest_id
    )
    assert engine(cal=calendar(future=True)).manifest.manifest_id != engine().manifest.manifest_id
    basis = AdjustmentStatus.PROVIDER_ADJUSTED
    with pytest.raises(ValueError, match="basis"):
        engine(src=source(adjustment_status=basis))
    spec = RETURN.model_copy(update={"adjustment_status": basis})
    adjusted = engine(config=FeatureConfig(specs=(spec,)), src=source(adjustment_status=basis))
    assert adjusted.manifest.adjusted_history_limitation == "retrospective_or_unverified_basis"
    invalid = adjusted.advance(tick(candle(0, 10)))[0]
    assert invalid.status == FeatureStatus.INVALID and invalid.value is None
    valid_bar = replace(candle(1, 20), adjustment_status=basis)
    assert adjusted.advance(tick(valid_bar))[0].adjustment_status == basis


def indicator(kind, **params):
    return FeatureSpec(kind=kind, timeframe=Timeframe.M1, **params)


def test_phase3b1_recursive_values_against_independent_references():
    from decimal import Decimal
    from statistics import stdev

    prices = [10, 11, 10, 13, 12, 14, 14, 9, 12]
    values = list(map(Decimal, prices))

    def reference(samples, period, alpha):
        result = [None] * (period - 1)
        previous = sum(samples[:period]) / period
        result.append(previous)
        for value in samples[period:]:
            previous = alpha * value + (1 - alpha) * previous
            result.append(previous)
        return result

    macd_kinds = (FeatureKind.MACD, FeatureKind.MACD_SIGNAL, FeatureKind.MACD_HISTOGRAM)
    specs = tuple(
        indicator(kind, fast_period=2, slow_period=3, signal_period=2) for kind in macd_kinds
    )
    ema = indicator(FeatureKind.EMA, periods=2)
    rsi = indicator(FeatureKind.RSI, periods=3)
    atr = indicator(FeatureKind.ATR, periods=3)
    vol = indicator(FeatureKind.RETURN_VOLATILITY, periods=3)
    config = FeatureConfig(specs=(*specs, ema, rsi, atr, vol))
    runner = engine(config=config)
    batches = []
    for i, price in enumerate(prices):
        bar = candle(i, price * 10_000)
        batches.append(
            tick(replace(bar, high_scaled=(price + 1) * 10_000, low_scaled=(price - 1) * 10_000))
        )
    rows = [runner.advance(batch) for batch in batches]
    assert rows == list(
        compute_history(batches, config=config, source=source(), calendar=calendar())
    )
    by_tick = [{row.feature_id: row for row in batch} for batch in rows]
    fast = reference(values, 2, Decimal(2) / 3)
    slow = reference(values, 3, Decimal(1) / 2)
    macd = [f - s for f, s in zip(fast[2:], slow[2:], strict=True)]
    signal = [None] * 2 + reference(macd, 2, Decimal(2) / 3)
    spread = [None] * 2 + macd
    histogram = [None if s is None else m - s for m, s in zip(spread, signal, strict=True)]
    deltas = [current - prev for prev, current in pairwise(values)]
    gains = reference([max(0, d) for d in deltas], 3, Decimal(1) / 3)
    losses = reference([max(0, -d) for d in deltas], 3, Decimal(1) / 3)
    rsi_ref = [None] + [
        None if gain is None or loss is None else 100 * gain / (gain + loss)
        for gain, loss in zip(gains, losses, strict=True)
    ]
    true_ranges = [Decimal(2)] + [
        max(Decimal(2), abs(current + 1 - prev), abs(current - 1 - prev))
        for prev, current in pairwise(values)
    ]
    returns = [float(d / prev) for d, prev in zip(deltas, values, strict=False)]
    vol_ref = [None] * 3 + [stdev(returns[i - 3 : i]) for i in range(3, len(returns) + 1)]
    expected = (
        fast,
        spread,
        signal,
        histogram,
        rsi_ref,
        reference(true_ranges, 3, Decimal(1) / 3),
        vol_ref,
    )
    for spec, series in zip((ema, *specs, rsi, atr, vol), expected, strict=True):
        for group, value in zip(by_tick, series, strict=True):
            actual = group[spec.feature_id]
            if value is None:
                assert actual.status == FeatureStatus.WARMUP
            else:
                assert actual.value == pytest.approx(float(value), abs=1e-12)
    # Fast EMA is shared between EMA and MACD. Both MACD derivative rows share signal EMA.
    assert runner.recursive_nodes == 6
    assert runner.state_size == 5 and runner.state_capacity == 10


@pytest.mark.parametrize(
    ("prices", "expected_rsi"),
    [
        ([10, 11, 12, 13], 100),
        ([13, 12, 11, 10], 0),
        ([10, 10, 10, 10], 50),
    ],
)
def test_phase3b1_rising_falling_and_flat_windows(prices, expected_rsi):
    from math import sqrt
    from statistics import stdev

    kinds = (
        FeatureKind.RSI,
        FeatureKind.BOLLINGER_MIDDLE,
        FeatureKind.BOLLINGER_UPPER,
        FeatureKind.BOLLINGER_LOWER,
        FeatureKind.Z_SCORE,
        FeatureKind.ROC,
        FeatureKind.RETURN_VOLATILITY,
    )
    specs = tuple(indicator(kind, periods=3) for kind in kinds)
    runner = engine(config=FeatureConfig(specs=specs))
    for i, price in enumerate(prices):
        result = runner.advance(tick(candle(i, price * 10_000)))
    out = {
        spec.kind: next(row.value for row in result if row.feature_id == spec.feature_id)
        for spec in specs
    }
    mean = sum(prices[-3:]) / 3
    sd = sqrt(sum((p - mean) ** 2 for p in prices[-3:]) / 3)
    assert out[FeatureKind.RSI] == expected_rsi
    assert out[FeatureKind.BOLLINGER_MIDDLE] == mean
    assert out[FeatureKind.BOLLINGER_UPPER] == pytest.approx(mean + 2 * sd)
    assert out[FeatureKind.BOLLINGER_LOWER] == pytest.approx(mean - 2 * sd)
    assert out[FeatureKind.Z_SCORE] == pytest.approx((prices[-1] - mean) / sd if sd else 0)
    assert out[FeatureKind.ROC] == pytest.approx(prices[-1] / prices[0] - 1)
    assert out[FeatureKind.RETURN_VOLATILITY] == pytest.approx(
        stdev(b / a - 1 for a, b in pairwise(prices)), abs=1e-14
    )


def test_phase3b1_atr_overnight_gap_and_missing_session():
    tr, atr = indicator(FeatureKind.TRUE_RANGE), indicator(FeatureKind.ATR, periods=2)
    cal = calendar()
    friday = (OPEN + timedelta(days=1)).date()
    monday = (OPEN + timedelta(days=4)).date()
    thursday_close = cal.session_bounds_utc(OPEN.date())[1]
    friday_open, friday_close = cal.session_bounds_utc(friday)
    monday_open, _ = cal.session_bounds_utc(monday)

    def bar_at(opening, close):
        return tick(
            replace(
                candle(0, close * 10_000, opening=opening),
                high_scaled=(close + 1) * 10_000,
                low_scaled=(close - 1) * 10_000,
            )
        )

    batches = [
        bar_at(thursday_close - MINUTE, 100),
        bar_at(friday_open, 110),
        bar_at(friday_open + 2 * MINUTE, 120),
        bar_at(friday_close - MINUTE, 130),
        bar_at(monday_open, 140),
    ]
    for session_policy, overnight in (("reset", False), ("carry_adjacent_sessions", True)):
        runner = engine(
            config=FeatureConfig(specs=(tr, atr), session_policy=session_policy), cal=cal
        )
        outputs = [
            {row.feature_id: row.value for row in runner.advance(batch)} for batch in batches
        ]
        assert [out[tr.feature_id] for out in outputs] == [
            2,
            11 if overnight else 2,
            2,
            2,
            11 if overnight else 2,
        ]
        assert [out[atr.feature_id] for out in outputs] == [
            None,
            6.5 if overnight else None,
            None,
            None,
            6.5 if overnight else None,
        ]
    # Even carry mode cannot jump over a trading session with no opening evidence.
    runner = engine(
        config=FeatureConfig(specs=(tr, atr), session_policy="carry_adjacent_sessions"), cal=cal
    )
    runner.advance(batches[0])
    assert (
        next(row.value for row in runner.advance(batches[-1]) if row.feature_id == tr.feature_id)
        == 2
    )


def test_phase3b1_invalid_ohlc_and_late_arrival_isolate_recursive_state():
    ema, atr = indicator(FeatureKind.EMA, periods=2), indicator(FeatureKind.ATR, periods=2)
    runner = engine(config=FeatureConfig(specs=(ema, atr)))
    first = replace(candle(0, 100_0000), high_scaled=101_0000, low_scaled=99_0000)
    second = replace(candle(1, 110_0000), high_scaled=109_0000)
    third = replace(candle(2, 120_0000), high_scaled=None)
    fourth = replace(
        candle(3, 130_0000),
        high_scaled=131_0000,
        low_scaled=129_0000,
        availability_source=AvailabilitySource.ESTIMATED_RULE,
    )
    groups = [
        {row.feature_id: row for row in runner.advance(tick(bar))}
        for bar in (first, second, third, fourth)
    ]
    assert groups[1][atr.feature_id].reason == "invalid_ohlc"
    assert groups[2][atr.feature_id].reason == "missing_ohlc"
    assert groups[1][ema.feature_id].value == 105
    assert groups[-1][atr.feature_id].status == FeatureStatus.WARMUP
    assert groups[-1][ema.feature_id].includes_estimated_inputs
    historical = replace(
        first,
        availability_time_utc=OPEN + 4 * MINUTE + timedelta(seconds=30),
        effective_availability_time_utc=OPEN + 4 * MINUTE + timedelta(seconds=30),
    )
    assert all(row.status == FeatureStatus.UNAVAILABLE for row in runner.advance(tick(historical)))
    last = next(
        row for row in runner.advance(tick(candle(4, 140_0000))) if row.feature_id == atr.feature_id
    )
    assert last.value == 6 and last.includes_estimated_inputs


def test_phase3b1_validated_defaults_units_and_legacy_identifiers():
    from quantedge.features.contracts import feature_digest

    assert indicator(FeatureKind.RSI).periods == indicator(FeatureKind.ATR).periods == 14
    assert indicator(FeatureKind.BOLLINGER_UPPER).multiplier == 2
    assert indicator(FeatureKind.MACD_SIGNAL).lookback == 34
    assert indicator(FeatureKind.MACD).lookback == 26
    assert indicator(FeatureKind.RETURN_VOLATILITY).unit == "fraction_per_1m_bar"
    assert indicator(FeatureKind.ROC).unit == "fraction"
    assert (
        indicator(FeatureKind.BOLLINGER_UPPER).feature_id
        != indicator(FeatureKind.BOLLINGER_UPPER, multiplier=3).feature_id
    )
    assert RETURN.feature_id == feature_digest(
        {
            "kind": "percent_return",
            "timeframe": "1m",
            "periods": 1,
            "adjustment_status": "RAW",
            "methodology_version": "1.0",
            "required_input": "close_scaled",
        }
    )
    with pytest.raises(ValueError, match="fast < slow"):
        indicator(FeatureKind.MACD, fast_period=26)
    with pytest.raises(ValueError, match="at least two"):
        indicator(FeatureKind.RETURN_VOLATILITY, periods=1)
    with pytest.raises(ValueError, match="Bollinger"):
        indicator(FeatureKind.EMA, multiplier=2)
