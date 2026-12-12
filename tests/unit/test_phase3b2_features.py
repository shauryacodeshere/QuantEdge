"""Independent numerical and causal checks for advanced features."""

from dataclasses import replace
from datetime import time, timedelta

import pytest

from quantedge.features import (
    AlignmentSpec,
    FeatureConfig,
    FeatureKind,
    FeatureSpec,
    FeatureStatus,
    OpeningGapEvidence,
    compute_history,
)
from quantedge.market_data import (
    AdjustmentStatus,
    ExchangeCalendar,
    ExchangeSessionSegment,
    SessionSchedule,
    SessionType,
    Timeframe,
    TradingDayEntry,
)

from .test_phase3a_features import MINUTE, OPEN, candle, engine, source, tick
from .test_phase3a_features import calendar as base_calendar


def calendar():
    base = base_calendar()
    return ExchangeCalendar.from_entries(
        base.get_entry((OPEN + timedelta(days=day)).date()).model_copy(
            update={"availability_time_utc": OPEN - timedelta(days=1)}
        )
        for day in range(5)
    )


def spec(kind, periods=None, timeframe=Timeframe.M1, **kwargs):
    if periods is not None:
        kwargs["periods"] = periods
    return FeatureSpec(kind=kind, timeframe=timeframe, **kwargs)


def pick(rows, feature, instrument="A"):
    return next(
        row
        for row in rows
        if row.instrument_id == instrument and row.feature_id == feature.feature_id
    )


def priced(index, price, *, volume=1, **kwargs):
    return replace(candle(index, price * 10_000, **kwargs), volume=volume)


def test_volume_indicators_and_missing_prefix():
    vwap, rvol, obv, mfi = (
        spec(FeatureKind.SESSION_VWAP),
        spec(FeatureKind.RVOL, 1),
        spec(FeatureKind.OBV),
        spec(FeatureKind.MFI, 2),
    )
    runner = engine(config=FeatureConfig(specs=(vwap, rvol, obv, mfi)), cal=calendar())
    opening = calendar().session_bounds_utc(OPEN.date())[0]
    bars = [
        replace(priced(0, 100, volume=1, opening=opening), high_scaled=1_030_000),
        priced(1, 110, volume=3, opening=opening),
        priced(2, 100, volume=2, opening=opening),
        priced(3, 100, volume=0, opening=opening),
        priced(4, 100, volume=None, opening=opening),
        priced(5, 100, volume=10, opening=opening),
    ]
    rows = [runner.advance(tick(bar)) for bar in bars]
    assert pick(rows[0], vwap).value == 101
    assert pick(rows[1], vwap).value == 107.75
    assert pick(rows[1], obv).value == 3
    assert pick(rows[2], obv).value == 1
    assert pick(rows[1], rvol).value == 3
    assert pick(rows[1], mfi).status == FeatureStatus.WARMUP
    assert pick(rows[2], mfi).value == pytest.approx(100 * 330 / 530)
    assert pick(rows[3], mfi).value == 0
    assert pick(rows[3], rvol).value == 0
    assert pick(rows[3], vwap).value == pick(rows[2], vwap).value
    assert all(pick(rows[4], f).status == FeatureStatus.MISSING for f in (vwap, rvol, obv, mfi))
    assert pick(rows[5], obv).value == 0
    assert pick(rows[5], vwap).reason == "incomplete_session_prefix"
    next_open = opening + timedelta(days=1)
    zero = runner.advance(tick(priced(0, 100, volume=0, opening=next_open)))
    assert pick(zero, vwap).reason == "zero_session_volume"
    healthy = runner.advance(tick(priced(1, 100, volume=2, opening=next_open)))
    assert pick(healthy, rvol).reason == "zero_volume_baseline"
    assert pick(healthy, vwap).value == 100
    assert pick(runner.advance(tick(priced(2, 100, volume=2, opening=next_open))), mfi).value == 50


def test_slot_baseline_excludes_current_session_and_other_slots():
    slot = spec(FeatureKind.SLOT_RVOL, 2)
    runner = engine(config=FeatureConfig(specs=(slot,)), cal=calendar())
    first = calendar().session_bounds_utc(OPEN.date())[0]
    for day, volume in [(0, 10), (1, 20), (4, 60)]:
        opening = first + timedelta(days=day)
        row = pick(runner.advance(tick(priced(0, 100, volume=volume, opening=opening))), slot)
        if day < 4:
            assert row.status == FeatureStatus.WARMUP
        else:
            assert row.value == 4
        runner.advance(tick(priced(1, 100, volume=999, opening=opening)))
    assert runner.state_size <= runner.state_capacity


def test_wilder_directional_reference_and_invalid_range_reset():
    plus, minus, adx = (
        spec(k, 2) for k in (FeatureKind.PLUS_DI, FeatureKind.MINUS_DI, FeatureKind.ADX)
    )
    runner = engine(config=FeatureConfig(specs=(plus, minus, adx)))
    # TRs are 2, 3, 3, 3. Signed movements are +1, +2, -2, -2.
    # Wilder sums after the first two transitions are TR 5, +DM 3, -DM 0.
    bars = [
        replace(priced(i, close), high_scaled=(close + 1) * 10_000, low_scaled=(close - 1) * 10_000)
        for i, close in enumerate([10, 11, 13, 11, 9])
    ]
    rows = [runner.advance(tick(bar)) for bar in bars]
    assert pick(rows[1], plus).status == FeatureStatus.WARMUP
    assert pick(rows[2], plus).value == 60
    assert pick(rows[2], minus).value == 0
    assert pick(rows[2], adx).status == FeatureStatus.WARMUP
    assert pick(rows[3], plus).value == pytest.approx(100 * 1.5 / 5.5)
    assert pick(rows[3], minus).value == pytest.approx(100 * 2 / 5.5)
    first_adx = (100 + 100 * 0.5 / 3.5) / 2
    assert pick(rows[3], adx).value == pytest.approx(first_adx)
    assert pick(rows[4], adx).value == pytest.approx((first_adx + 100 * 2.25 / 3.75) / 2)
    invalid = replace(priced(5, 10), high_scaled=1)
    assert pick(runner.advance(tick(invalid)), adx).status == FeatureStatus.INVALID
    for i in range(6, 9):
        flat = runner.advance(tick(priced(i, 10)))
    assert pick(flat, plus).value == pick(flat, minus).value == 0
    assert pick(flat, adx).status == FeatureStatus.WARMUP
    assert pick(runner.advance(tick(priced(9, 10))), adx).value == 0


def test_benchmark_returns_pair_exact_intervals_and_reset_after_delays():
    alignment = AlignmentSpec(instrument_id="B", timeframe=Timeframe.M1, max_age_seconds=120)
    pearson, beta, excess, relative = (
        spec(FeatureKind.PEARSON, 2, alignment=alignment),
        spec(FeatureKind.BETA, 2, alignment=alignment),
        spec(FeatureKind.ARITHMETIC_EXCESS, alignment=alignment),
        spec(FeatureKind.GEOMETRIC_RELATIVE, alignment=alignment),
    )
    config = FeatureConfig(specs=(pearson, beta, excess, relative))
    runner = engine(config=config, cal=calendar())
    batches = [
        tick(priced(i, a), priced(i, b, instrument="B"))
        for i, (a, b) in enumerate([(100, 100), (120, 110), (120, 110), (120, 110)])
    ]
    rows = [runner.advance(batch) for batch in batches]
    assert pick(rows[1], beta).status == FeatureStatus.WARMUP
    assert pick(rows[1], excess).value == pytest.approx(0.10)
    assert pick(rows[1], relative).value == pytest.approx(1.2 / 1.1 - 1)
    assert pick(rows[2], pearson).value == pytest.approx(1)
    assert pick(rows[2], beta).value == pytest.approx(2)
    assert pick(rows[3], beta).reason == pick(rows[3], pearson).reason == "zero_return_variance"
    delayed = priced(4, 121, instrument="B", delay=30)
    later = [
        tick(priced(4, 144)),
        tick(delayed),
        tick(priced(5, 144), priced(5, 121, instrument="B")),
        tick(priced(6, 144), priced(6, 121, instrument="B")),
        tick(priced(7, 144), priced(7, 121, instrument="B")),
    ]
    more = [runner.advance(batch) for batch in later]
    assert pick(more[0], excess).reason == "unmatched_return_interval"
    assert all(row.instrument_id == "B" for row in more[1])
    assert pick(more[2], beta).status == FeatureStatus.WARMUP
    assert pick(more[3], beta).reason == "zero_return_variance"
    assert pick(more[4], excess).value == 0
    assert rows + more == list(
        compute_history(batches + later, config=config, source=source(), calendar=calendar())
    )
    mutated = [*batches, tick(priced(4, 1000)), *later[1:]]
    assert (
        rows
        == list(compute_history(mutated, config=config, source=source(), calendar=calendar()))[:4]
    )


def test_cross_timeframe_uses_eligible_close_and_actual_availability():
    slow = spec(FeatureKind.SMA, 1, Timeframe.M5)
    join = spec(
        FeatureKind.ALIGNED_VALUE,
        alignment=AlignmentSpec(
            timeframe=Timeframe.M5, feature_id=slow.feature_id, max_age_seconds=70, max_points=1
        ),
    )
    config = FeatureConfig(specs=(slow, join))
    runner = engine(config=config, cal=calendar())
    opening = calendar().session_bounds_utc(OPEN.date())[0]

    def minute(i):
        return priced(i, 100, opening=opening)

    slow_bar = priced(0, 90, timeframe=Timeframe.M5, opening=opening, delay=30)
    assert pick(runner.advance(tick(minute(4))), join).reason == "missing_dependency"
    batches = [
        tick(minute(5), slow_bar),
        tick(minute(6)),
        tick(
            minute(9),
            replace(priced(5, 92, timeframe=Timeframe.M5, opening=opening), is_complete=False),
        ),
        tick(minute(14), priced(10, 93, timeframe=Timeframe.M5, opening=opening)),
    ]
    rows = [runner.advance(batch) for batch in batches]
    assert pick(rows[0], join).value == 90
    assert pick(rows[1], join).reason == "stale_dependency"
    assert pick(rows[2], join).reason == "unavailable_dependency"
    assert pick(rows[3], join).value == 93
    other = engine(config=config, cal=calendar())
    other.advance(tick(minute(4)))
    assert other.advance(tick(*reversed(batches[0].observations))) == rows[0]
    assert join.alignment is not None
    longer = spec(
        FeatureKind.ALIGNED_VALUE,
        alignment=join.alignment.model_copy(update={"max_age_seconds": 300}),
    )
    same_tick = engine(config=FeatureConfig(specs=(longer, slow)), cal=calendar())
    rw = same_tick.advance(
        tick(
            minute(4),
            priced(0, 99, timeframe=Timeframe.M5, opening=opening),
            priced(5, 105, timeframe=Timeframe.M5, opening=opening),
        )
    )
    assert pick(rw, longer).value == 99


def test_opening_gap_requires_available_action_coverage_and_eligible_tail():
    gap = spec(FeatureKind.OPENING_GAP)
    cal = calendar()
    friday = OPEN.date() + timedelta(days=1)
    monday = friday + timedelta(days=3)
    prev_open, prev_close = cal.session_bounds_utc(friday)
    next_open = cal.session_bounds_utc(monday)[0]
    last = priced(int((prev_close - prev_open) / MINUTE) - 1, 100, opening=prev_open)
    first = replace(
        priced(0, 111, opening=next_open, delay=20), open_scaled=1_100_000, low_scaled=1_100_000
    )

    def evaluate(outcome="clear", known=None, prior=last, adjustment=AdjustmentStatus.RAW):
        configured = spec(FeatureKind.OPENING_GAP, adjustment_status=adjustment)
        evidence = OpeningGapEvidence(
            instrument_id="A",
            session_date=monday,
            known_at_utc=known or next_open,
            outcome=outcome,
            source_reference="fixture",
        )
        runner = engine(
            config=FeatureConfig(specs=(configured,), opening_gap_evidence=(evidence,)),
            src=source(adjustment_status=adjustment),
            cal=cal,
        )
        if prior is not None:
            runner.advance(tick(replace(prior, adjustment_status=adjustment)))
        assert runner.advance(tick(decision=next_open + MINUTE)) == ()
        return pick(runner.advance(tick(replace(first, adjustment_status=adjustment))), configured)

    measured = evaluate()
    assert measured.value == 0.10
    assert measured.decision_time_utc == first.effective_availability_time_utc
    assert evaluate(outcome="corporate_action").reason == "corporate_action_discontinuity"
    assert evaluate(prior=None).reason == "missing_previous_eligible_session_close"
    assert evaluate(known=next_open + 2 * MINUTE).reason == "missing_corporate_action_coverage"
    assert (
        evaluate(adjustment=AdjustmentStatus.PROVIDER_ADJUSTED).reason
        == "opening_gap_requires_raw_basis"
    )
    assert gap.unit == "fraction"
    assert last.bar_close_time_utc == prev_close


def test_exceptional_session_progress_excludes_break_and_slot_rvol():
    day = OPEN.date()
    schedule = SessionSchedule(
        session_type=SessionType.SPECIAL,
        segments=(
            ExchangeSessionSegment(segment_id="first", open_ist=time(9, 15), close_ist=time(9, 16)),
            ExchangeSessionSegment(segment_id="second", open_ist=time(10), close_ist=time(10, 2)),
        ),
    )
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=day,
                is_trading_day=True,
                session=schedule,
                availability_source="OBSERVED",
                availability_time_utc=OPEN - timedelta(days=1),
            )
        ]
    )
    progress, slot, vwap = (
        spec(FeatureKind.SESSION_PROGRESS),
        spec(FeatureKind.SLOT_RVOL, 1),
        spec(FeatureKind.SESSION_VWAP),
    )
    runner = engine(config=FeatureConfig(specs=(progress, slot, vwap)), cal=cal)
    segments = schedule.segment_bounds_utc(day)
    rows = [
        runner.advance(tick(priced(i, price, opening=opening)))
        for i, price, opening in [
            (0, 100, segments[0][0]),
            (0, 110, segments[1][0]),
            (1, 120, segments[1][0]),
        ]
    ]
    assert [pick(row, progress).value for row in rows] == pytest.approx([1 / 3, 2 / 3, 1])
    assert pick(rows[1], slot).reason == "no_compatible_regular_session_slot"
    assert pick(rows[2], vwap).value == 110


def test_alignment_session_carry_is_explicit_and_does_not_synthesize_returns():
    cal = calendar()
    opening, closing = cal.session_bounds_utc(OPEN.date())
    next_open = cal.session_bounds_utc(OPEN.date() + timedelta(days=1))[0]
    previous = priced(int((closing - opening) / MINUTE) - 1, 80, instrument="B", opening=opening)
    settings = AlignmentSpec(
        instrument_id="B", timeframe=Timeframe.M1, max_age_seconds=86_400, max_points=2
    )
    isolated = spec(FeatureKind.ALIGNED_VALUE, alignment=settings)
    carry = settings.model_copy(update={"session_carry": "allow_prior_sessions"})
    allowed = spec(FeatureKind.ALIGNED_VALUE, alignment=carry)
    excess = spec(FeatureKind.ARITHMETIC_EXCESS, alignment=carry)
    runner = engine(config=FeatureConfig(specs=(isolated, allowed, excess)), cal=cal)
    runner.advance(tick(previous))
    rows = runner.advance(tick(priced(0, 110, opening=next_open)))
    assert pick(rows, isolated).reason == "dependency_session_mismatch"
    assert pick(rows, allowed).value == 80
    assert pick(rows, excess).reason == "unmatched_return_interval"


def test_benchmark_zero_asset_variance_and_input_scope():
    settings = AlignmentSpec(instrument_id="B", timeframe=Timeframe.M1, max_age_seconds=0)
    corr = spec(FeatureKind.PEARSON, 2, alignment=settings)
    beta = spec(FeatureKind.BETA, 2, alignment=settings)
    config = FeatureConfig(specs=(corr, beta))
    with pytest.raises(ValueError, match="outside the feature universe"):
        engine(config=config, src=source(instrument_ids=("A",)))
    runner = engine(config=config)
    for i, b in enumerate((100, 110, 110)):
        rows = runner.advance(tick(priced(i, 100), priced(i, b, instrument="B")))
    assert pick(rows, corr).reason == "zero_return_variance"
    assert pick(rows, beta).value == 0
    rows = runner.advance(tick(priced(3, 100)))
    assert pick(rows, beta).reason == "stale_dependency"


def test_join_waits_for_delayed_dependency_and_preserves_input_provenance():
    settings = AlignmentSpec(instrument_id="B", timeframe=Timeframe.M1, max_age_seconds=60)
    join = spec(FeatureKind.ALIGNED_VALUE, alignment=settings)
    config = FeatureConfig(specs=(join,))
    runner = engine(config=config)
    asset = priced(0, 100)
    benchmark = priced(0, 80, instrument="B", delay=15)
    with pytest.raises(ValueError, match="outside the causal decision"):
        runner.advance(tick(asset, benchmark, decision=asset.effective_availability_time_utc))
    values = runner.advance(tick(asset, benchmark))
    joined = pick(values, join)
    assert joined.value == 80
    assert joined.effective_availability_time_utc == benchmark.effective_availability_time_utc
    assert config == FeatureConfig.model_validate_json(config.model_dump_json())
    tightened = settings.model_copy(update={"max_age_seconds": 0})
    assert spec(FeatureKind.ALIGNED_VALUE, alignment=tightened).feature_id != join.feature_id
