"""Numerical and causal checks for the Phase 3C strategy-facing observations."""

from dataclasses import FrozenInstanceError, replace
from datetime import timedelta

import pytest

from quantedge.backtesting.replay import TimeBoundedStrategyContext
from quantedge.features import (
    EvidenceQuality,
    FeatureConfig,
    FeatureKind,
    RegimeScope,
    RegimeSpec,
    TrendDirection,
    TrendStrength,
    VolatilityRegime,
    compute_views,
    regime_id,
)
from quantedge.market_data import AdjustmentStatus, AvailabilitySource, Timeframe
from quantedge.strategies import FeatureStrategyContext

from .test_phase3a_features import OPEN, engine, source, tick
from .test_phase3b2_features import calendar, priced, spec


def setup(volatility=FeatureKind.NORMALIZED_ATR, **policy):
    fast, slow, adx, vol = (
        spec(FeatureKind.EMA, 1),
        spec(FeatureKind.EMA, 2),
        spec(FeatureKind.ADX, 1),
        spec(volatility, 1 if volatility == FeatureKind.NORMALIZED_ATR else 2),
    )
    policy.setdefault("max_age_seconds", 60)
    policy.setdefault("reference_window", 2)
    regime = RegimeSpec(
        timeframe=Timeframe.M1,
        fast_ema_id=fast.feature_id,
        slow_ema_id=slow.feature_id,
        adx_id=adx.feature_id,
        volatility_id=vol.feature_id,
        **policy,
    )
    return FeatureConfig(specs=(fast, slow, adx, vol), regimes=(regime,)), regime


def observed(runner, regime, *bars, decision=None, name="A"):
    view = runner.advance_view(tick(*bars, decision=decision))
    result = view.get_regime(name, Timeframe.M1, regime_id(regime), scope=regime.scope)
    assert result is not None
    return result


def test_independent_trend_strength_and_volatility_against_numerical_reference():
    config, regime = setup()
    runner = engine(config=config, cal=calendar())
    volumes = []
    for i, price in enumerate((100, 110, 132, 133, 120)):
        volumes.append(observed(runner, regime, priced(i, price)))

    initial, rise, high, low, decline = volumes
    assert initial.direction == TrendDirection.UNKNOWN
    assert initial.direction_evidence.quality == EvidenceQuality.INSUFFICIENT
    assert rise.direction_evidence.value == pytest.approx((110 - 105) / 105)
    assert (rise.direction, rise.strength) == (TrendDirection.BULLISH, TrendStrength.STRONG)
    assert rise.strength_evidence.value == 100
    assert rise.volatility == VolatilityRegime.UNKNOWN
    assert high.volatility_reference_size == 2
    assert high.volatility_low_cutoff == pytest.approx((10 / 110) * 0.25)
    assert high.volatility_high_cutoff == pytest.approx((10 / 110) * 0.75)
    assert high.volatility_evidence.value == pytest.approx(22 / 132)
    assert (high.direction, high.volatility) == (TrendDirection.BULLISH, VolatilityRegime.HIGH)
    assert low.volatility == VolatilityRegime.LOW
    assert (decline.direction, decline.strength) == (TrendDirection.BEARISH, TrendStrength.STRONG)

    flat = engine(config=config, cal=calendar())
    for i in range(3):
        side = observed(flat, regime, priced(i, 100))
    assert (side.direction, side.strength, side.volatility) == (
        TrendDirection.NEUTRAL,
        TrendStrength.WEAK,
        VolatilityRegime.NORMAL,
    )
    assert side.volatility_low_cutoff == side.volatility_high_cutoff == 0


def test_hysteresis_confirmation_and_threshold_behavior():
    # For EMA(1) and EMA(2), then-current closes 110 and SMA seed 100 give 10%.
    config, regime = setup(trend_threshold=0.10, trend_hysteresis=0.025, confirmation=2)
    runner = engine(config=config, cal=calendar())
    rows = [
        observed(runner, regime, priced(i, price))
        for i, price in enumerate((90, 110, 100, 160, 230, 240, 230))
    ]
    assert rows[1].direction_evidence.value == 0.10
    assert rows[1].direction == TrendDirection.UNKNOWN
    assert rows[2].direction == TrendDirection.NEUTRAL
    assert rows[3].direction == TrendDirection.NEUTRAL
    assert rows[4].direction == TrendDirection.BULLISH
    assert rows[5].direction == TrendDirection.BULLISH
    assert rows[6].direction == TrendDirection.NEUTRAL

    sticky = engine(config=config, cal=calendar())
    for i, price in enumerate((90, 110, 100, 160, 230, 260, 310)):
        kept = observed(sticky, regime, priced(i, price))
    assert 0.075 < kept.direction_evidence.value < 0.1
    assert kept.direction == TrendDirection.BULLISH


def test_missing_stale_invalid_and_confirmation_reset():
    config, regime = setup(confirmation=2, max_age_seconds=10)
    runner = engine(config=config, cal=calendar())
    observed(runner, regime, priced(0, 100))
    pending = observed(runner, regime, priced(1, 120))
    assert pending.direction == TrendDirection.UNKNOWN
    assert pending.direction_evidence.quality == EvidenceQuality.SUFFICIENT
    stale_view = observed(runner, regime, decision=OPEN + timedelta(minutes=2, seconds=11))
    assert stale_view.direction_evidence.quality == EvidenceQuality.STALE
    stale_candle = observed(runner, regime, priced(2, 144, delay=11))
    assert stale_candle.direction == TrendDirection.UNKNOWN
    assert stale_candle.direction_evidence.quality == EvidenceQuality.STALE
    assert observed(runner, regime, priced(3, 168)).direction == TrendDirection.UNKNOWN
    assert observed(runner, regime, priced(4, 194)).direction == TrendDirection.BULLISH
    broken = replace(priced(5, 220), high_scaled=1)
    invalid = observed(runner, regime, broken)
    assert invalid.direction == TrendDirection.BULLISH
    assert invalid.strength_evidence.quality == EvidenceQuality.INVALID
    assert invalid.volatility_evidence.quality == EvidenceQuality.INVALID
    missing = observed(runner, regime, replace(priced(6, 240), close_scaled=None))
    assert missing.direction_evidence.quality == EvidenceQuality.INSUFFICIENT
    assert missing.direction == TrendDirection.UNKNOWN
    next_row = observed(runner, regime, priced(8, 300))
    assert next_row.direction == TrendDirection.UNKNOWN
    assert next_row.volatility_reference_size == 0


def test_benchmark_scope_and_strategy_context_immutability():
    config, regime = setup(instrument_id="A")
    benchmark = regime.model_copy(update={"scope": RegimeScope.BENCHMARK, "instrument_id": "B"})
    config = FeatureConfig(specs=config.specs, regimes=(regime, benchmark))
    runner = engine(config=config, cal=calendar())
    context = TimeBoundedStrategyContext(
        strategy_id="fixture",
        tracked_instruments=("A", "B"),
        max_history_window=4,
    )
    for i, (a, b) in enumerate(((100, 100), (120, 80), (144, 64))):
        batch = tick(priced(i, a), priced(i, b, instrument="B"))
        context.begin_tick(
            decision_time_utc=batch.decision_time_utc,
            earliest_executable_time_utc=batch.decision_time_utc,
            is_warmup=False,
            observations=batch.observations,
            feature_view=runner.advance_view(batch),
        )
    assert isinstance(context, FeatureStrategyContext)
    view = context.feature_view
    assert view is not None
    market = view.get_regime("B", Timeframe.M1, regime_id(benchmark), scope=RegimeScope.BENCHMARK)
    asset = view.get_regime("A", Timeframe.M1, regime_id(regime))
    assert asset.direction == TrendDirection.BULLISH
    assert market.direction == TrendDirection.BEARISH
    assert view.get_regime("B", Timeframe.M1, regime_id(benchmark)) is None
    with pytest.raises(FrozenInstanceError):
        market.direction = TrendDirection.BULLISH
    next_view = runner.advance_view(tick(priced(3, 170)))
    missing = next_view.get_regime(
        "B", Timeframe.M1, regime_id(benchmark), scope=RegimeScope.BENCHMARK
    )
    assert missing.direction_evidence.quality == EvidenceQuality.INSUFFICIENT
    assert missing.direction == TrendDirection.UNKNOWN
    assert market.direction == TrendDirection.BEARISH


def test_reference_return_volatility_parity_and_future_invariance():
    config, regime = setup(FeatureKind.RETURN_VOLATILITY)
    cal = calendar()
    bars = [tick(priced(i, price)) for i, price in enumerate((100, 100, 100, 100, 120, 90))]
    runner = engine(config=config, cal=cal)
    incremental = [runner.advance_view(batch) for batch in bars]
    assert incremental == list(compute_views(bars, config=config, source=source(), calendar=cal))
    changed = [*bars[:-1], tick(priced(5, 300))]
    changed_views = list(compute_views(changed, config=config, source=source(), calendar=cal))
    assert changed_views[:-1] == incremental[:-1]
    vol = incremental[4].get_regime("A", Timeframe.M1, regime_id(regime))
    assert vol.volatility_evidence.value == pytest.approx(0.2 / (2**0.5))
    assert vol.volatility == VolatilityRegime.HIGH
    assert vol.volatility_reference_size == 2
    assert runner.regime_reference_size <= runner.regime_reference_capacity == 4


def test_regime_manifest_binding_and_adjustment_isolation():
    config, regime = setup(instrument_id="A")
    assert config == FeatureConfig.model_validate_json(config.model_dump_json())
    legacy = FeatureConfig(specs=config.specs)
    assert "regimes" not in legacy.model_dump()
    runner = engine(config=config, cal=calendar())
    assert runner.manifest.manifest_id != engine(config=legacy, cal=calendar()).manifest.manifest_id
    assert regime_id(regime) != regime_id(regime.model_copy(update={"confirmation": 2}))
    assert observed(runner, regime, priced(0, 100)).manifest_id == runner.manifest.manifest_id
    wrong = replace(priced(1, 120), adjustment_status=AdjustmentStatus.PROVIDER_ADJUSTED)
    assert observed(runner, regime, wrong).direction_evidence.quality == EvidenceQuality.INVALID
    estimated = replace(priced(2, 100), availability_source=AvailabilitySource.ESTIMATED_RULE)
    observed(runner, regime, estimated)
    assert observed(runner, regime, priced(3, 120)).direction_evidence.includes_estimated_inputs

    with pytest.raises(ValueError, match="registered native"):
        FeatureConfig(specs=config.specs, regimes=(regime.model_copy(update={"adx_id": "c" * 64}),))
    with pytest.raises(ValueError, match="outside the feature universe"):
        engine(config=config, src=source(instrument_ids=("B",)))


@pytest.mark.parametrize("carry", [False, True])
def test_volatility_reference_follows_verified_session_continuity(carry):
    config, regime = setup()
    config = FeatureConfig(
        specs=config.specs,
        regimes=config.regimes,
        session_policy="carry_adjacent_sessions" if carry else "reset",
    )
    cal = calendar()
    friday = OPEN.date() + timedelta(days=1)
    monday = friday + timedelta(days=3)
    old_open, old_close = cal.session_bounds_utc(friday)
    new_open = cal.session_bounds_utc(monday)[0]
    final = int((old_close - old_open).total_seconds() // 60) - 1
    runner = engine(config=config, cal=cal)
    observed(runner, regime, priced(final - 1, 100, opening=old_open))
    observed(runner, regime, priced(final, 110, opening=old_open))
    row = observed(runner, regime, priced(0, 121, opening=new_open))
    assert row.volatility_reference_size == (2 if carry else 0)
    if carry:
        assert row.volatility_evidence.value == pytest.approx(11 / 121)
        assert row.volatility == VolatilityRegime.HIGH
    else:
        assert row.volatility == VolatilityRegime.UNKNOWN


def test_adx_transitional_band_against_wilder_reference():
    config, regime = setup(adx_weak=50, adx_strong=70)
    adx = spec(FeatureKind.ADX, 2)
    configured = FeatureConfig(
        specs=(*config.specs, adx),
        regimes=(regime.model_copy(update={"adx_id": adx.feature_id}),),
    )
    regime = configured.regimes[0]
    runner = engine(config=configured, cal=calendar())
    for i, close in enumerate((10, 11, 13, 11)):
        bar = replace(
            priced(i, close),
            high_scaled=(close + 1) * 10_000,
            low_scaled=(close - 1) * 10_000,
        )
        row = observed(runner, regime, bar)
    assert row.strength_evidence.value == pytest.approx((100 + 100 * 0.5 / 3.5) / 2)
    assert row.strength == TrendStrength.TRANSITIONAL
