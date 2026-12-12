"""Synthetic warehouse replay, lifecycle and ledger regressions for baseline strategies."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.analytics import AnalyticsConfig, evaluate
from quantedge.backtesting import run_backtest_replay
from quantedge.backtesting.exceptions import BacktestConfigError
from quantedge.backtesting.fingerprints import verify_run_fingerprints
from quantedge.backtesting.orders import OrderStatus
from quantedge.features import FeatureConfig, FeatureKind, FeatureSpec, RegimeSpec, regime_id
from quantedge.market_data import Timeframe
from quantedge.portfolio import OrderSide, OrderType, PortfolioReconciliationError
from quantedge.strategies import OpeningRangeBreakout, OpeningRangeConfig, StatisticalMeanReversion

from .phase3d_fixture import bar, fixture, scenarios


def run_case(root, strategy, bars, *, configure=None, persist=False, **fixture_options):
    warehouse, registry, calendar, config = fixture(root, strategy, bars, **fixture_options)
    if configure is not None:
        config = configure(config)

    def play():
        return run_backtest_replay(
            warehouse=warehouse,
            registry=registry,
            calendar=calendar,
            config=config,
            strategy=strategy,
            persist_run=persist,
        )

    return play


@pytest.mark.parametrize("index,prices", [(0, (103, 97)), (1, (105, 102)), (2, (92, 94))])
def test_integrated_trade_analytics_and_repeatability(tmp_path, index, prices):
    strategy, bars = scenarios()[index]
    play = run_case(tmp_path, strategy, bars, persist=True)
    one, two = play(), play()
    assert one.identity.result_fingerprint_sha256 == two.identity.result_fingerprint_sha256
    assert one.execution_fingerprint_sha256 == two.execution_fingerprint_sha256
    assert one.accounting_fingerprint_sha256 == two.accounting_fingerprint_sha256
    fills = one.execution_report.fills
    assert [fill.execution_price for fill in fills] == list(map(Decimal, prices))
    assert fills[0].side == OrderSide.BUY and fills[1].side == OrderSide.SELL
    assert fills[0].quantity == fills[1].quantity
    assert fills[0].bar_open_time_utc > one.signals[0].decision_time_utc
    assert fills[1].bar_open_time_utc > fills[0].recognized_at_utc
    report = evaluate(tmp_path, one.identity.run_id, AnalyticsConfig())
    repeat = evaluate(tmp_path, two.identity.run_id, AnalyticsConfig())
    assert verify_run_fingerprints(one)
    assert report.identity.logical_sha256 == repeat.identity.logical_sha256
    assert report.trades.completed.value == 1
    assert report.trades.open_episodes.value == 0
    assert report.returns.gross_trading_pnl.value == (prices[1] - prices[0]) * fills[0].quantity
    assert report.returns.net_pnl.value == (
        report.returns.gross_trading_pnl.value - report.costs.transaction_costs.value
    )


@pytest.mark.parametrize(
    "index,prices",
    [
        (0, (100, 100, 100, 101, 99, 100)),
        (1, (100, 106, 98, "100.5", 103, 96, 96)),
        (2, (100, 100, 90, 85, 80, 70)),
    ],
)
def test_false_breakout_failed_recovery_and_persistent_selloff(tmp_path, index, prices):
    strategy, _ = scenarios()[index]
    run = run_case(tmp_path, strategy, [bar(px) for px in prices])()
    assert not run.signals
    assert not run.execution_report.fills


def test_partial_entry_and_partial_target_resize_to_actual_holdings(tmp_path):
    strategy, bars = scenarios()[2]
    bars[5] = replace(bars[5], volume=100)
    bars[7] = replace(bars[7], volume=40)
    run = run_case(tmp_path, strategy, [*bars, bar(94), bar(94), bar(94)])()
    buys = [f for f in run.execution_report.fills if f.side == OrderSide.BUY]
    sells = [f for f in run.execution_report.fills if f.side == OrderSide.SELL]
    orders = run.execution_report.final_orders
    assert len(buys) == 1 and buys[0].is_partial
    assert buys[0].quantity == sum(f.quantity for f in sells)
    assert len(sells) >= 2 and sells[0].is_partial
    assert len(run.signals) == 1
    assert orders[0].status == OrderStatus.CANCELLED
    stop_quantities = [
        o.requested_quantity for o in orders if o.order_type == OrderType.STOP_MARKET
    ]
    assert stop_quantities[:2] == [buys[0].quantity, buys[0].quantity - sells[0].quantity]


def test_ambiguous_stop_target_uses_adverse_stop_first(tmp_path):
    strategy, bars = scenarios()[2]
    bars[7] = bar(92, high=95, low=88)
    run = run_case(tmp_path, strategy, bars)()
    buy, sell = run.execution_report.fills
    assert sell.execution_price == Decimal("89.70")
    assert sell.quantity == buy.quantity
    assert [
        o.status for o in run.execution_report.final_orders if o.order_type == OrderType.LIMIT
    ] == [OrderStatus.CANCELLED]
    assert run.execution_report.diagnostics.ambiguous_stop_vs_target_events == 1


def test_gap_stop_prices_and_replaces_only_recognized_inventory(tmp_path):
    strategy, bars = scenarios()[0]
    run = run_case(tmp_path, strategy, bars)()
    buy, sell = run.execution_report.fills
    stop = run.execution_report.final_orders[1]
    assert sell.execution_price < stop.stop_price
    assert sell.is_opening_gap_fill
    assert buy.quantity == stop.requested_quantity
    assert len(run.signals) == 1


def test_square_off_or_error_when_liquidity_is_missing(tmp_path):
    strategy, bars = scenarios()[0]
    stable = [*bars[:7], bar(104)]
    run = run_case(tmp_path / "liquid", strategy, stable)()
    stop = run.execution_report.final_orders[1]
    exit_order = run.execution_report.final_orders[-1]
    assert stop.order_type == OrderType.STOP_MARKET and stop.status == OrderStatus.CANCELLED
    assert exit_order.strategy_id == "__system_intraday_square_off__"
    assert len(run.execution_report.fills) == 2
    illiquid = [*stable, *([bar(104, volume=0)] * (35 - len(stable)))]
    with pytest.raises(PortfolioReconciliationError, match="no eligible causal square-off"):
        run_case(tmp_path / "illiquid", strategy, illiquid)()


def test_atr_budget_tick_rounding_and_insufficient_cash(tmp_path):
    _, bars = scenarios()[0]
    strategy = OpeningRangeBreakout(
        OpeningRangeConfig(range_minutes=3, atr_period=1, atr_multiplier=2)
    )
    run = run_case(tmp_path / "sized", strategy, bars)()
    assert Decimal(run.signals[0].metadata["stop_distance"]) == Decimal("2.4")
    assert run.execution_report.fills[0].quantity == 41
    run = run_case(
        tmp_path / "cash",
        strategy,
        bars,
        configure=lambda config: config.model_copy(
            update={
                "accounting_policy": config.accounting_policy.model_copy(
                    update={"initial_capital": Decimal("10")}
                )
            }
        ),
    )()
    assert len(run.signals) == 1 and not run.execution_report.final_orders
    flat_breakout = [*bars[:4], bar(101, high=101, low=101)]
    assert not run_case(tmp_path / "atr_zero", strategy, flat_breakout)().signals


def test_regime_filter_optional_and_requires_sufficient_matching_evidence(tmp_path):
    _, bars = scenarios()[0]
    fast, slow, adx, vol = (
        FeatureSpec(kind=kind, timeframe=Timeframe.M1, periods=n)
        for kind, n in (
            (FeatureKind.EMA, 1),
            (FeatureKind.EMA, 2),
            (FeatureKind.ADX, 1),
            (FeatureKind.NORMALIZED_ATR, 1),
        )
    )
    for name, threshold in [("enabled", 0.001), ("neutral", 0.5)]:
        regime = RegimeSpec(
            timeframe=Timeframe.M1,
            fast_ema_id=fast.feature_id,
            slow_ema_id=slow.feature_id,
            adx_id=adx.feature_id,
            volatility_id=vol.feature_id,
            max_age_seconds=60,
            trend_threshold=threshold,
        )
        strategy = OpeningRangeBreakout(
            OpeningRangeConfig(range_minutes=3, regime_id=regime_id(regime))
        )
        run = run_case(
            tmp_path / name,
            strategy,
            bars,
            configure=lambda config, chosen=regime: config.model_copy(
                update={"features": FeatureConfig(specs=(fast, slow, adx, vol), regimes=(chosen,))}
            ),
        )()
        assert len(run.signals) == (1 if name == "enabled" else 0)


def test_delayed_feature_signal_does_not_revise_prior_decisions_or_fill_early(tmp_path):
    strategy, bars = scenarios()[1]
    bars[5] = replace(bars[5], delay=30)
    run = run_case(tmp_path / "delay", strategy, bars)()
    changed = [*bars[:9], bar(98), bar(98)]
    other = run_case(tmp_path / "changed", strategy, changed)()
    first = run.signals[0]
    assert first == other.signals[0]
    assert first.decision_time_utc - first.event_time_utc == timedelta(seconds=30)
    assert run.execution_report.fills[0].bar_open_time_utc >= first.earliest_executable_time_utc
    missing = [*bars[:3], None, *bars[4:]]
    assert not run_case(tmp_path / "missing", strategy, missing)().signals


def test_pending_entry_cancelled_before_recognition_after_cutoff(tmp_path):
    _, bars = scenarios()[0]
    strategy = OpeningRangeBreakout(OpeningRangeConfig(range_minutes=3, entry_minutes_from_open=7))
    run = run_case(tmp_path, strategy, bars)()
    assert len(run.signals) == 1
    assert not run.execution_report.fills
    assert run.execution_report.final_orders[0].status == OrderStatus.CANCELLED


def test_managed_capabilities_are_required(tmp_path):
    strategy, bars = scenarios()[0]
    with pytest.raises(BacktestConfigError, match="STOP_DISTANCE_RISK"):
        run_case(
            tmp_path,
            strategy,
            bars,
            configure=lambda cfg: cfg.model_copy(update={"sizing_policy": None}),
        )()


def test_maximum_hold_liquidates_on_replay_clock(tmp_path):
    strategy, bars = scenarios()[2]
    timed = StatisticalMeanReversion(strategy.config.model_copy(update={"maximum_hold_minutes": 1}))
    run = run_case(tmp_path, timed, [*bars[:6], bar(92)])()
    buy, sell = run.execution_report.fills
    assert buy.execution_price == sell.execution_price == Decimal("92")
    assert sell.bar_open_time_utc < buy.visible_to_strategy_at_utc + timedelta(minutes=5)
    assert [o.order_type for o in run.execution_report.final_orders][-1] == OrderType.MARKET


def test_unaffordable_gapped_entry_has_no_position_or_protective_order(tmp_path):
    strategy, bars = scenarios()[0]
    bars[6] = bar(50_000)
    run = run_case(
        tmp_path,
        strategy,
        bars,
        configure=lambda cfg: cfg.model_copy(
            update={
                "accounting_policy": cfg.accounting_policy.model_copy(
                    update={"initial_capital": Decimal("9000")}
                ),
            }
        ),
    )()
    assert len(run.signals) == 1
    assert not run.execution_report.fills
    assert len(run.execution_report.final_orders) == 1
    assert run.execution_report.final_orders[0].status == OrderStatus.CANCELLED


def test_impossible_protection_after_gap_fails_closed(tmp_path):
    strategy, bars = scenarios()[0]
    bars[6] = bar(1)
    with pytest.raises(BacktestConfigError, match="tick-aligned protective stop"):
        run_case(tmp_path, strategy, bars)()


def test_lot_rounding_and_gross_cap_includes_working_entries(tmp_path):
    strategy, bars = scenarios()[0]
    run = run_case(tmp_path / "lot", strategy, bars, lot_size=7)()
    assert run.execution_report.fills[0].quantity == 42
    run = run_case(
        tmp_path / "gross",
        strategy,
        bars,
        instruments=2,
        configure=lambda cfg: cfg.model_copy(
            update={
                "accounting_policy": cfg.accounting_policy.model_copy(
                    update={"initial_capital": Decimal("100000")},
                ),
                "sizing_policy": cfg.sizing_policy.model_copy(
                    update={"max_gross_exposure_pct": Decimal(".065")},
                ),
            }
        ),
    )()
    buys = [f for f in run.execution_report.fills if f.side == OrderSide.BUY]
    assert [f.quantity for f in buys] == [48, 15]


def test_optional_rvol_requires_fresh_threshold_evidence(tmp_path):
    _, bars = scenarios()[0]
    strategy = OpeningRangeBreakout(
        OpeningRangeConfig(
            range_minutes=3,
            rvol_minimum=Decimal("1.5"),
            rvol_period=2,
        )
    )
    assert not run_case(tmp_path / "quiet", strategy, bars)().signals
    increased = [*bars]
    increased[3] = replace(bars[3], volume=200_000)
    increased[4] = replace(bars[4], volume=300_000)
    assert len(run_case(tmp_path / "active", strategy, increased)().signals) == 1
