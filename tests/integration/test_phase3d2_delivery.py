"""Synthetic causal entry, settlement and delivery-order lifecycle regressions."""

from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.analytics import AnalyticsConfig, evaluate
from quantedge.backtesting.exceptions import BacktestConfigError
from quantedge.backtesting.fingerprints import verify_run_fingerprints
from quantedge.backtesting.orders import OrderStatus
from quantedge.market_data import AdjustmentStatus
from quantedge.portfolio import OrderSide, OrderType, TimeInForce, UnsupportedCorporateActionError
from quantedge.reference_data import (
    CorporateActionLedger,
    CorporateActionRecord,
    CorporateActionType,
)
from quantedge.strategies import (
    BuyAndHoldBaseline,
    EmaSwingTrendFollowing,
    RelativeStrengthMomentum,
    SignalDirection,
)

from .phase3d2_fixture import BENCHMARK, KNOWN, market, paths, strategies


def longs(run):
    return [item for item in run.signals if item.legs[0].direction == SignalDirection.LONG]


def buys(run):
    return [fill for fill in run.execution_report.fills if fill.side == OrderSide.BUY]


def sells(run):
    return [fill for fill in run.execution_report.fills if fill.side == OrderSide.SELL]


@pytest.mark.parametrize("index", range(4))
def test_persisted_replay_analytics_and_repeatability(tmp_path, index):
    fixture = market(tmp_path, paths())
    st = strategies(("EQ00", "EQ01"))[index]
    a, b = fixture.run(st, persist=True), fixture.run(st, persist=True)
    assert verify_run_fingerprints(a)
    assert a.identity.result_fingerprint_sha256 == b.identity.result_fingerprint_sha256
    assert a.execution_fingerprint_sha256 == b.execution_fingerprint_sha256
    assert a.accounting_fingerprint_sha256 == b.accounting_fingerprint_sha256
    ra = evaluate(tmp_path, a.identity.run_id, AnalyticsConfig())
    rb = evaluate(tmp_path, b.identity.run_id, AnalyticsConfig())
    assert ra.identity.logical_sha256 == rb.identity.logical_sha256
    assert (
        ra.returns.net_pnl.value
        == ra.returns.gross_trading_pnl.value - ra.costs.transaction_costs.value
    )
    assert a.accounting_report.final_reserved_cash == 0
    assert all(f.instrument_id != BENCHMARK for f in a.execution_report.fills)
    if index == 0:
        entry = next(f for f in buys(a) if f.instrument_id == "EQ00")
        exit_fill = sells(a)[0]
        assert entry.fill_time_utc.date() < exit_fill.fill_time_utc.date()
        assert (entry.execution_price, exit_fill.execution_price) == (
            Decimal("105"),
            Decimal("112"),
        )
        assert any(s.metadata["reason"] == "bearish_crossover" for s in a.signals)
    elif index == 1:
        assert buys(a) and a.accounting_report.final_equity_snapshot.gross_exposure > 0
    elif index == 2:
        assert len(buys(a)) == 2 and not sells(a)
        assert a.accounting_report.final_equity_snapshot.gross_exposure == sum(
            (
                p.quantity * prices
                for p, prices in zip(
                    a.accounting_report.final_positions,
                    (Decimal("107"), Decimal("127")),
                    strict=True,
                )
            ),
            Decimal("0"),
        )
        assert ra.trades.open_episodes.value == 2
    else:
        assert not a.execution_report.fills and not a.signals
        assert a.accounting_report.final_cash_balance == a.accounting_report.initial_capital
        assert ra.returns.net_pnl.value == 0 and ra.costs.transaction_costs.value == 0


def test_trailing_is_monotonic_and_does_not_reach_back_into_supporting_bar(tmp_path):
    p = {"EQ00": [100, 99, 98, 105, 112, 116, 117, 118, 119]}
    fixture = market(tmp_path, p, opening_prices={("EQ00", 6): 126})
    st = strategies(("EQ00",))[0]
    st = EmaSwingTrendFollowing(
        st.config.model_copy(update={"trail_atr_multiplier": Decimal(".5")})
    )
    run = fixture.run(st)
    stops = [
        order
        for order in run.execution_report.final_orders
        if order.order_type == OrderType.STOP_MARKET
    ]
    assert len(stops) >= 3
    assert [o.stop_price for o in stops] == sorted({o.stop_price for o in stops})
    assert all(stop.time_in_force == TimeInForce.GTC for stop in stops)
    assert stops[1].stop_price > buys(run)[0].execution_price
    assert stops[1].created_at_utc.date() == buys(run)[0].fill_time_utc.date()
    assert stops[1].earliest_executable_time_utc > stops[1].created_at_utc
    assert not sells(run)
    # The open jump widens ATR on this session. Its lower proposed stop never worked.
    day = fixture.dates[6]
    assert any(s.event_time_utc.date() == day for s in run.signals if "trailing_stop" in s.metadata)
    assert not any(o.created_at_utc.date() == day for o in stops)


def test_partial_entry_overnight_gap_and_partially_triggered_stop_survive_rollover(tmp_path):
    fixture = market(
        tmp_path,
        {"EQ00": [100, 99, 98, 105, 112, 108, 107, 106]},
        opening_prices={("EQ00", 5): 87},
        volumes={
            ("EQ00", 4, 0): 30,
            ("EQ00", 5, 0): 10,
            **{("EQ00", 5, minute): 0 for minute in range(1, 8)},
        },
    )
    run = fixture.run(strategies(("EQ00",))[0])
    (entry,) = buys(run)
    first, remainder = sells(run)
    assert entry.is_partial and entry.quantity == 3
    assert first.quantity == 1 and first.is_opening_gap_fill and first.execution_price == 87
    assert remainder.quantity == 2 and remainder.execution_price == 108
    assert first.order_id == remainder.order_id
    stop = next(o for o in run.execution_report.final_orders if o.order_id == first.order_id)
    assert stop.requested_quantity == 3 and stop.status == OrderStatus.FILLED
    assert stop.created_at_utc.date() < first.fill_time_utc.date() < remainder.fill_time_utc.date()


def rank_strategy(*, lookback=1, weekdays=(3,), positive=False):
    base = strategies(("EQ00", "EQ01"))[1]
    return RelativeStrengthMomentum(
        base.config.model_copy(
            update={
                "top_k": 1,
                "lookback": lookback,
                "rebalance_weekdays": weekdays,
                "close_max_age_seconds": 300,
                "require_positive_absolute": positive,
            }
        )
    )


@pytest.mark.parametrize(
    "delays,omit,chosen",
    [
        ({}, set(), "EQ00"),
        ({("EQ01", 1): 30}, set(), "EQ00"),
        ({(BENCHMARK, 1): 30}, set(), None),
        ({("EQ01", 1): 301}, set(), None),
        ({}, {("EQ01", 1, "day")}, None),
    ],
)
def test_ranking_uses_full_coverage_common_cutoff_and_tie_break(tmp_path, delays, omit, chosen):
    base = [100, 110, 112, 114]
    fixture = market(
        tmp_path, {"EQ00": base, "EQ01": base, BENCHMARK: [100] * 4}, delays=delays, omit=omit
    )
    run = fixture.run(rank_strategy(positive=True))
    if chosen is None:
        assert not longs(run) and not buys(run)
    else:
        (signal,) = longs(run)
        assert signal.legs[0].instrument_id == chosen
        assert signal.event_time_utc.date() == fixture.dates[1]
        assert signal.decision_time_utc - signal.event_time_utc == timedelta(
            seconds=delays.get(("EQ01", 1), 0)
        )


def test_rank_rebalance_does_not_assume_exit_or_unsettled_proceeds(tmp_path):
    fixture = market(
        tmp_path,
        {
            "EQ00": [100, 110, 120, 119, 118, 117, 116, 115],
            "EQ01": [100, 100, 100, 120, 135, 140, 145, 155],
            BENCHMARK: [100] * 8,
        },
    )
    run = fixture.run(rank_strategy(weekdays=(0, 1, 2, 3, 4)), persist=True)
    entry, replacement = longs(run)
    assert [s.legs[0].instrument_id for s in (entry, replacement)] == ["EQ00", "EQ01"]
    rank_exit = next(s for s in run.signals if s.metadata["reason"] == "rank_deterioration")
    (old_fill,) = [f for f in sells(run) if f.instrument_id == "EQ00"]
    assert (
        rank_exit.decision_time_utc
        < old_fill.visible_to_strategy_at_utc
        <= replacement.decision_time_utc
    )
    from quantedge.backtesting import BacktestRunStore

    snapshots = list(BacktestRunStore(tmp_path).load_equity_history(run.identity.run_id))
    sold = next(s for s in snapshots if s.snapshot_time_utc == old_fill.recognized_at_utc)
    assert sold.unsettled_cash > 0
    assert sold.available_cash == sold.cash_balance - sold.unsettled_cash - sold.reserved_cash
    assert any(
        s.unsettled_cash == 0 for s in snapshots if s.snapshot_time_utc > sold.snapshot_time_utc
    )


def test_waiting_entry_is_cancelled_when_rank_deteriorates(tmp_path):
    fixture = market(
        tmp_path,
        {
            "EQ00": [100, 110, 118, 116, 114, 112],
            "EQ01": [100, 100, 105, 128, 137, 140],
            BENCHMARK: [100] * 6,
        },
        volumes={("EQ00", day, minute): 0 for minute in range(8) for day in (2, 3)},
    )
    run = fixture.run(rank_strategy(weekdays=(0, 1, 2, 3, 4)))
    assert any(s.metadata["reason"] == "rank_cancel_pending_entry" for s in run.signals)
    assert [f.instrument_id for f in buys(run)] == ["EQ01"]
    assert run.execution_report.final_orders[0].status == OrderStatus.CANCELLED


def test_corporate_actions_adjustment_missing_coverage_and_future_universe_are_rejected(tmp_path):
    f = market(tmp_path, paths())
    strategy = strategies(("EQ00", "EQ01"))[2]
    with pytest.raises(BacktestConfigError, match="corporate-action coverage"):
        f.run(strategy, corporate_action_coverage=None)
    with pytest.raises(BacktestConfigError, match="settlement calendar"):
        f.run(strategy, settlement_calendar=None)
    action = CorporateActionRecord(
        action_id="split",
        instrument_id="EQ00",
        action_type=CorporateActionType.SPLIT,
        ex_date=f.dates[3],
        effective_date=f.dates[3],
        ingestion_time_utc=KNOWN,
        source_id="synthetic event",
        ratio_numerator=2,
        ratio_denominator=1,
    )
    with pytest.raises(UnsupportedCorporateActionError, match="SPLIT"):
        f.run(strategy, corporate_action_ledger=CorporateActionLedger([action]))
    cfg = f.config(strategy).model_copy(
        update={"adjustment_status": AdjustmentStatus.PROVIDER_ADJUSTED}
    )
    with pytest.raises(BacktestConfigError, match="exploratory raw replay"):
        f.run(strategy, config=cfg)
    future = BuyAndHoldBaseline(strategy.config.model_copy(update={"universe_known_at_utc": f.end}))
    with pytest.raises(BacktestConfigError, match="universe must be known"):
        f.run(future)


def test_non_tradable_index_and_stale_terminal_mark_are_rejected(tmp_path):
    p = paths()
    f = market(tmp_path, p, omit={("EQ00", len(p["EQ00"]) - 1, 7)})
    valid = strategies(("EQ00", "EQ01"))[2]
    index = BuyAndHoldBaseline(valid.config.model_copy(update={"instruments": (BENCHMARK,)}))
    with pytest.raises(BacktestConfigError, match="must be an equity"):
        f.run(index)
    with pytest.raises(BacktestConfigError, match="Missing observed terminal session close"):
        f.run(valid)


def test_future_price_changes_do_not_rewrite_past_signals_and_fills(tmp_path):
    p = paths()
    a = market(tmp_path / "a", p)
    changed = {k: list(v) for k, v in p.items()}
    changed["EQ00"][-1] = 150
    b = market(tmp_path / "b", changed)
    strategy = strategies(("EQ00", "EQ01"))[0]
    old, new = a.run(strategy), b.run(strategy)
    assert [s for s in old.signals if s.decision_time_utc.date() < a.dates[-1]] == [
        s for s in new.signals if s.decision_time_utc.date() < b.dates[-1]
    ]
    assert [f for f in old.execution_report.fills if f.fill_time_utc.date() < a.dates[-1]] == [
        f for f in new.execution_report.fills if f.fill_time_utc.date() < b.dates[-1]
    ]


def test_holding_limit_replaces_protection_without_duplicate_sells(tmp_path):
    f = market(tmp_path, {"EQ00": [100, 99, 98, 105, 112, 113, 114, 115]})
    st = strategies(("EQ00",))[0]
    st = EmaSwingTrendFollowing(st.config.model_copy(update={"max_holding_days": 1}))
    run = f.run(st)
    (entry,), (exit_fill,) = buys(run), sells(run)
    assert exit_fill.fill_time_utc - entry.fill_time_utc >= timedelta(days=1)
    orders = run.execution_report.final_orders
    assert (
        orders[1].order_type == OrderType.STOP_MARKET and orders[1].status == OrderStatus.CANCELLED
    )
    assert orders[2].order_type == OrderType.MARKET and orders[2].status == OrderStatus.FILLED


def test_benchmark_regime_gate_uses_instrument_separate_scope(tmp_path):
    from quantedge.features import (
        FeatureConfig,
        FeatureKind,
        FeatureSpec,
        RegimeScope,
        RegimeSpec,
        regime_id,
    )
    from quantedge.market_data import Timeframe

    prices = paths()
    prices[BENCHMARK] = [100 + i * 4 for i in range(12)]
    f = market(tmp_path, prices)
    base = strategies(("EQ00", "EQ01"))[0]
    fast, slow, adx, vol = (
        FeatureSpec(timeframe=Timeframe.D1, kind=kind, periods=n)
        for kind, n in (
            (FeatureKind.EMA, 1),
            (FeatureKind.EMA, 2),
            (FeatureKind.ADX, 1),
            (FeatureKind.NORMALIZED_ATR, 1),
        )
    )
    for threshold, expect_entry in [(0.001, True), (0.9, False)]:
        regime = RegimeSpec(
            scope=RegimeScope.BENCHMARK,
            instrument_id=BENCHMARK,
            timeframe=Timeframe.D1,
            fast_ema_id=fast.feature_id,
            slow_ema_id=slow.feature_id,
            adx_id=adx.feature_id,
            volatility_id=vol.feature_id,
            max_age_seconds=60,
            trend_threshold=threshold,
        )
        st = EmaSwingTrendFollowing(
            base.config.model_copy(
                update={
                    "benchmark_id": BENCHMARK,
                    "benchmark_regime_id": regime_id(regime),
                }
            )
        )
        cfg = f.config(st)
        feature_config = FeatureConfig(
            specs=tuple(set((*st.required_features, fast, slow, adx, vol))),
            regimes=(regime,),
            session_policy="carry_adjacent_sessions",
        )
        result = f.run(st, config=cfg.model_copy(update={"features": feature_config}))
        assert bool(buys(result)) is expect_entry
        assert all(fill.instrument_id != BENCHMARK for fill in result.execution_report.fills)
