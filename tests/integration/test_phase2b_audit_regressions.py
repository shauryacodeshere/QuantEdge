"""Adversarial Phase 2B audit regression tests (inventory, OCO limits, timing, replay)."""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from quantedge.backtesting import (
    AmbiguousIntrabarPolicy,
    BacktestConfig,
    BacktestGovernanceError,
    BacktestSimulationPolicy,
    ExecutionTimingPolicy,
    FixedBpsSlippageModel,
    FixedLotSyntheticIntentProposer,
    LiquidityPolicy,
    OhlcExecutionSimulator,
    OrderExecutionError,
    OrderStatus,
    OutOfRangeFillPricePolicy,
    ResearchRunMode,
    SessionFilterPolicy,
    SimulationExecutionPolicy,
    TickBasedSlippageModel,
    run_backtest_replay,
)
from quantedge.core import ExecutionMode
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    CalendarDayStatus,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SessionType,
    Timeframe,
    TradingDayEntry,
    decimal_to_scaled_int64,
)
from quantedge.portfolio import OrderIntent, OrderIntentLeg, OrderSide, OrderType, TimeInForce
from quantedge.storage import (
    DatasetIdentity,
    HistoricalWarehouse,
    IntegrityCheckMode,
    WarehouseConfig,
    WarehouseLayer,
)
from quantedge.strategies import (
    BarCountProbeStrategy,
    CandleObservation,
    ObservationBatch,
)


def _ist_utc(hour: int, minute: int, sec: int = 0, micro: int = 0, day: int = 2) -> datetime:
    base = datetime(2025, 1, day, hour, minute, sec, micro, tzinfo=UTC)
    return base - timedelta(hours=5, minutes=30)


def _bar(
    *,
    inst: str = "NSE_EQ_TCS",
    tf: Timeframe = Timeframe.M1,
    day: int = 2,
    hour_ist: int,
    min_ist: int,
    dur_mins: int = 1,
    o: str,
    h: str,
    l: str,  # noqa: E741
    c: str,
    volume: int | None = 10_000,
    avail_delay_sec: int = 0,
    seq: int = 1,
) -> CandleObservation:
    open_utc = _ist_utc(hour_ist, min_ist, day=day)
    close_utc = open_utc + timedelta(minutes=dur_mins)
    avail_utc = close_utc + timedelta(seconds=avail_delay_sec)
    return CandleObservation(
        instrument_id=inst,
        timeframe=tf,
        bar_open_time_utc=open_utc,
        bar_close_time_utc=close_utc,
        event_time_utc=close_utc,
        availability_time_utc=avail_utc,
        availability_source=AvailabilitySource.OBSERVED,
        effective_availability_time_utc=avail_utc,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
        open_scaled=decimal_to_scaled_int64(Decimal(o)),
        high_scaled=decimal_to_scaled_int64(Decimal(h)),
        low_scaled=decimal_to_scaled_int64(Decimal(l)),
        close_scaled=decimal_to_scaled_int64(Decimal(c)),
        volume=volume,
        is_complete=True,
        quality_flags=(),
        sequence_number=seq,
    )


def _registry() -> InstrumentRegistry:
    tcs = Instrument(
        instrument_id="NSE_EQ_TCS",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="TCS",
        listing_date=date(2004, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2004, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"synthetic": "NSE_EQ_TCS"},
            ),
        ),
    )
    return InstrumentRegistry.from_instruments([tcs])


def _calendar() -> ExchangeCalendar:
    return ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2025, 1, 2),
                is_trading_day=True,
                day_status=CalendarDayStatus.VERIFIED_TRADING,
                session=SessionSchedule(session_type=SessionType.REGULAR),
                availability_source="OBSERVED",
                availability_time_utc=_ist_utc(9, 15, day=2),
            ),
            TradingDayEntry(
                trading_date=date(2025, 1, 3),
                is_trading_day=True,
                day_status=CalendarDayStatus.VERIFIED_TRADING,
                session=SessionSchedule(session_type=SessionType.REGULAR),
                availability_source="OBSERVED",
                availability_time_utc=_ist_utc(9, 15, day=3),
            ),
        ]
    )


def _sell_intent(
    *,
    intent_id: str,
    qty: int,
    order_type: OrderType = OrderType.MARKET,
    limit_price: str | None = None,
    stop_price: str | None = None,
    tif: TimeInForce = TimeInForce.DAY,
    t_utc: datetime,
    inst: str = "NSE_EQ_TCS",
    side: OrderSide = OrderSide.SELL,
) -> OrderIntent:
    return OrderIntent(
        intent_id=intent_id,
        idempotency_key=f"idem_{intent_id}",
        signal_id=f"sig_{intent_id}",
        strategy_id="audit_strat",
        execution_mode=ExecutionMode.BACKTEST,
        event_time_utc=t_utc,
        processing_time_utc=t_utc,
        earliest_executable_time_utc=t_utc,
        legs=(
            OrderIntentLeg(
                instrument_id=inst,
                side=side,
                quantity=qty,
                order_type=order_type,
                limit_price=Decimal(limit_price) if limit_price else None,
                stop_price=Decimal(stop_price) if stop_price else None,
                time_in_force=tif,
            ),
        ),
        estimated_notional=Decimal("100000"),
        estimated_margin_required=Decimal("0"),
    )


def test_inventory_safeguards_reservations_and_competing_sell_cap() -> None:
    """Initial 100, pending sells A(80) & B(80): reservations & fill-time cap prevent oversell."""
    reg = _registry()
    cal = _calendar()
    t0 = _ist_utc(9, 16)

    # 1. Default strict admission reservation blocks excess unreserved sell, releases on cancel/exp.
    sim_res = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.10"))
        )
    )
    sim_res.seed_position("NSE_EQ_TCS", 100)
    ord_a = sim_res.submit_intent(
        _sell_intent(intent_id="sell_res_a", qty=80, t_utc=t0), registry=reg
    )[0]
    assert ord_a.status == OrderStatus.OPEN
    assert sim_res.reserved_sell_for("NSE_EQ_TCS") == 80
    assert sim_res.available_to_sell_for("NSE_EQ_TCS") == 20

    # Second independent 80-share sell rejected at admission due to active 80-share reservation.
    ord_b_rej = sim_res.submit_intent(
        _sell_intent(intent_id="sell_res_b_rej", qty=80, t_utc=t0), registry=reg
    )[0]
    assert ord_b_rej.status == OrderStatus.REJECTED
    assert "available_unreserved=20" in (ord_b_rej.rejection_reason or "")

    # Partial fill of 30 shares consumes 30 holdings and 30 reservation (remaining reserved=50).
    bar1 = _bar(
        hour_ist=9, min_ist=17, o="3000.00", h="3010.00", l="2990.00", c="3005.00", volume=300
    )
    fills1 = sim_res.process_observation_batch(
        ObservationBatch(t0, t0, False, (bar1,)), calendar=cal, registry=reg
    )
    assert len(fills1) == 1
    assert fills1[0].quantity == 30
    assert sim_res.position_for("NSE_EQ_TCS") == 70
    assert sim_res.reserved_sell_for("NSE_EQ_TCS") == 50
    assert sim_res.available_to_sell_for("NSE_EQ_TCS") == 20

    # Expiration releases unused 50-share reservation cleanly while preserving the 30 filled shares.
    sim_res.expire_day_orders(session_close_utc=_ist_utc(15, 30), visible_at_utc=_ist_utc(15, 30))
    assert sim_res.position_for("NSE_EQ_TCS") == 70
    assert sim_res.reserved_sell_for("NSE_EQ_TCS") == 0
    assert sim_res.available_to_sell_for("NSE_EQ_TCS") == 70

    # Released inventory now permits submitting up to 70 shares cleanly (day 2).
    t_d2 = _ist_utc(9, 16, day=3)
    ord_c = sim_res.submit_intent(
        _sell_intent(intent_id="sell_res_c", qty=70, t_utc=t_d2), registry=reg
    )[0]
    assert ord_c.status == OrderStatus.OPEN
    sim_res.cancel_order(ord_c.order_id, at_utc=t_d2)
    assert sim_res.reserved_sell_for("NSE_EQ_TCS") == 0

    # 2. Adversarial unreserved mode: BOTH pending Sell A(80) & Sell B(80) coexist on 100 holdings;
    # fill-time inventory safeguard strictly caps combined execution at 100 shares.
    sim_adv = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            enforce_sell_inventory_reservation=False,
            liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("1.00")),
        )
    )
    sim_adv.seed_position("NSE_EQ_TCS", 100)
    pa = sim_adv.submit_intent(
        _sell_intent(intent_id="sell_adv_a", qty=80, t_utc=t0), registry=reg
    )[0]
    pb = sim_adv.submit_intent(
        _sell_intent(intent_id="sell_adv_b", qty=80, t_utc=t0), registry=reg
    )[0]
    assert pa.status == OrderStatus.OPEN
    assert pb.status == OrderStatus.OPEN

    bar_big = _bar(
        hour_ist=9, min_ist=18, o="3000.00", h="3010.00", l="2990.00", c="3000.00", volume=1000
    )
    fills_adv = sim_adv.process_observation_batch(
        ObservationBatch(t0, t0, False, (bar_big,)), calendar=cal, registry=reg
    )
    assert sum(f.quantity for f in fills_adv) == 100
    assert [f.quantity for f in fills_adv] == [80, 20]
    assert sim_adv.position_for("NSE_EQ_TCS") == 0
    rep_adv = sim_adv.build_report()
    assert rep_adv.diagnostics.inventory_capped_fills == 1


def test_protective_exit_coordination_partial_cross_bar_and_no_double_liquidation() -> None:
    """Coordinated protective stop & target cannot double-liquidate even after partial fill."""
    reg = _registry()
    cal = _calendar()
    t0 = _ist_utc(9, 16)

    sim = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            ambiguity_policy=AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST,
            liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.10")),
        )
    )
    sim.seed_position("NSE_EQ_TCS", 100)

    # Reject unsupported OCO relationship (buy side or multi-instrument).
    with pytest.raises(OrderExecutionError, match="SELL long-liquidation"):
        sim.submit_protective_exit_pair(
            stop_intent=_sell_intent(
                intent_id="bad_oco_stop",
                qty=100,
                order_type=OrderType.STOP_MARKET,
                stop_price="95.00",
                side=OrderSide.BUY,
                t_utc=t0,
            ),
            target_intent=_sell_intent(
                intent_id="bad_oco_tgt",
                qty=100,
                order_type=OrderType.LIMIT,
                limit_price="105.00",
                t_utc=t0,
            ),
            registry=reg,
        )

    stop_ord, tgt_ord = sim.submit_protective_exit_pair(
        stop_intent=_sell_intent(
            intent_id="oco_stop_100",
            qty=100,
            order_type=OrderType.STOP_MARKET,
            stop_price="95.00",
            t_utc=t0,
        ),
        target_intent=_sell_intent(
            intent_id="oco_tgt_100",
            qty=100,
            order_type=OrderType.LIMIT,
            limit_price="105.00",
            t_utc=t0,
        ),
        registry=reg,
    )
    assert stop_ord.status == OrderStatus.TRIGGER_PENDING
    assert tgt_ord.status == OrderStatus.OPEN
    # Jointly coordinated pair reserves max(100, 100) == 100 shares (never 200!).
    assert sim.reserved_sell_for("NSE_EQ_TCS") == 100

    # Candle 1: Both stop (95) and target (105) touched; volume=600 -> 10% cap = 60 shares total.
    # Conservative policy fills protective stop first for 60 shares, leaving 40 holdings.
    bar1 = _bar(hour_ist=9, min_ist=17, o="100.00", h="107.00", l="94.00", c="102.00", volume=600)
    f1 = sim.process_observation_batch(
        ObservationBatch(t0, t0, False, (bar1,)), calendar=cal, registry=reg
    )
    assert len(f1) == 1
    assert f1[0].order_id == stop_ord.order_id
    assert f1[0].quantity == 60
    assert sim.position_for("NSE_EQ_TCS") == 40

    # Candle 2: Price rallies past profit target 105; remaining 40 shares liquidate through target
    # limit, leaving position=0 and cleanly cancelling both excess remainders!
    bar2 = _bar(hour_ist=9, min_ist=18, o="106.00", h="108.00", l="104.00", c="107.00", volume=1000)
    f2 = sim.process_observation_batch(
        ObservationBatch(t0, t0, False, (bar2,)), calendar=cal, registry=reg
    )
    assert len(f2) == 1
    assert f2[0].order_id == tgt_ord.order_id
    assert f2[0].quantity == 40
    assert sim.position_for("NSE_EQ_TCS") == 0
    assert sim.reserved_sell_for("NSE_EQ_TCS") == 0

    rep = sim.build_report()
    by_id = {o.order_id: o for o in rep.final_orders}
    assert by_id[stop_ord.order_id].filled_quantity == 60
    assert by_id[stop_ord.order_id].status == OrderStatus.CANCELLED
    assert by_id[tgt_ord.order_id].filled_quantity == 40
    assert by_id[tgt_ord.order_id].status == OrderStatus.CANCELLED
    assert rep.diagnostics.total_shares_filled == 100
    assert rep.diagnostics.coordinated_exit_cancellations == 2


def test_causal_delayed_availability_no_retroactive_activation_and_safeguards() -> None:
    """Verify delayed candle visibility, no retroactive activation, duplicate bars & range."""
    reg = _registry()
    cal = _calendar()
    t_sub = _ist_utc(9, 16)

    # 1. Delayed bar availability: bar closes 09:18:00 but available at 09:18:05.
    sim_del = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            slippage_model=FixedBpsSlippageModel(bps=Decimal("50")),  # +0.50% -> outside bar high!
            out_of_range_price_policy=OutOfRangeFillPricePolicy.ALLOW_AND_RECORD,
        )
    )
    sim_del.submit_intent(
        _sell_intent(intent_id="buy_delayed_01", qty=10, side=OrderSide.BUY, t_utc=t_sub),
        registry=reg,
    )
    # Auxiliary 5m bar with same bar_open should be ignored (not double-counted).
    bar_5m = _bar(
        tf=Timeframe.M5,
        hour_ist=9,
        min_ist=17,
        dur_mins=5,
        o="100.00",
        h="100.10",
        l="99.90",
        c="100.05",
        volume=10_000,
    )
    assert (
        sim_del.process_observation_batch(
            ObservationBatch(t_sub, t_sub, False, (bar_5m,)), calendar=cal, registry=reg
        )
        == ()
    )

    bar_1m_delayed = _bar(
        hour_ist=9,
        min_ist=17,
        o="100.00",
        h="100.10",
        l="99.90",
        c="100.05",
        volume=1000,
        avail_delay_sec=5,
    )
    fills = sim_del.process_observation_batch(
        ObservationBatch(t_sub, t_sub, False, (bar_1m_delayed,)), calendar=cal, registry=reg
    )
    assert len(fills) == 1
    fill = fills[0]
    assert fill.fill_time_utc == _ist_utc(9, 17, 0)
    assert fill.recognized_at_utc == _ist_utc(9, 18, 5)
    assert fill.visible_to_strategy_at_utc == _ist_utc(9, 18, 5)
    assert fill.is_outside_bar_range is True
    assert sim_del.visible_fills_as_of(_ist_utc(9, 18, 2)) == ()
    assert len(sim_del.visible_fills_as_of(_ist_utc(9, 18, 5))) == 1

    # Duplicate bar replay must NOT execute or duplicate liquidity.
    assert (
        sim_del.process_observation_batch(
            ObservationBatch(t_sub, t_sub, False, (bar_1m_delayed,)), calendar=cal, registry=reg
        )
        == ()
    )
    assert sim_del.build_report().diagnostics.duplicate_bar_skips == 1
    assert sim_del.build_report().diagnostics.out_of_bar_range_fills == 1

    # 2. Out-of-range REJECT_FILL skips slipped fill when outside [low, high].
    sim_rej = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            slippage_model=TickBasedSlippageModel(ticks=5),
            out_of_range_price_policy=OutOfRangeFillPricePolicy.REJECT_FILL,
        )
    )
    sim_rej.submit_intent(
        _sell_intent(intent_id="buy_rej_range", qty=10, side=OrderSide.BUY, t_utc=t_sub),
        registry=reg,
    )
    assert (
        sim_rej.process_observation_batch(
            ObservationBatch(t_sub, t_sub, False, (bar_1m_delayed,)), calendar=cal, registry=reg
        )
        == ()
    )
    assert sim_rej.build_report().diagnostics.out_of_bar_range_rejections == 1

    # 3. No retroactive order activation when submitted with later `as_of_utc`.
    sim_retro = OhlcExecutionSimulator()
    retro_intent = _sell_intent(
        intent_id="retro_stop_01",
        qty=10,
        order_type=OrderType.STOP_MARKET,
        stop_price="100.05",
        side=OrderSide.BUY,
        t_utc=_ist_utc(9, 15),
    )
    retro_ord = sim_retro.submit_intent(retro_intent, registry=reg, as_of_utc=_ist_utc(9, 18, 5))[0]
    assert retro_ord.earliest_executable_time_utc == _ist_utc(9, 18, 5)
    assert (
        sim_retro.process_observation_batch(
            ObservationBatch(t_sub, t_sub, False, (bar_1m_delayed,)), calendar=cal, registry=reg
        )
        == ()
    )
    assert sim_retro.build_report().diagnostics.skipped_pre_eligibility_bars == 1


def test_replay_integration_fingerprints_and_authoritative_policy_gates(tmp_path: Path) -> None:
    """Integrate Phase 2B execution cleanly into Phase 2A replay with deterministic digests."""
    reg = _registry()
    cal = _calendar()
    trading_day = date(2025, 1, 2)

    wh_root = tmp_path / "wh"
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=wh_root,
            catalog_path=wh_root / "catalog.sqlite",
            instrument_buckets=4,
        )
    )
    ds = DatasetIdentity(
        dataset_id="replay_exec_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )

    n_rows = 12
    base_open = datetime.combine(trading_day, time(9, 15), tzinfo=IST).astimezone(UTC)
    opens = [base_open + timedelta(minutes=i) for i in range(n_rows)]
    closes = [o + timedelta(minutes=1) for o in opens]
    df = pl.DataFrame(
        {
            "instrument_id": ["NSE_EQ_TCS"] * n_rows,
            "timeframe": ["1m"] * n_rows,
            "bar_open_time": opens,
            "bar_close_time": closes,
            "event_time": closes,
            "availability_time": closes,
            "availability_source": ["OBSERVED"] * n_rows,
            "ingestion_time": [datetime(2026, 1, 1, tzinfo=UTC)] * n_rows,
            "timestamp_provenance": ["synthetic:audit"] * n_rows,
            "open": [3_000_0000 + i * 10_000 for i in range(n_rows)],
            "high": [3_005_0000 + i * 10_000 for i in range(n_rows)],
            "low": [2_998_0000 + i * 10_000 for i in range(n_rows)],
            "close": [3_002_0000 + i * 10_000 for i in range(n_rows)],
            "volume": [10_000] * n_rows,
            "source": ["synthetic"] * n_rows,
            "adjustment_status": [AdjustmentStatus.RAW.value] * n_rows,
            "is_complete": [True] * n_rows,
            "schema_version": [CANDLE_SCHEMA_VERSION] * n_rows,
            "quality_flags": [[]] * n_rows,
        },
        schema=CANDLE_POLARS_SCHEMA,
    )
    wh.write_silver_candles(df, dataset=ds)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    def _run_with(exec_policy: SimulationExecutionPolicy):
        cfg = BacktestConfig(
            strategy_id="test_bar_count_probe_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.RAW,
            instrument_ids=("NSE_EQ_TCS",),
            timeframes=(Timeframe.M1,),
            start_time_utc=opens[0],
            end_time_utc=closes[-1],
            run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
            allow_synthetic_data=True,
            warmup_bars=2,
            integrity_mode=IntegrityCheckMode.CHECKSUM,
            simulation_policy=BacktestSimulationPolicy(
                session_filter_policy=SessionFilterPolicy.VERIFIED_REGULAR_ONLY,
                require_verified_calendar=True,
            ),
            execution_policy=exec_policy,
        )
        strat = BarCountProbeStrategy(
            strategy_id="test_bar_count_probe_v1",
            target_instrument_id="NSE_EQ_TCS",
            timeframe=Timeframe.M1,
            emit_every_n_bars=3,
            record_observations=False,
        )
        proposer = FixedLotSyntheticIntentProposer(quantity_per_signal=100)
        return run_backtest_replay(
            warehouse=wh,
            config=cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            order_proposer=proposer,
        )

    pol_5bps = SimulationExecutionPolicy(slippage_model=FixedBpsSlippageModel(bps=Decimal("5")))
    pol_10bps = SimulationExecutionPolicy(slippage_model=FixedBpsSlippageModel(bps=Decimal("10")))
    pol_cap = SimulationExecutionPolicy(
        slippage_model=FixedBpsSlippageModel(bps=Decimal("5")),
        liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.01")),
    )

    r1 = _run_with(pol_5bps)
    r2 = _run_with(pol_5bps)
    r_10 = _run_with(pol_10bps)
    r_cap = _run_with(pol_cap)

    from quantedge.backtesting import BacktestRunStore

    assert r1.execution_scope == "legacy_exploratory"
    store = BacktestRunStore(wh_root)
    store.save_run(r1)
    assert store.load_run(r1.identity.run_id).execution_scope == "legacy_exploratory"
    before = store.list_run_ids()
    relabelled = r1.model_copy(
        update={
            "config": r1.config.model_copy(
                update={
                    "run_mode": ResearchRunMode.AUTHORITATIVE_BACKTEST,
                    "allow_synthetic_data": False,
                }
            )
        }
    )
    with pytest.raises(BacktestGovernanceError, match="governed warehouse"):
        store.save_run(relabelled)
    assert store.list_run_ids() == before
    assert (
        store.load_run(r1.identity.run_id).config.run_mode == ResearchRunMode.SYNTHETIC_EXPLORATORY
    )
    # A byte-for-byte historical fixture retains its original mode and lacks a risk attestation.
    import hashlib
    import json

    historical = relabelled.model_dump(mode="json")
    old_id = "historical_test_execution"
    historical["identity"]["run_id"] = old_id
    historical["manifest"].pop("execution_profile")
    historical["manifest"]["schema_version"] = "1.0.0"
    historical["execution_report"].pop("execution_profile")
    historical["execution_report"]["schema_version"] = "1.0.0"
    old_payload = json.dumps(historical).encode()
    old_path = wh_root / "gold" / "backtest_runs" / f"{old_id}.json"
    old_path.write_bytes(old_payload)
    old_path.with_suffix(".sha256").write_text(hashlib.sha256(old_payload).hexdigest())
    loaded = store.load_run(old_id)
    assert loaded.config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
    assert loaded.execution_scope == "historical_unattested"
    with pytest.raises(BacktestGovernanceError, match="governed warehouse"):
        store.save_run(loaded)
    assert old_path.read_bytes() == old_payload
    assert r1.execution_report is not None
    assert r1.execution_report.diagnostics.total_fills >= 1
    assert r1.identity.result_fingerprint_sha256 == r2.identity.result_fingerprint_sha256
    assert r1.execution_fingerprint_sha256 == r2.execution_fingerprint_sha256
    # Changing slippage or liquidity policy strictly alters digests and results.
    assert r1.identity.result_fingerprint_sha256 != r_10.identity.result_fingerprint_sha256
    assert r1.manifest.execution_policy_digest != r_10.manifest.execution_policy_digest
    assert r1.identity.result_fingerprint_sha256 != r_cap.identity.result_fingerprint_sha256

    # Verify causal fill isolation: every fill bar_open_time >= order earliest_executable_time.
    orders_by_id = {o.order_id: o for o in r1.execution_report.final_orders}
    for f in r1.execution_report.fills:
        assert f.bar_open_time_utc >= orders_by_id[f.order_id].earliest_executable_time_utc
        assert f.visible_to_strategy_at_utc == f.recognized_at_utc

    # Authoritative mode blocks optimistic diagnostic policies (even via model_construct).
    for bad_ep in (
        SimulationExecutionPolicy(
            ambiguity_policy=AmbiguousIntrabarPolicy.OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC
        ),
        SimulationExecutionPolicy(require_limit_cross=False, allow_limit_touch_fill=True),
        SimulationExecutionPolicy(allow_post_close_execution=True),
        SimulationExecutionPolicy(enforce_sell_inventory_reservation=False),
    ):
        with pytest.raises(ValueError, match="AUTHORITATIVE_BACKTEST"):
            BacktestConfig(
                strategy_id="test_bar_count_probe_v1",
                dataset_id=ds.dataset_id,
                dataset_version="v1",
                adjustment_status=AdjustmentStatus.RAW,
                instrument_ids=("NSE_EQ_TCS",),
                timeframes=(Timeframe.M1,),
                start_time_utc=opens[0],
                end_time_utc=closes[-1],
                run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
                allow_synthetic_data=False,
                execution_policy=bad_ep,
            )
    optimistic_cfg = BacktestConfig.model_construct(
        schema_version="1.0.0",
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        start_time_utc=opens[0],
        end_time_utc=closes[-1],
        run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
        allow_synthetic_data=False,
        warmup_bars=0,
        replay_batch_size=1000,
        max_history_window=500,
        duckdb_memory_limit_mb=512,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        quality_report_revision=None,
        seed=None,
        code_revision=None,
        simulation_policy=BacktestSimulationPolicy(),
        execution_policy=SimulationExecutionPolicy(
            ambiguity_policy=AmbiguousIntrabarPolicy.OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC
        ),
        collect_signals=True,
    )
    with pytest.raises(BacktestGovernanceError, match="OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC"):
        run_backtest_replay(
            warehouse=wh,
            config=optimistic_cfg,
            strategy=BarCountProbeStrategy(
                strategy_id="test_bar_count_probe_v1",
                target_instrument_id="NSE_EQ_TCS",
                timeframe=Timeframe.M1,
            ),
            registry=reg,
            calendar=cal,
        )


def test_strategy_callback_never_sees_unrecognized_delayed_fill_in_replay(tmp_path: Path) -> None:
    """Strategy callbacks firing before delayed bar availability never observe that fill."""
    tcs = _registry().get("NSE_EQ_TCS")
    infy = Instrument(
        instrument_id="NSE_EQ_INFY",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="INFY",
        listing_date=date(2000, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2000, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"synthetic": "NSE_EQ_INFY"},
            ),
        ),
    )
    reg = InstrumentRegistry.from_instruments([tcs, infy])
    cal = _calendar()
    trading_day = date(2025, 1, 2)

    wh_root = tmp_path / "wh_cb"
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=wh_root,
            catalog_path=wh_root / "catalog.sqlite",
            instrument_buckets=4,
        )
    )
    ds = DatasetIdentity(
        dataset_id="cb_delayed_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )
    # 09:15..09:16 TCS & INFY (avail 09:16), 09:16..09:17 INFY vs delayed TCS (09:17:05)
    t915 = datetime.combine(trading_day, time(9, 15), tzinfo=IST).astimezone(UTC)
    t916 = t915 + timedelta(minutes=1)
    t917 = t916 + timedelta(minutes=1)
    t917_del = t917 + timedelta(seconds=5)
    df = pl.DataFrame(
        {
            "instrument_id": ["NSE_EQ_INFY", "NSE_EQ_TCS", "NSE_EQ_INFY", "NSE_EQ_TCS"],
            "timeframe": ["1m"] * 4,
            "bar_open_time": [t915, t915, t916, t916],
            "bar_close_time": [t916, t916, t917, t917],
            "event_time": [t916, t916, t917, t917],
            "availability_time": [t916, t916, t917, t917_del],
            "availability_source": ["OBSERVED"] * 4,
            "ingestion_time": [datetime(2026, 1, 1, tzinfo=UTC)] * 4,
            "timestamp_provenance": ["synthetic:cb"] * 4,
            "open": [1_500_0000, 3_000_0000, 1_501_0000, 3_005_0000],
            "high": [1_505_0000, 3_010_0000, 1_505_0000, 3_015_0000],
            "low": [1_495_0000, 2_995_0000, 1_495_0000, 3_000_0000],
            "close": [1_502_0000, 3_002_0000, 1_503_0000, 3_010_0000],
            "volume": [10_000] * 4,
            "source": ["synthetic"] * 4,
            "adjustment_status": [AdjustmentStatus.RAW.value] * 4,
            "is_complete": [True] * 4,
            "schema_version": [CANDLE_SCHEMA_VERSION] * 4,
            "quality_flags": [[]] * 4,
        },
        schema=CANDLE_POLARS_SCHEMA,
    )
    wh.write_silver_candles(df, dataset=ds)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    observed_positions_at_tick: list[tuple[datetime, int]] = []
    observed_fills_at_tick: list[tuple[datetime, int]] = []

    class _RecordingProposer(FixedLotSyntheticIntentProposer):
        def propose_intents(self, *, signals, batch, visible_fills, positions):  # type: ignore[override]
            observed_positions_at_tick.append((batch.decision_time_utc, positions["NSE_EQ_TCS"]))
            observed_fills_at_tick.append((batch.decision_time_utc, len(visible_fills)))
            return super().propose_intents(
                signals=signals,
                batch=batch,
                visible_fills=visible_fills,
                positions=positions,
            )

    cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=("NSE_EQ_INFY", "NSE_EQ_TCS"),
        timeframes=(Timeframe.M1,),
        start_time_utc=t915,
        end_time_utc=t917_del + timedelta(seconds=1),
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
        warmup_bars=0,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        simulation_policy=BacktestSimulationPolicy(
            execution_timing=ExecutionTimingPolicy(execution_delay_seconds=0)
        ),
        execution_policy=SimulationExecutionPolicy(),
    )
    strat = BarCountProbeStrategy(
        strategy_id="test_bar_count_probe_v1",
        target_instrument_id="NSE_EQ_INFY",
        timeframe=Timeframe.M1,
        emit_every_n_bars=1,
        record_observations=False,
    )
    res = run_backtest_replay(
        warehouse=wh,
        config=cfg,
        strategy=strat,
        registry=reg,
        calendar=cal,
        initial_positions={"NSE_EQ_TCS": 0},
        order_proposer=_RecordingProposer(quantity_per_signal=50),
    )
    # Wait: submit SELL 50 on pre-seeded or BUY TCS from pre-seeded test; verify callback ticks:
    # Tick 1 (09:16:00), Tick 2 (09:17:00 INFY only), Tick 3 (09:17:05 delayed TCS).
    assert [t for t, _ in observed_positions_at_tick] == [t916, t917, t917_del]
    # Pre-existing TCS order triggered at 09:16 is NOT visible at 09:17, recognized at 09:17:05.
    observed_positions_at_tick.clear()
    observed_fills_at_tick.clear()

    class _BuyTcsOnFirstTickProposer(FixedLotSyntheticIntentProposer):
        def propose_intents(self, *, signals, batch, visible_fills, positions):  # type: ignore[override]
            observed_positions_at_tick.append((batch.decision_time_utc, positions["NSE_EQ_TCS"]))
            observed_fills_at_tick.append((batch.decision_time_utc, len(visible_fills)))
            if batch.decision_time_utc != t916:
                return ()
            return (
                OrderIntent(
                    intent_id="int_tcs_delay_01",
                    idempotency_key="idem_tcs_delay_01",
                    signal_id=signals[0].signal_id,
                    strategy_id="test_bar_count_probe_v1",
                    execution_mode=ExecutionMode.BACKTEST,
                    event_time_utc=t916,
                    processing_time_utc=t916,
                    earliest_executable_time_utc=t916,
                    legs=(
                        OrderIntentLeg(
                            instrument_id="NSE_EQ_TCS",
                            side=OrderSide.BUY,
                            quantity=25,
                            order_type=OrderType.MARKET,
                            time_in_force=TimeInForce.DAY,
                        ),
                    ),
                    estimated_notional=Decimal("100000"),
                    estimated_margin_required=Decimal("0"),
                ),
            )

    res2 = run_backtest_replay(
        warehouse=wh,
        config=cfg,
        strategy=BarCountProbeStrategy(
            strategy_id="test_bar_count_probe_v1",
            target_instrument_id="NSE_EQ_INFY",
            timeframe=Timeframe.M1,
            emit_every_n_bars=1,
            record_observations=False,
        ),
        registry=reg,
        calendar=cal,
        order_proposer=_BuyTcsOnFirstTickProposer(quantity_per_signal=25),
    )
    assert res2.execution_report is not None
    assert len(res2.execution_report.fills) == 1
    assert res2.execution_report.fills[0].fill_time_utc == t916
    assert res2.execution_report.fills[0].recognized_at_utc == t917_del
    # At 09:16 and 09:17 callbacks, delayed 09:16..09:17 fill is NOT yet recognized/visible!
    assert observed_fills_at_tick == [(t916, 0), (t917, 0), (t917_del, 1)]
    assert observed_positions_at_tick == [(t916, 0), (t917, 0), (t917_del, 25)]
    _ = res


def test_phase2e2b_delayed_prior_day_bar_precedes_day_order_expiration(tmp_path):
    from quantedge.backtesting.replay import ReplayCounters, iter_chronological_batches

    next_open = _ist_utc(9, 15, day=3)
    shared_availability = next_open + timedelta(minutes=1)
    previous_open = _ist_utc(15, 29)
    opens = [_ist_utc(15, 28), previous_open, next_open]
    closes = [opening + timedelta(minutes=1) for opening in opens]
    instruments = ["NSE_EQ_TCS", "NSE_EQ_TCS", "NSE_EQ_AAA"]
    frame = pl.DataFrame(
        {
            "instrument_id": instruments,
            "timeframe": ["1m"] * 3,
            "bar_open_time": opens,
            "bar_close_time": closes,
            "event_time": closes,
            "availability_time": [closes[0], shared_availability, shared_availability],
            "availability_source": ["OBSERVED"] * 3,
            "ingestion_time": [shared_availability] * 3,
            "timestamp_provenance": ["synthetic"] * 3,
            "open": [1000000] * 3,
            "high": [1000000] * 3,
            "low": [1000000] * 3,
            "close": [1000000] * 3,
            "volume": [1000] * 3,
            "source": ["synthetic"] * 3,
            "adjustment_status": ["RAW"] * 3,
            "schema_version": [CANDLE_SCHEMA_VERSION] * 3,
            "is_complete": [True] * 3,
            "quality_flags": [[], [], []],
        },
        schema=CANDLE_POLARS_SCHEMA,
    )
    artifact = tmp_path / "delayed.parquet"
    frame.write_parquet(artifact)
    calendar = _calendar()
    tcs = _registry().find("NSE_EQ_TCS")
    assert tcs is not None
    aaa_spec = tcs.specifications[0].model_copy(update={"provider_symbols": {}})
    aaa = tcs.model_copy(
        update={"instrument_id": "NSE_EQ_AAA", "symbol": "AAA", "specifications": (aaa_spec,)}
    )
    registry = InstrumentRegistry.from_instruments([tcs, aaa])
    config = BacktestConfig(
        strategy_id="fixture",
        dataset_id="fixture",
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=tuple(sorted(set(instruments))),
        timeframes=(Timeframe.M1,),
        start_time_utc=opens[0],
        end_time_utc=shared_availability,
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
    )
    initial, mixed = iter_chronological_batches(
        file_paths=[str(artifact)], config=config, calendar=calendar, counters=ReplayCounters()
    )
    assert mixed.decision_time_utc == shared_availability
    assert {bar.bar_open_time_utc for bar in mixed.observations} == {previous_open, next_open}
    sim = OhlcExecutionSimulator(policy=SimulationExecutionPolicy())
    sim.process_observation_batch(initial, calendar=calendar, registry=registry)
    (order,) = sim.submit_intent(
        _sell_intent(intent_id="mixed_day_order", qty=1, side=OrderSide.BUY, t_utc=previous_open),
        registry=registry,
    )
    (fill,) = sim.process_observation_batch(mixed, calendar=calendar, registry=registry)
    assert fill.order_id == order.order_id
    assert fill.recognized_at_utc == shared_availability
    assert sim.build_report().final_orders[0].status == OrderStatus.FILLED
