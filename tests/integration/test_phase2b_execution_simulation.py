"""Integration tests for Phase 2B causal OHLC execution simulation and CLI."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

from quantedge.backtesting import (
    AmbiguousIntrabarPolicy,
    FixedBpsSlippageModel,
    LiquidityPolicy,
    OhlcExecutionSimulator,
    OrderStatus,
    SimulationExecutionPolicy,
    TickBasedSlippageModel,
)
from quantedge.cli import main as cli_main
from quantedge.core import ExecutionMode
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SessionType,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    decimal_to_scaled_int64,
)
from quantedge.portfolio import OrderIntent, OrderIntentLeg, OrderSide, OrderType, TimeInForce
from quantedge.strategies import CandleObservation, ObservationBatch


def _ist_utc(hour: int, minute: int, sec: int = 0, micro: int = 0, day: int = 2) -> datetime:
    """Convert Asia/Kolkata (UTC+05:30) wall-clock timestamp on Jan `day` 2025 to UTC."""
    base = datetime(2025, 1, day, hour, minute, sec, micro, tzinfo=UTC)
    return base - timedelta(hours=5, minutes=30)


def _bar(
    *,
    inst: str = "NSE_EQ_RELIANCE",
    day: int = 2,
    hour_ist: int,
    min_ist: int,
    o: str,
    h: str,
    l: str,  # noqa: E741
    c: str,
    volume: int | None = 10_000,
    is_complete: bool = True,
    seq: int = 1,
    avail_delay_ms: int = 0,
) -> CandleObservation:
    open_utc = _ist_utc(hour_ist, min_ist, day=day)
    close_utc = open_utc + timedelta(minutes=1)
    avail_utc = close_utc + timedelta(milliseconds=avail_delay_ms)
    return CandleObservation(
        instrument_id=inst,
        timeframe=Timeframe.M1,
        bar_open_time_utc=open_utc,
        bar_close_time_utc=close_utc,
        event_time_utc=close_utc,
        availability_time_utc=avail_utc,
        availability_source=AvailabilitySource.OBSERVED,
        effective_availability_time_utc=avail_utc,
        source="synthetic_fixture",
        adjustment_status=AdjustmentStatus.RAW,
        open_scaled=decimal_to_scaled_int64(Decimal(o)),
        high_scaled=decimal_to_scaled_int64(Decimal(h)),
        low_scaled=decimal_to_scaled_int64(Decimal(l)),
        close_scaled=decimal_to_scaled_int64(Decimal(c)),
        volume=volume,
        is_complete=is_complete,
        quality_flags=(),
        sequence_number=seq,
    )


def _registry() -> InstrumentRegistry:
    rel = Instrument(
        instrument_id="NSE_EQ_RELIANCE",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="RELIANCE",
        listing_date=date(2000, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2000, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
            ),
        ),
    )
    nifty = Instrument(
        instrument_id="NSE_IDX_NIFTY50",
        instrument_type=InstrumentType.INDEX,
        exchange=Exchange.NSE,
        segment=MarketSegment.INDEX,
        symbol="NIFTY50",
        settlement_type=SettlementType.NONE,
        listing_date=date(1996, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(1996, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=False,
            ),
        ),
    )
    return InstrumentRegistry.from_instruments([rel, nifty])


def _calendar() -> ExchangeCalendar:
    return ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2025, 1, 2),
                is_trading_day=True,
                session=SessionSchedule(session_type=SessionType.REGULAR),
                availability_source="OBSERVED",
                availability_time_utc=_ist_utc(9, 15, day=2),
            ),
            TradingDayEntry(
                trading_date=date(2025, 1, 3),
                is_trading_day=True,
                session=SessionSchedule(
                    session_name="NSE_SPECIAL_MUHURAT",
                    local_open=time(18, 15),
                    local_close=time(19, 15),
                    session_type=SessionType.SPECIAL,
                ),
                availability_source="OBSERVED",
                availability_time_utc=_ist_utc(18, 0, day=3),
            ),
        ]
    )


def _intent(
    *,
    intent_id: str,
    side: OrderSide,
    qty: int,
    order_type: OrderType = OrderType.MARKET,
    limit_price: str | None = None,
    stop_price: str | None = None,
    tif: TimeInForce = TimeInForce.DAY,
    event_utc: datetime,
    decision_utc: datetime,
    earliest_utc: datetime,
    inst: str = "NSE_EQ_RELIANCE",
) -> OrderIntent:
    return OrderIntent(
        intent_id=intent_id,
        idempotency_key=f"idem_{intent_id}",
        signal_id=f"sig_{intent_id}",
        strategy_id="phase2b_int_test",
        execution_mode=ExecutionMode.BACKTEST,
        event_time_utc=event_utc,
        processing_time_utc=decision_utc,
        earliest_executable_time_utc=earliest_utc,
        legs=(
            OrderIntentLeg(
                instrument_id=inst,
                side=side,
                quantity=qty,
                order_type=order_type,
                limit_price=Decimal(limit_price) if limit_price is not None else None,
                stop_price=Decimal(stop_price) if stop_price is not None else None,
                time_in_force=tif,
            ),
        ),
        estimated_notional=Decimal("100000"),
        estimated_margin_required=Decimal("0"),
    )


def test_causal_timing_blocks_0916_fill_when_signal_available_at_0916_250ms() -> None:
    """Signal available at 09:16:00.250 must NEVER execute at 09:16:00.000 bar open."""
    reg = _registry()
    cal = _calendar()
    sim = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(slippage_model=FixedBpsSlippageModel(bps=Decimal("5")))
    )
    t_bar_close = _ist_utc(9, 16, 0)
    t_avail = _ist_utc(9, 16, 0, 250_000)

    sim.submit_intent(
        _intent(
            intent_id="intent_causal_001",
            side=OrderSide.BUY,
            qty=100,
            event_utc=t_bar_close,
            decision_utc=t_avail,
            earliest_utc=t_avail,
        ),
        registry=reg,
    )

    bar_0916 = _bar(hour_ist=9, min_ist=16, o="1200.00", h="1205.00", l="1199.00", c="1202.00")
    fills_1 = sim.process_observation_batch(
        ObservationBatch(
            decision_time_utc=bar_0916.effective_availability_time_utc,
            earliest_executable_time_utc=bar_0916.effective_availability_time_utc,
            is_warmup=False,
            observations=(bar_0916,),
        ),
        calendar=cal,
        registry=reg,
    )
    assert fills_1 == ()

    bar_0917 = _bar(hour_ist=9, min_ist=17, o="1210.00", h="1212.00", l="1209.00", c="1211.00")
    fills_2 = sim.process_observation_batch(
        ObservationBatch(
            decision_time_utc=bar_0917.effective_availability_time_utc,
            earliest_executable_time_utc=bar_0917.effective_availability_time_utc,
            is_warmup=False,
            observations=(bar_0917,),
        ),
        calendar=cal,
        registry=reg,
    )
    assert len(fills_2) == 1
    fill = fills_2[0]
    assert fill.bar_open_time_utc == _ist_utc(9, 17, 0)
    assert fill.fill_time_utc == _ist_utc(9, 17, 0)
    assert fill.visible_to_strategy_at_utc == _ist_utc(9, 18, 0)
    assert fill.reference_price == Decimal("1210.00")
    # 5 bps adverse BUY on 1210.00 = 1210 * 1.0005 = 1210.605 -> 1210.65 tick aligned
    assert fill.execution_price == Decimal("1210.65")
    report = sim.build_report()
    assert report.diagnostics.skipped_pre_eligibility_bars == 1
    assert report.diagnostics.orders_filled == 1


def test_limit_touch_vs_cross_and_opening_gaps_for_limit_stop_and_stop_limit() -> None:
    reg = _registry()
    cal = _calendar()
    t0 = _ist_utc(9, 16)

    # 1) Default limit requires strict cross (low < limit for BUY), so touch does NOT fill.
    sim_strict = OhlcExecutionSimulator()
    sim_strict.submit_intent(
        _intent(
            intent_id="intent_lim_strict",
            side=OrderSide.BUY,
            qty=50,
            order_type=OrderType.LIMIT,
            limit_price="100.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    touch_bar = _bar(hour_ist=9, min_ist=17, o="102.00", h="103.00", l="100.00", c="101.00")
    assert (
        sim_strict.process_observation_batch(
            ObservationBatch(t0, t0, False, (touch_bar,)), calendar=cal, registry=reg
        )
        == ()
    )

    # With allow_limit_touch_fill=True (and require_limit_cross=False), touch fills cleanly.
    sim_touch = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(require_limit_cross=False, allow_limit_touch_fill=True)
    )
    sim_touch.submit_intent(
        _intent(
            intent_id="intent_lim_touch",
            side=OrderSide.BUY,
            qty=50,
            order_type=OrderType.LIMIT,
            limit_price="100.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    fills_touch = sim_touch.process_observation_batch(
        ObservationBatch(t0, t0, False, (touch_bar,)), calendar=cal, registry=reg
    )
    assert len(fills_touch) == 1
    assert fills_touch[0].execution_price == Decimal("100.00")

    # 2) Opening gap below BUY LIMIT fills at improved opening price; gap through STOP_MARKET
    # fills at gap open; STOP_LIMIT that gaps PAST limit stays OPEN unfilled.
    sim_gaps = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(slippage_model=TickBasedSlippageModel(ticks=1))
    )
    sim_gaps.submit_intent(
        _intent(
            intent_id="intent_gap_lim",
            side=OrderSide.BUY,
            qty=20,
            order_type=OrderType.LIMIT,
            limit_price="105.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    sim_gaps.submit_intent(
        _intent(
            intent_id="intent_gap_stopm",
            side=OrderSide.BUY,
            qty=20,
            order_type=OrderType.STOP_MARKET,
            stop_price="110.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    sim_gaps.submit_intent(
        _intent(
            intent_id="intent_gap_stoplim",
            side=OrderSide.BUY,
            qty=20,
            order_type=OrderType.STOP_LIMIT,
            stop_price="110.00",
            limit_price="111.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )

    gap_bar = _bar(hour_ist=9, min_ist=17, o="103.00", h="104.00", l="102.50", c="103.50")
    fills_gap1 = sim_gaps.process_observation_batch(
        ObservationBatch(t0, t0, False, (gap_bar,)), calendar=cal, registry=reg
    )
    # BUY LIMIT at 105 filled at open 103.00 + 1 tick = 103.05 (improved below 105 limit).
    assert len(fills_gap1) == 1
    assert fills_gap1[0].is_opening_gap_fill
    assert fills_gap1[0].execution_price == Decimal("103.05")

    gap_up_bar = _bar(hour_ist=9, min_ist=18, o="115.00", h="116.00", l="114.00", c="115.50")
    fills_gap2 = sim_gaps.process_observation_batch(
        ObservationBatch(t0, t0, False, (gap_up_bar,)), calendar=cal, registry=reg
    )
    # STOP_MARKET filled at 115.00 + 1 tick = 115.05; STOP_LIMIT triggered to OPEN & stays unfilled
    # because bar gapped above limit 111.00 and never came back <= 111.00.
    assert len(fills_gap2) == 1
    assert fills_gap2[0].is_opening_gap_fill
    assert fills_gap2[0].execution_price == Decimal("115.05")
    report = sim_gaps.build_report()
    stop_lim_order = next(o for o in report.final_orders if o.order_type == OrderType.STOP_LIMIT)
    assert stop_lim_order.status == OrderStatus.OPEN
    assert stop_lim_order.stop_triggered is True
    assert report.diagnostics.gap_stop_activations == 2
    assert report.diagnostics.gap_limit_fills == 1


def test_ambiguous_intrabar_policies_stop_vs_target_stoplimit_and_roundtrip() -> None:
    reg = _registry()
    cal = _calendar()
    t0 = _ist_utc(9, 16)
    wide_bar = _bar(hour_ist=9, min_ist=17, o="100.00", h="106.00", l="94.00", c="101.00")

    # Case A: Both protective stop SELL (95) and profit target LIMIT SELL (105) inside same bar.
    def _run_stop_vs_target(
        policy_mode: AmbiguousIntrabarPolicy,
    ) -> tuple[Decimal | None, int, int]:
        sim = OhlcExecutionSimulator(policy=SimulationExecutionPolicy(ambiguity_policy=policy_mode))
        sim.seed_position("NSE_EQ_RELIANCE", 100)
        sim.submit_protective_exit_pair(
            stop_intent=_intent(
                intent_id="intent_svt_stop",
                side=OrderSide.SELL,
                qty=100,
                order_type=OrderType.STOP_MARKET,
                stop_price="95.00",
                event_utc=t0,
                decision_utc=t0,
                earliest_utc=t0,
            ),
            target_intent=_intent(
                intent_id="intent_svt_tgt",
                side=OrderSide.SELL,
                qty=100,
                order_type=OrderType.LIMIT,
                limit_price="105.00",
                event_utc=t0,
                decision_utc=t0,
                earliest_utc=t0,
            ),
            registry=reg,
        )
        sim.process_observation_batch(
            ObservationBatch(t0, t0, False, (wide_bar,)), calendar=cal, registry=reg
        )
        rep = sim.build_report()
        px = rep.fills[0].execution_price if rep.fills else None
        return (
            px,
            len(rep.fills),
            rep.diagnostics.ambiguous_stop_vs_target_events,
        )

    assert _run_stop_vs_target(AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST) == (
        Decimal("95.00"),
        1,
        1,
    )
    assert _run_stop_vs_target(AmbiguousIntrabarPolicy.OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC) == (
        Decimal("105.00"),
        1,
        1,
    )
    assert _run_stop_vs_target(AmbiguousIntrabarPolicy.SKIP_AMBIGUOUS) == (None, 0, 1)

    # Case B: Intrabar STOP_LIMIT trigger + limit inside same bar deferred conservatively.
    sim_sl = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            ambiguity_policy=AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST
        )
    )
    sim_sl.submit_intent(
        _intent(
            intent_id="intent_sl_defer",
            side=OrderSide.BUY,
            qty=50,
            order_type=OrderType.STOP_LIMIT,
            stop_price="102.00",
            limit_price="101.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    sl_bar1 = _bar(hour_ist=9, min_ist=17, o="100.00", h="103.00", l="99.00", c="102.50")
    assert (
        sim_sl.process_observation_batch(
            ObservationBatch(t0, t0, False, (sl_bar1,)), calendar=cal, registry=reg
        )
        == ()
    )
    sl_rep1 = sim_sl.build_report()
    assert sl_rep1.diagnostics.ambiguous_stop_limit_deferred == 1
    assert sl_rep1.final_orders[0].status == OrderStatus.OPEN

    # On the subsequent bar, now-OPEN limit evaluates cleanly and fills.
    sl_bar2 = _bar(hour_ist=9, min_ist=18, o="102.00", h="102.50", l="100.50", c="101.50")
    fills_sl2 = sim_sl.process_observation_batch(
        ObservationBatch(t0, t0, False, (sl_bar2,)), calendar=cal, registry=reg
    )
    assert len(fills_sl2) == 1
    assert fills_sl2[0].execution_price == Decimal("101.00")

    # Case C: Same-bar BUY + SELL blocked against round-trip under SKIP_AMBIGUOUS and conservative.
    sim_rt = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            ambiguity_policy=AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST
        )
    )
    sim_rt.seed_position("NSE_EQ_RELIANCE", 50)
    sim_rt.submit_intent(
        _intent(
            intent_id="intent_rt_buy",
            side=OrderSide.BUY,
            qty=50,
            order_type=OrderType.LIMIT,
            limit_price="99.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    sim_rt.submit_intent(
        _intent(
            intent_id="intent_rt_sell_stop",
            side=OrderSide.SELL,
            qty=50,
            order_type=OrderType.STOP_MARKET,
            stop_price="96.00",
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    rt_fills = sim_rt.process_observation_batch(
        ObservationBatch(t0, t0, False, (wide_bar,)), calendar=cal, registry=reg
    )
    # Only protective stop exit fires; same-bar BUY entry does not create round-trip.
    assert len(rt_fills) == 1
    assert rt_fills[0].side == OrderSide.SELL
    assert sim_rt.build_report().diagnostics.ambiguous_same_bar_roundtrip_events == 1


def test_ioc_partial_cancel_day_expiry_session_filters_and_determinism() -> None:
    reg = _registry()
    cal = _calendar()
    t0 = _ist_utc(9, 16)

    def _run_scenario() -> dict[str, object]:
        sim = OhlcExecutionSimulator(
            policy=SimulationExecutionPolicy(
                liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.10"))
            )
        )
        # Order 1: IOC BUY 100 on bar with volume=400 -> budget 40 -> fill 40 & cancel 60.
        sim.submit_intent(
            _intent(
                intent_id="intent_ioc_001",
                side=OrderSide.BUY,
                qty=100,
                tif=TimeInForce.IOC,
                event_utc=t0,
                decision_utc=t0,
                earliest_utc=t0,
            ),
            registry=reg,
        )
        # Order 2: DAY LIMIT BUY 200 @ 99.00 (gets partial or expires at session close).
        sim.submit_intent(
            _intent(
                intent_id="intent_day_001",
                side=OrderSide.BUY,
                qty=200,
                order_type=OrderType.LIMIT,
                limit_price="99.00",
                tif=TimeInForce.DAY,
                event_utc=t0,
                decision_utc=t0,
                earliest_utc=t0,
            ),
            registry=reg,
        )
        # Index, incomplete, zero-volume, post-close (15:32 IST) and special session (Muhurat).
        b_valid = _bar(
            hour_ist=9, min_ist=17, o="100.00", h="101.00", l="98.00", c="99.50", volume=400
        )
        b_idx = _bar(
            inst="NSE_IDX_NIFTY50",
            hour_ist=9,
            min_ist=17,
            o="24000.00",
            h="24010.00",
            l="23990.00",
            c="24005.00",
            volume=None,
        )
        b_incomplete = _bar(
            hour_ist=9,
            min_ist=18,
            o="98.00",
            h="99.00",
            l="97.00",
            c="98.50",
            volume=1000,
            is_complete=False,
        )
        b_zerovol = _bar(
            hour_ist=9,
            min_ist=19,
            o="98.00",
            h="99.00",
            l="97.00",
            c="98.50",
            volume=0,
        )
        b_postclose = _bar(
            hour_ist=15,
            min_ist=32,
            o="98.00",
            h="99.00",
            l="97.00",
            c="98.50",
            volume=5000,
        )
        for b in (b_valid, b_idx, b_incomplete, b_zerovol):
            sim.process_observation_batch(
                ObservationBatch(t0, t0, False, (b,)),
                calendar=cal,
                registry=reg,
            )
        sim.process_observation_batch(
            ObservationBatch(t0, t0, False, (b_postclose,)),
            calendar=cal,
            registry=reg,
            is_session_close=True,
        )

        # Next day special Muhurat session verifies special-session execution for new order.
        t_muh = _ist_utc(18, 15, day=3)
        sim.submit_intent(
            _intent(
                intent_id="intent_muh_001",
                side=OrderSide.BUY,
                qty=10,
                event_utc=t_muh,
                decision_utc=t_muh,
                earliest_utc=t_muh,
            ),
            registry=reg,
        )
        b_muh = _bar(
            day=3,
            hour_ist=18,
            min_ist=16,
            o="101.00",
            h="102.00",
            l="100.50",
            c="101.50",
            volume=1000,
        )
        sim.process_observation_batch(
            ObservationBatch(t_muh, t_muh, False, (b_muh,)),
            calendar=cal,
            registry=reg,
        )
        return sim.build_report().model_dump(mode="json")

    rep_a = _run_scenario()
    rep_b = _run_scenario()
    assert rep_a == rep_b

    orders = {o["intent_id"]: o for o in rep_a["final_orders"]}  # type: ignore[index]
    assert orders["intent_ioc_001"]["status"] == "CANCELLED"
    assert orders["intent_ioc_001"]["filled_quantity"] == 40
    assert orders["intent_ioc_001"]["remaining_quantity"] == 60
    assert orders["intent_day_001"]["status"] == "EXPIRED"
    assert orders["intent_day_001"]["filled_quantity"] == 0
    assert orders["intent_muh_001"]["status"] == "FILLED"
    diag = rep_a["diagnostics"]  # type: ignore[index]
    assert diag["incomplete_or_missing_bar_skips"] == 1  # type: ignore[index]
    assert diag["zero_volume_skips"] == 1  # type: ignore[index]
    assert diag["session_filtered_skips"] >= 1  # type: ignore[index]


def test_competing_fifo_orders_share_bar_liquidity_and_day_rollover_expiry() -> None:
    """Multiple competing orders share a single bar volume cap via deterministic FIFO priority."""
    reg = _registry()
    cal = _calendar()
    t0 = _ist_utc(9, 16)
    sim = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.10"))
        )
    )
    # Two competing BUY MARKET DAY orders (80 shares each) against bar volume=1000 -> cap=100.
    sim.submit_intent(
        _intent(
            intent_id="intent_fifo_1",
            side=OrderSide.BUY,
            qty=80,
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    sim.submit_intent(
        _intent(
            intent_id="intent_fifo_2",
            side=OrderSide.BUY,
            qty=80,
            event_utc=t0,
            decision_utc=t0,
            earliest_utc=t0,
        ),
        registry=reg,
    )
    bar_day2 = _bar(
        day=2, hour_ist=9, min_ist=17, o="100.00", h="101.00", l="99.50", c="100.50", volume=1000
    )
    fills = sim.process_observation_batch(
        ObservationBatch(t0, t0, False, (bar_day2,)), calendar=cal, registry=reg
    )
    assert [f.quantity for f in fills] == [80, 20]

    # Advancing to day=3 without explicit session_close auto-expires remaining DAY order #2.
    t_next_day = _ist_utc(18, 15, day=3)
    bar_day3 = _bar(
        day=3, hour_ist=18, min_ist=16, o="101.00", h="102.00", l="100.50", c="101.50", volume=1000
    )
    fills_day3 = sim.process_observation_batch(
        ObservationBatch(t_next_day, t_next_day, False, (bar_day3,)), calendar=cal, registry=reg
    )
    assert fills_day3 == ()
    report = sim.build_report()
    by_id = {o.intent_id: o for o in report.final_orders}
    assert by_id["intent_fifo_1"].status == OrderStatus.FILLED
    assert by_id["intent_fifo_2"].status == OrderStatus.EXPIRED
    assert by_id["intent_fifo_2"].filled_quantity == 20
    assert by_id["intent_fifo_2"].remaining_quantity == 60
    assert report.diagnostics.liquidity_constrained_partials == 1


def test_cli_backtest_simulate_orders_offline(tmp_path: Path, capsys: object) -> None:
    cfg_path = tmp_path / "research.toml"
    cfg_path.write_text('execution_mode = "research"\n', encoding="utf-8")
    env_path = tmp_path / ".env"
    env_path.write_text("", encoding="utf-8")

    code = cli_main(
        [
            "backtest-simulate-orders",
            "--config",
            str(cfg_path),
            "--env-file",
            str(env_path),
            "--slippage-bps",
            "5",
            "--max-participation",
            "0.10",
        ]
    )
    assert code == 0
    captured = capsys.readouterr()  # type: ignore[attr-defined]
    payload = json.loads(captured.out)
    assert payload["status"] == "ok"
    assert payload["network_contacted"] is False
    assert payload["execution_report"]["diagnostics"]["skipped_pre_eligibility_bars"] == 1
    assert payload["execution_report"]["diagnostics"]["orders_filled"] == 1
