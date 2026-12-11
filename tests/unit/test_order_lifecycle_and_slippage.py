"""Unit tests for Phase 2B order lifecycle state machine, slippage, and liquidity caps."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from quantedge.backtesting import (
    BarLiquidityAllocator,
    FillRecord,
    FixedBpsSlippageModel,
    LiquidityPolicy,
    OhlcExecutionSimulator,
    OrderExecutionError,
    OrderStateMachine,
    OrderStatus,
    SimulatedOrder,
    TickBasedSlippageModel,
    ZeroSlippageModel,
    compute_deterministic_fill_id,
    compute_deterministic_order_id,
)
from quantedge.core import ExecutionMode
from quantedge.market_data import (
    Exchange,
    Instrument,
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SettlementType,
)
from quantedge.portfolio import (
    ExecutionAtomicity,
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    TimeInForce,
)


def _utc(hour: int, minute: int, sec: int = 0) -> datetime:
    return datetime(2025, 1, 2, hour, minute, sec, tzinfo=UTC)


def _make_equity_registry(*, with_suspension: bool = False) -> InstrumentRegistry:
    events: tuple[InstrumentLifecycleEvent, ...] = ()
    if with_suspension:
        events = (
            InstrumentLifecycleEvent(
                event_id="evt_susp_infy",
                instrument_id="NSE_EQ_INFY",
                event_type=InstrumentLifecycleEventType.TEMPORARY_SUSPENSION,
                effective_date=date(2025, 1, 2),
                end_date=date(2025, 1, 2),
                availability_source="OBSERVED",
                availability_time_utc=_utc(3, 0),
                ingestion_time_utc=_utc(3, 1),
            ),
        )
    eq_infy = Instrument(
        instrument_id="NSE_EQ_INFY",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="INFY",
        listing_date=date(2000, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2000, 1, 1),
                lot_size=10 if not with_suspension else 1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
            ),
        ),
        lifecycle_events=events,
    )
    idx_nifty = Instrument(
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
    return InstrumentRegistry.from_instruments([eq_infy, idx_nifty])


def _sample_order(
    *,
    qty: int = 100,
    lot_size: int = 1,
    order_type: OrderType = OrderType.LIMIT,
    limit_price: Decimal | None = Decimal("1500.00"),
    stop_price: Decimal | None = None,
) -> SimulatedOrder:
    oid = compute_deterministic_order_id(
        intent_id="intent_unit_001",
        instrument_id="NSE_EQ_INFY",
        leg_index=0,
        sequence_number=1,
    )
    return SimulatedOrder(
        order_id=oid,
        intent_id="intent_unit_001",
        idempotency_key="idem_unit_001",
        strategy_id="unit_strat",
        execution_mode=ExecutionMode.BACKTEST,
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        order_type=order_type,
        time_in_force=TimeInForce.DAY,
        requested_quantity=qty,
        filled_quantity=0,
        remaining_quantity=qty,
        limit_price=limit_price,
        stop_price=stop_price,
        tick_size=Decimal("0.05"),
        lot_size=lot_size,
        status=OrderStatus.CREATED,
        created_at_utc=_utc(3, 46),
        earliest_executable_time_utc=_utc(3, 47),
        updated_at_utc=_utc(3, 46),
    )


def test_order_state_machine_lifecycle_partial_fill_and_expire() -> None:
    machine = OrderStateMachine(_sample_order(qty=100))
    opened = machine.accept(at_utc=_utc(3, 46))
    assert opened.status == OrderStatus.OPEN

    fid1 = compute_deterministic_fill_id(
        order_id=opened.order_id,
        fill_sequence=1,
        bar_open_time_utc=_utc(3, 47),
        fill_time_utc=_utc(3, 47),
    )
    partial = machine.apply_fill(
        FillRecord(
            fill_id=fid1,
            order_id=opened.order_id,
            intent_id=opened.intent_id,
            instrument_id=opened.instrument_id,
            side=OrderSide.BUY,
            quantity=40,
            reference_price=Decimal("1500.00"),
            execution_price=Decimal("1500.00"),
            slippage_per_share=Decimal("0"),
            gross_notional=Decimal("60000.00"),
            bar_open_time_utc=_utc(3, 47),
            bar_close_time_utc=_utc(3, 48),
            fill_time_utc=_utc(3, 47),
            visible_to_strategy_at_utc=_utc(3, 48),
            is_partial=True,
        )
    )
    assert partial.status == OrderStatus.PARTIALLY_FILLED
    assert partial.filled_quantity == 40
    assert partial.remaining_quantity == 60
    assert partial.average_fill_price == Decimal("1500.00")

    # Duplicate fill ID fails closed.
    with pytest.raises(OrderExecutionError, match="Duplicate fill_id"):
        machine.apply_fill(
            FillRecord(
                fill_id=fid1,
                order_id=opened.order_id,
                intent_id=opened.intent_id,
                instrument_id=opened.instrument_id,
                side=OrderSide.BUY,
                quantity=10,
                reference_price=Decimal("1500.00"),
                execution_price=Decimal("1500.00"),
                slippage_per_share=Decimal("0"),
                gross_notional=Decimal("15000.00"),
                bar_open_time_utc=_utc(3, 48),
                bar_close_time_utc=_utc(3, 49),
                fill_time_utc=_utc(3, 48),
                visible_to_strategy_at_utc=_utc(3, 49),
                is_partial=True,
            )
        )

    # Overfill fails closed.
    fid2 = compute_deterministic_fill_id(
        order_id=opened.order_id,
        fill_sequence=2,
        bar_open_time_utc=_utc(3, 48),
        fill_time_utc=_utc(3, 48),
    )
    with pytest.raises(OrderExecutionError, match="Overfill"):
        machine.apply_fill(
            FillRecord(
                fill_id=fid2,
                order_id=opened.order_id,
                intent_id=opened.intent_id,
                instrument_id=opened.instrument_id,
                side=OrderSide.BUY,
                quantity=61,
                reference_price=Decimal("1500.00"),
                execution_price=Decimal("1500.00"),
                slippage_per_share=Decimal("0"),
                gross_notional=Decimal("91500.00"),
                bar_open_time_utc=_utc(3, 48),
                bar_close_time_utc=_utc(3, 49),
                fill_time_utc=_utc(3, 48),
                visible_to_strategy_at_utc=_utc(3, 49),
                is_partial=False,
            )
        )

    # Expiration preserves prior partial fill and renders order terminal.
    expired = machine.expire(
        at_utc=_utc(10, 0),
        visible_at_utc=_utc(10, 0),
        reason="DAY_CLOSE",
    )
    assert expired.status == OrderStatus.EXPIRED
    assert expired.filled_quantity == 40
    assert expired.remaining_quantity == 60
    assert expired.average_fill_price == Decimal("1500.00")

    with pytest.raises(OrderExecutionError, match="Terminal order"):
        machine.cancel(at_utc=_utc(10, 1), visible_at_utc=_utc(10, 1), reason="LATE")
    with pytest.raises(OrderExecutionError, match="Terminal order"):
        machine.apply_fill(
            FillRecord(
                fill_id=fid2,
                order_id=opened.order_id,
                intent_id=opened.intent_id,
                instrument_id=opened.instrument_id,
                side=OrderSide.BUY,
                quantity=10,
                reference_price=Decimal("1500.00"),
                execution_price=Decimal("1500.00"),
                slippage_per_share=Decimal("0"),
                gross_notional=Decimal("15000.00"),
                bar_open_time_utc=_utc(10, 1),
                bar_close_time_utc=_utc(10, 2),
                fill_time_utc=_utc(10, 1),
                visible_to_strategy_at_utc=_utc(10, 2),
                is_partial=True,
            )
        )


def test_order_state_machine_rejects_pre_eligibility_fill_and_bad_lot() -> None:
    machine = OrderStateMachine(_sample_order(qty=15, lot_size=10))
    with pytest.raises(OrderExecutionError, match="divisible by lot_size"):
        machine.accept(at_utc=_utc(3, 46))

    valid_machine = OrderStateMachine(_sample_order(qty=20, lot_size=10))
    opened = valid_machine.accept(at_utc=_utc(3, 46))
    early_fid = compute_deterministic_fill_id(
        order_id=opened.order_id,
        fill_sequence=1,
        bar_open_time_utc=_utc(3, 46),
        fill_time_utc=_utc(3, 46, 30),
    )
    with pytest.raises(OrderExecutionError, match="precedes earliest_executable_time_utc"):
        valid_machine.apply_fill(
            FillRecord(
                fill_id=early_fid,
                order_id=opened.order_id,
                intent_id=opened.intent_id,
                instrument_id=opened.instrument_id,
                side=OrderSide.BUY,
                quantity=10,
                reference_price=Decimal("1500.00"),
                execution_price=Decimal("1500.00"),
                slippage_per_share=Decimal("0"),
                gross_notional=Decimal("15000.00"),
                bar_open_time_utc=_utc(3, 46),
                bar_close_time_utc=_utc(3, 47),
                fill_time_utc=_utc(3, 46, 30),
                visible_to_strategy_at_utc=_utc(3, 47),
                is_partial=True,
            )
        )


def test_simulator_rejects_live_atomicity_index_tick_lot_suspended_and_short_sell() -> None:
    reg = _make_equity_registry(with_suspension=False)
    sim = OhlcExecutionSimulator()

    # Non-BACKTEST mode blocked.
    with pytest.raises(OrderExecutionError, match="BACKTEST required"):
        sim.submit_intent(
            OrderIntent(
                intent_id="intent_live_001",
                idempotency_key="idem_live_001",
                signal_id="sig_live_001",
                strategy_id="s1",
                execution_mode=ExecutionMode.PAPER,
                event_time_utc=_utc(3, 46),
                processing_time_utc=_utc(3, 46),
                earliest_executable_time_utc=_utc(3, 47),
                legs=(
                    OrderIntentLeg(instrument_id="NSE_EQ_INFY", side=OrderSide.BUY, quantity=10),
                ),
                estimated_notional=Decimal("1000"),
                estimated_margin_required=Decimal("0"),
            ),
            registry=reg,
        )

    # Unsupported multi-leg atomicity blocked.
    with pytest.raises(OrderExecutionError, match="execution_atomicity"):
        sim.submit_intent(
            OrderIntent(
                intent_id="intent_atomic_001",
                idempotency_key="idem_atomic_001",
                signal_id="sig_atomic_001",
                strategy_id="s1",
                execution_mode=ExecutionMode.BACKTEST,
                event_time_utc=_utc(3, 46),
                processing_time_utc=_utc(3, 46),
                earliest_executable_time_utc=_utc(3, 47),
                execution_atomicity=ExecutionAtomicity.ATOMIC_OR_UNWIND,
                legs=(
                    OrderIntentLeg(instrument_id="NSE_EQ_INFY", side=OrderSide.BUY, quantity=10),
                ),
                estimated_notional=Decimal("1000"),
                estimated_margin_required=Decimal("0"),
            ),
            registry=reg,
        )

    # INDEX, lot mismatch, tick mismatch, short-sell produce REJECTED orders.
    idx_orders = sim.submit_intent(
        OrderIntent(
            intent_id="intent_idx_001",
            idempotency_key="idem_idx_001",
            signal_id="sig_idx_001",
            strategy_id="s1",
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=_utc(3, 46),
            processing_time_utc=_utc(3, 46),
            earliest_executable_time_utc=_utc(3, 47),
            legs=(
                OrderIntentLeg(instrument_id="NSE_IDX_NIFTY50", side=OrderSide.BUY, quantity=10),
                OrderIntentLeg(instrument_id="NSE_EQ_INFY", side=OrderSide.BUY, quantity=15),
                OrderIntentLeg(
                    instrument_id="NSE_EQ_INFY",
                    side=OrderSide.BUY,
                    quantity=10,
                    order_type=OrderType.LIMIT,
                    limit_price=Decimal("1500.03"),
                ),
                OrderIntentLeg(instrument_id="NSE_EQ_INFY", side=OrderSide.SELL, quantity=10),
            ),
            estimated_notional=Decimal("10000"),
            estimated_margin_required=Decimal("0"),
        ),
        registry=reg,
    )
    assert [o.status for o in idx_orders] == [OrderStatus.REJECTED] * 4
    assert "EQUITY_ONLY" in (idx_orders[0].rejection_reason or "")
    assert "LOT_SIZE_MISMATCH" in (idx_orders[1].rejection_reason or "")
    assert "LIMIT_TICK_MISALIGNED" in (idx_orders[2].rejection_reason or "")
    assert "SHORT_SELL_DISALLOWED" in (idx_orders[3].rejection_reason or "")

    # Temporarily suspended instrument rejected.
    susp_sim = OhlcExecutionSimulator()
    susp_orders = susp_sim.submit_intent(
        OrderIntent(
            intent_id="intent_susp_001",
            idempotency_key="idem_susp_001",
            signal_id="sig_susp_001",
            strategy_id="s1",
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=_utc(3, 46),
            processing_time_utc=_utc(3, 46),
            earliest_executable_time_utc=_utc(3, 47),
            legs=(OrderIntentLeg(instrument_id="NSE_EQ_INFY", side=OrderSide.BUY, quantity=10),),
            estimated_notional=Decimal("1000"),
            estimated_margin_required=Decimal("0"),
        ),
        registry=_make_equity_registry(with_suspension=True),
    )
    assert susp_orders[0].status == OrderStatus.REJECTED
    assert "TEMPORARILY_SUSPENDED" in (susp_orders[0].rejection_reason or "")


def test_decimal_slippage_models_and_tick_alignment() -> None:
    tick = Decimal("0.05")
    zero = ZeroSlippageModel()
    z_q = zero.apply(reference_price=Decimal("100.00"), side=OrderSide.BUY, tick_size=tick)
    assert z_q.execution_price == Decimal("100.00")
    assert z_q.slippage_per_share == Decimal("0")

    # 0.10% of 100.03 = +/-0.10003 rounded adversarially to 0.05 tick grid
    bps = FixedBpsSlippageModel(bps=Decimal("10"))
    buy_q = bps.apply(reference_price=Decimal("100.03"), side=OrderSide.BUY, tick_size=tick)
    sell_q = bps.apply(reference_price=Decimal("100.03"), side=OrderSide.SELL, tick_size=tick)
    # 100.03 * 1.001 = 100.13003 -> rounded UP to 0.05 grid => 100.15
    assert buy_q.execution_price == Decimal("100.15")
    # 100.03 * 0.999 = 99.92997 -> rounded DOWN to 0.05 grid => 99.90
    assert sell_q.execution_price == Decimal("99.90")

    # Limit bound cannot be breached by adverse slippage.
    lim_buy = bps.apply(
        reference_price=Decimal("100.00"),
        side=OrderSide.BUY,
        tick_size=tick,
        limit_price=Decimal("100.00"),
    )
    lim_sell = bps.apply(
        reference_price=Decimal("100.00"),
        side=OrderSide.SELL,
        tick_size=tick,
        limit_price=Decimal("100.00"),
    )
    assert lim_buy.execution_price == Decimal("100.00")
    assert lim_sell.execution_price == Decimal("100.00")

    ticks_model = TickBasedSlippageModel(ticks=2)
    assert ticks_model.apply(
        reference_price=Decimal("250.00"),
        side=OrderSide.BUY,
        tick_size=tick,
    ).execution_price == Decimal("250.10")
    assert ticks_model.apply(
        reference_price=Decimal("250.00"),
        side=OrderSide.SELL,
        tick_size=tick,
    ).execution_price == Decimal("249.90")


def test_bar_liquidity_allocator_shared_pool_prevents_double_counting() -> None:
    policy = LiquidityPolicy(max_volume_participation=Decimal("0.10"))
    allocator = BarLiquidityAllocator(policy)
    t0 = _utc(3, 47)

    # Bar volume 1000 -> shared max budget = 100 shares total.
    alloc1 = allocator.allocate(
        instrument_id="NSE_EQ_INFY",
        bar_open_time_utc=t0,
        bar_volume=1000,
        is_complete=True,
        desired_quantity=80,
        lot_size=1,
    )
    assert alloc1.allocated_quantity == 80
    assert alloc1.bar_budget_remaining == 20
    assert not alloc1.is_partial

    alloc2 = allocator.allocate(
        instrument_id="NSE_EQ_INFY",
        bar_open_time_utc=t0,
        bar_volume=1000,
        is_complete=True,
        desired_quantity=80,
        lot_size=1,
    )
    assert alloc2.allocated_quantity == 20
    assert alloc2.bar_budget_remaining == 0
    assert alloc2.is_partial
    assert alloc2.liquidity_constrained

    # Third competing order gets 0 shares on this bar.
    alloc3 = allocator.allocate(
        instrument_id="NSE_EQ_INFY",
        bar_open_time_utc=t0,
        bar_volume=1000,
        is_complete=True,
        desired_quantity=50,
    )
    assert alloc3.allocated_quantity == 0

    # Zero, None, or incomplete bars allow zero fills.
    for vol, comp in ((0, True), (None, True), (10_000, False)):
        zero_alloc = allocator.allocate(
            instrument_id="NSE_EQ_INFY",
            bar_open_time_utc=_utc(3, 48),
            bar_volume=vol,
            is_complete=comp,
            desired_quantity=10,
        )
        assert zero_alloc.allocated_quantity == 0
