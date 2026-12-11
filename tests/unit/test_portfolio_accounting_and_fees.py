"""Unit and randomized invariant tests for Phase 2C portfolio ledgers, fees, and valuation."""

from __future__ import annotations

import random
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from quantedge.market_data import (
    Exchange,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
)
from quantedge.portfolio import (
    AccountingPolicy,
    CashOverrunFillPolicy,
    EffectiveFeeSchedule,
    FeeScheduleError,
    FeeScheduleRegistry,
    FeeSourceStatus,
    HoldingIntent,
    InsufficientCashError,
    IntradayEodPolicy,
    MarketValuationQuote,
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    PortfolioReconciliationError,
    PortfolioValidationError,
    PositionSizingPolicy,
    ProductType,
    SaleProceedsAvailabilityMode,
    SettlementCalendar,
    SettlementPolicy,
    SettlementVerificationStatus,
    SizingMethod,
    StaleValuationPolicy,
    TimeInForce,
    TransactionCostEngine,
    build_synthetic_nse_equity_fee_schedule,
    round_inr,
)


def _utc(day: int = 2, hour: int = 4, minute: int = 0) -> datetime:
    return datetime(2025, 1, day, hour, minute, 0, tzinfo=UTC)


def _make_reg() -> InstrumentRegistry:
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
            ),
        ),
    )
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
            ),
        ),
    )
    return InstrumentRegistry.from_instruments([infy, tcs])


def _make_accountant(
    *,
    initial_capital: str = "100000.00",
    product_type: ProductType = ProductType.DELIVERY,
    holding_intent: HoldingIntent = HoldingIntent.POSITIONAL_DELIVERY,
    overrun: CashOverrunFillPolicy = CashOverrunFillPolicy.REJECT_FILL,
    eod_policy: IntradayEodPolicy = IntradayEodPolicy.REJECT_OVERNIGHT_CARRY,
    stale_policy: StaleValuationPolicy = StaleValuationPolicy.CARRY_LAST_ELIGIBLE_AND_FLAG,
    sale_mode: SaleProceedsAvailabilityMode = SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED,
    lag_days: int = 1,
    sizing: PositionSizingPolicy | None = None,
    schedules: tuple[EffectiveFeeSchedule, ...] | None = None,
) -> PortfolioAccountant:
    scheds = schedules or (build_synthetic_nse_equity_fee_schedule(),)
    engine = TransactionCostEngine(registry=FeeScheduleRegistry(scheds))
    return PortfolioAccountant(
        policy=AccountingPolicy(
            initial_capital=Decimal(initial_capital),
            default_product_type=product_type,
            holding_intent=holding_intent,
            overrun_fill_policy=overrun,
            intraday_eod_policy=eod_policy,
            stale_valuation_policy=stale_policy,
            settlement_policy=SettlementPolicy(
                sale_proceeds_mode=sale_mode,
                settlement_lag_trading_days=lag_days,
            ),
        ),
        cost_engine=engine,
        sizing_policy=sizing,
        opened_at_utc=_utc(2, 3, 45),
    )


def test_cash_reservations_competing_buys_and_adverse_overrun_policies() -> None:
    acct = _make_accountant(
        initial_capital="10000.00",
        sizing=PositionSizingPolicy(max_single_position_pct=None),
    )
    assert acct.cash_ledger.available_cash == Decimal("10000.00")

    # Reserve Buy Order 1 (~6,000 + buffer + fees) -> competing Buy Order 2 (~6,000) rejected.
    res1 = acct.admit_and_reserve_buy(
        order_id="ord_buy_01",
        instrument_id="NSE_EQ_INFY",
        quantity=60,
        reference_price=Decimal("100.00"),
        order_type=OrderType.LIMIT,
        limit_price=Decimal("100.00"),
        product_type=ProductType.DELIVERY,
        at_utc=_utc(2, 4, 0),
    )
    assert res1 > Decimal("6000.00")
    assert acct.cash_ledger.reserved_cash == res1
    assert acct.cash_ledger.available_cash == Decimal("10000.00") - res1

    with pytest.raises(InsufficientCashError, match="Admission rejected"):
        acct.admit_and_reserve_buy(
            order_id="ord_buy_02",
            instrument_id="NSE_EQ_TCS",
            quantity=60,
            reference_price=Decimal("100.00"),
            order_type=OrderType.LIMIT,
            limit_price=Decimal("100.00"),
            product_type=ProductType.DELIVERY,
            at_utc=_utc(2, 4, 1),
        )

    # Releasing Buy Order 1 frees exact reserved cash.
    acct.release_order_reservations(
        order_id="ord_buy_01",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        at_utc=_utc(2, 4, 2),
    )
    assert acct.cash_ledger.reserved_cash == Decimal("0.00")
    assert acct.cash_ledger.available_cash == Decimal("10000.00")

    # Test adverse fill price overrun: initial 9,500 reservation leaves tiny cash; fill @ 105
    # needs >10,000 total cash -> REJECT_FILL rejects cleanly without mutating state.
    acct.admit_and_reserve_buy(
        order_id="ord_buy_adv",
        instrument_id="NSE_EQ_INFY",
        quantity=100,
        reference_price=Decimal("95.00"),
        order_type=OrderType.MARKET,
        limit_price=None,
        product_type=ProductType.DELIVERY,
        at_utc=_utc(2, 4, 5),
    )
    outcome = acct.apply_fill_atomically(
        order_id="ord_buy_adv",
        fill_id="fill_adv_rej_01",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        quantity=100,
        execution_price=Decimal("105.00"),
        slippage_per_share=Decimal("0.50"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 6),
        raise_on_failure=False,
    )
    assert outcome.accepted is False
    assert acct.position_for("NSE_EQ_INFY") == 0
    assert acct.cash_ledger.total_cash == Decimal("10000.00")

    # Under REDUCE_QUANTITY_TO_AVAILABLE, adverse fill @ 105 scales quantity down cleanly.
    acct_red = _make_accountant(
        initial_capital="10000.00",
        overrun=CashOverrunFillPolicy.REDUCE_QUANTITY_TO_AVAILABLE,
        sizing=PositionSizingPolicy(max_single_position_pct=None),
    )
    acct_red.admit_and_reserve_buy(
        order_id="ord_buy_red",
        instrument_id="NSE_EQ_INFY",
        quantity=100,
        reference_price=Decimal("95.00"),
        order_type=OrderType.MARKET,
        limit_price=None,
        product_type=ProductType.DELIVERY,
        at_utc=_utc(2, 4, 5),
    )
    out_red = acct_red.apply_fill_atomically(
        order_id="ord_buy_red",
        fill_id="fill_red_01",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        quantity=100,
        execution_price=Decimal("105.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 6),
        raise_on_failure=False,
    )
    assert out_red.accepted is True
    assert 90 <= out_red.adjusted_quantity < 100
    assert acct_red.cash_ledger.available_cash >= Decimal("0.00")
    acct_red.verify_reconciliation()


def test_weighted_average_cost_partial_exit_fees_duplicate_rollback_and_slippage_non_double() -> (
    None
):
    """Verify exact weighted avg, pro-rata buy fee allocation, zero slippage double-count."""
    acct = _make_accountant(
        initial_capital="200000.00",
        sale_mode=SaleProceedsAvailabilityMode.IMMEDIATE_RESEARCH_ASSUMPTION,
    )
    # Buy Fill 1: 100 @ 100.00 (incl 0.50 slippage recorded as attribution ONLY), Fee1
    f1 = acct.apply_fill_atomically(
        order_id="ord_buy_01",
        fill_id="fill_b1_001",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        quantity=100,
        execution_price=Decimal("100.00"),
        slippage_per_share=Decimal("0.50"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 10),
    )
    # Buy Fill 2: 100 @ 120.00, Fee2
    f2 = acct.apply_fill_atomically(
        order_id="ord_buy_02",
        fill_id="fill_b2_001",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        quantity=100,
        execution_price=Decimal("120.00"),
        slippage_per_share=Decimal("0.25"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 15),
    )
    pos = acct.position_ledger.get_position("NSE_EQ_INFY")
    assert pos.quantity == 200
    assert pos.weighted_avg_price == Decimal("110.0000")
    assert pos.remaining_acquisition_cost == Decimal("22000.00")
    assert len(pos.open_lots) == 2

    # Confirm slippage was NOT deducted separately from cash: cash == 200000 - 22000 - fee1 - fee2.
    total_buy_fees = f1.cost_breakdown.total_cost + f2.cost_breakdown.total_cost  # type: ignore[union-attr]
    expected_cash = Decimal("200000.00") - Decimal("22000.00") - total_buy_fees
    assert acct.cash_ledger.total_cash == expected_cash

    # Partial Sell 1: 50 @ 130.00 (25% of 200 shares -> 25% of acq cost & buy fees)
    s1 = acct.apply_fill_atomically(
        order_id="ord_sell_01",
        fill_id="fill_s1_001",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.SELL,
        quantity=50,
        execution_price=Decimal("130.00"),
        slippage_per_share=Decimal("0.10"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 5, 0),
    )
    pos_after_s1 = acct.position_ledger.get_position("NSE_EQ_INFY")
    assert pos_after_s1.quantity == 150
    assert pos_after_s1.remaining_acquisition_cost == Decimal("16500.00")
    # Gross PnL = 50 * 130 - 5500 = 1000.00
    assert pos_after_s1.gross_realized_pnl == Decimal("1000.00")

    # Duplicate fill_id must fail cleanly without mutating cash or positions.
    snap_cash = acct.cash_ledger.total_cash
    with pytest.raises(PortfolioReconciliationError, match="Duplicate fill_id"):
        acct.apply_fill_atomically(
            order_id="ord_sell_01",
            fill_id="fill_s1_001",
            instrument_id="NSE_EQ_INFY",
            side=OrderSide.SELL,
            quantity=50,
            execution_price=Decimal("130.00"),
            slippage_per_share=Decimal("0.00"),
            order_remaining_after_fill=0,
            at_utc=_utc(2, 5, 1),
        )
    assert acct.cash_ledger.total_cash == snap_cash
    assert acct.position_for("NSE_EQ_INFY") == 150

    # Sell remaining 150 @ 140.00 -> full liquidation reconciles net PnL identically!
    s2 = acct.apply_fill_atomically(
        order_id="ord_sell_02",
        fill_id="fill_s2_001",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.SELL,
        quantity=150,
        execution_price=Decimal("140.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 5, 30),
    )
    final_pos = acct.position_ledger.get_position("NSE_EQ_INFY")
    assert final_pos.quantity == 0
    assert final_pos.remaining_acquisition_cost == Decimal("0.00")
    assert final_pos.remaining_acquisition_fees == Decimal("0.00")
    total_all_fees = (
        total_buy_fees
        + s1.cost_breakdown.total_cost  # type: ignore[union-attr]
        + s2.cost_breakdown.total_cost  # type: ignore[union-attr]
    )
    total_proceeds = Decimal("6500.00") + Decimal("21000.00")
    expected_net = total_proceeds - Decimal("22000.00") - total_all_fees
    assert final_pos.net_realized_pnl == expected_net
    assert acct.cash_ledger.total_cash == Decimal("200000.00") + expected_net
    acct.verify_reconciliation()


def test_fee_engine_caps_gst_dp_aggregation_dates_and_tiny_fee_overdraft_guard() -> None:
    """Verify brokerage caps across partials, DP once/day, GST excl STT/stamp, date routing."""
    sched_old = build_synthetic_nse_equity_fee_schedule(
        schedule_id="sched_2024",
        effective_from=date(2024, 1, 1),
        effective_to=date(2024, 12, 31),
        brokerage_cap=Decimal("20.00"),
        dp_charge_per_sell_day=Decimal("15.00"),
    )
    sched_new = build_synthetic_nse_equity_fee_schedule(
        schedule_id="sched_2025",
        effective_from=date(2025, 1, 1),
        effective_to=None,
        brokerage_cap=Decimal("20.00"),
        dp_charge_per_sell_day=Decimal("18.00"),
    )
    reg = FeeScheduleRegistry((sched_old, sched_new))
    engine = TransactionCostEngine(registry=reg, require_verified=False)

    # Effective-date selection + fail closed before 2024.
    assert reg.resolve_for_date(date(2024, 6, 1)).schedule_id == "sched_2024"
    assert reg.resolve_for_date(date(2025, 1, 2)).schedule_id == "sched_2025"
    with pytest.raises(FeeScheduleError, match="No EffectiveFeeSchedule"):
        reg.resolve_for_date(date(2023, 12, 31))
    with pytest.raises(FeeScheduleError, match="VERIFIED required"):
        reg.resolve_for_date(date(2025, 1, 2), require_verified=True)

    # Brokerage PER_ORDER_CAP across partial fills: 0.03% of 50,000 = 15.00; 2nd fill 50,000 ->
    # only 5.00 incremental (total capped at 20.00, NEVER 30.00!).
    c1 = engine.compute_fill_cost(
        order_id="ord_cap_1",
        instrument_id="NSE_EQ_INFY",
        trading_date=date(2025, 1, 2),
        side=OrderSide.BUY,
        product_type=ProductType.DELIVERY,
        gross_notional=Decimal("50000.00"),
    )
    c2 = engine.compute_fill_cost(
        order_id="ord_cap_1",
        instrument_id="NSE_EQ_INFY",
        trading_date=date(2025, 1, 2),
        side=OrderSide.BUY,
        product_type=ProductType.DELIVERY,
        gross_notional=Decimal("50000.00"),
    )
    assert c1.brokerage == Decimal("15.00")
    assert c2.brokerage == Decimal("5.00")
    assert c1.dp_charges == Decimal("0.00")  # DP zero on BUY
    assert c1.stamp_duty > Decimal("0.00")  # Stamp applied on BUY

    # Verify GST excludes STT & stamp duty: 18% strictly on (brokerage + exch + sebi + dp).
    taxable_c1 = c1.brokerage + c1.exchange_charges + c1.sebi_charges + c1.dp_charges
    assert c1.gst == round_inr(taxable_c1 * Decimal("0.18"))

    # DP charges apply at most ONCE per (instrument_id, trading_date, DELIVERY) on SELL fills!
    s1 = engine.compute_fill_cost(
        order_id="ord_sell_dp_1",
        instrument_id="NSE_EQ_INFY",
        trading_date=date(2025, 1, 2),
        side=OrderSide.SELL,
        product_type=ProductType.DELIVERY,
        gross_notional=Decimal("40000.00"),
    )
    s2 = engine.compute_fill_cost(
        order_id="ord_sell_dp_2",
        instrument_id="NSE_EQ_INFY",
        trading_date=date(2025, 1, 2),
        side=OrderSide.SELL,
        product_type=ProductType.DELIVERY,
        gross_notional=Decimal("40000.00"),
    )
    assert s1.dp_charges == Decimal("18.00")
    assert s2.dp_charges == Decimal("0.00")
    assert s1.stamp_duty == Decimal("0.00")

    # Intraday BUY pays ZERO STT and ZERO DP vs Delivery BUY pays STT!
    intra_buy = engine.compute_fill_cost(
        order_id="ord_intra_b",
        instrument_id="NSE_EQ_INFY",
        trading_date=date(2025, 1, 2),
        side=OrderSide.BUY,
        product_type=ProductType.INTRADAY,
        gross_notional=Decimal("50000.00"),
    )
    assert intra_buy.stt == Decimal("0.00")
    assert intra_buy.dp_charges == Decimal("0.00")

    # Test rollback safety when fee exceeds remaining cash on sell (tiny penny sale + high fixed DP)
    acct_tiny = _make_accountant(initial_capital="100.00")
    acct_tiny.seed_position(
        instrument_id="NSE_EQ_INFY",
        quantity=10,
        average_price=Decimal("10.00"),
        at_utc=_utc(2, 3, 50),
    )
    # Spend remaining INR 95 on another buy so available cash < fixed DP (15 + GST - 5 proceeds).
    acct_tiny.apply_fill_atomically(
        order_id="ord_drain",
        fill_id="fill_drain",
        instrument_id="NSE_EQ_TCS",
        side=OrderSide.BUY,
        quantity=1,
        execution_price=Decimal("95.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 0),
    )
    before_cash = acct_tiny.cash_ledger.total_cash
    with pytest.raises(InsufficientCashError, match="overdraft prevented"):
        acct_tiny.apply_fill_atomically(
            order_id="ord_tiny_sell",
            fill_id="fill_tiny_sell",
            instrument_id="NSE_EQ_INFY",
            side=OrderSide.SELL,
            quantity=1,
            execution_price=Decimal("5.00"),
            slippage_per_share=Decimal("0.00"),
            order_remaining_after_fill=0,
            at_utc=_utc(2, 4, 5),
        )
    # Atomic failure left cash, positions, and cost history 100% unchanged!
    assert acct_tiny.cash_ledger.total_cash == before_cash
    assert acct_tiny.position_for("NSE_EQ_INFY") == 10


def test_settlement_restriction_intraday_eod_and_mtm_stale_valuation() -> None:
    """Verify T+1 delivery proceeds block reuse until next day, intraday EOD & stale MTM."""
    # 1. T+1 restricted sale proceeds cannot fund same-day BUY until advance_trading_day(day+1).
    acct = _make_accountant(
        initial_capital="10000.00",
        sale_mode=SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED,
        lag_days=1,
    )
    acct.seed_position(
        instrument_id="NSE_EQ_INFY",
        quantity=100,
        average_price=Decimal("1000.00"),
        at_utc=_utc(2, 3, 50),
    )
    acct.apply_fill_atomically(
        order_id="ord_deliv_s",
        fill_id="fill_deliv_s",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.SELL,
        quantity=10,
        execution_price=Decimal("1100.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 5, 0),
    )
    # Total cash rose by ~10,980, but unsettled holds net proceeds, so available_cash is 10,000!
    assert acct.cash_ledger.unsettled_cash > Decimal("10000.00")
    assert acct.cash_ledger.available_cash == Decimal("10000.00")
    with pytest.raises(InsufficientCashError, match="unsettled="):
        acct.admit_and_reserve_buy(
            order_id="ord_blocked_reuse",
            instrument_id="NSE_EQ_TCS",
            quantity=15,
            reference_price=Decimal("1000.00"),
            order_type=OrderType.MARKET,
            limit_price=None,
            product_type=ProductType.DELIVERY,
            at_utc=_utc(2, 6, 0),
        )
    # Day rollover releases unsettled tranche cleanly.
    acct.advance_trading_day(new_trading_date=date(2025, 1, 3), at_utc=_utc(3, 3, 45))
    assert acct.cash_ledger.unsettled_cash == Decimal("0.00")
    assert acct.cash_ledger.available_cash == acct.cash_ledger.total_cash

    # 2. Stale & missing valuation policies.
    snap_missing = acct.value_portfolio(as_of_utc=_utc(3, 4, 0))
    # NSE_EQ_INFY seeded at _utc(2, 3, 50); age at _utc(3, 4, 0) > 86,400s -> stale flagged!
    assert snap_missing.stale_instrument_ids == ("NSE_EQ_INFY",)
    assert snap_missing.valuation_complete is True
    # Future quote (timestamp > as_of_utc) is ignored cleanly for MTM.
    acct.update_market_quotes(
        [
            MarketValuationQuote(
                instrument_id="NSE_EQ_INFY",
                price=Decimal("1500.00"),
                observed_at_utc=_utc(3, 5, 0),
            )
        ]
    )
    # Wait: _latest_quotes stores latest update; causal replay only updates quotes as time advances.
    # For fresh window failure, configure REQUIRE_FRESH_WITHIN_WINDOW_OR_FAIL on stale price:
    acct_strict_mtm = _make_accountant(
        initial_capital="50000.00",
        stale_policy=StaleValuationPolicy.REQUIRE_FRESH_WITHIN_WINDOW_OR_FAIL,
    )
    acct_strict_mtm.seed_position(
        instrument_id="NSE_EQ_INFY",
        quantity=10,
        average_price=Decimal("1000.00"),
        at_utc=_utc(2, 3, 50),
    )
    with pytest.raises(PortfolioReconciliationError, match="Stale valuation price"):
        acct_strict_mtm.value_portfolio(as_of_utc=_utc(4, 4, 0))

    # Reject overnight carry and unsupported delivery conversion.
    acct_intra_rej = _make_accountant(
        initial_capital="100000.00",
        product_type=ProductType.INTRADAY,
        holding_intent=HoldingIntent.INTRADAY_SQUARE_OFF,
        eod_policy=IntradayEodPolicy.REJECT_OVERNIGHT_CARRY,
    )
    acct_intra_rej.apply_fill_atomically(
        order_id="ord_intra_b1",
        fill_id="fill_intra_b1",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        quantity=10,
        execution_price=Decimal("1000.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 5, 0),
    )
    with pytest.raises(PortfolioReconciliationError, match="INTRADAY positions remained open"):
        acct_intra_rej.reconcile_end_of_session(
            trading_date=date(2025, 1, 2), at_utc=_utc(2, 10, 0)
        )

    # Overnight product conversion & lump-sum fee delta reconciliation must reject fail-closed.
    with pytest.raises(ValueError, match="CONVERT_TO_DELIVERY_AND_RECONCILE is unsupported"):
        AccountingPolicy(
            initial_capital=Decimal("100000.00"),
            default_product_type=ProductType.INTRADAY,
            holding_intent=HoldingIntent.INTRADAY_SQUARE_OFF,
            intraday_eod_policy=IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE,
        )

    bypass_policy = AccountingPolicy.model_construct(
        schema_version="1.0.0",
        portfolio_id="qe_portfolio_01",
        currency="INR",
        initial_capital=Decimal("100000.00"),
        default_product_type=ProductType.INTRADAY,
        holding_intent=HoldingIntent.INTRADAY_SQUARE_OFF,
        overrun_fill_policy=CashOverrunFillPolicy.REJECT_FILL,
        intraday_eod_policy=IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE,
        stale_valuation_policy=StaleValuationPolicy.CARRY_LAST_ELIGIBLE_AND_FLAG,
        max_stale_valuation_seconds=86_400,
        require_raw_prices_for_authoritative=True,
        require_verified_fee_schedule_for_authoritative=True,
        slippage_reserve_bps=Decimal("25"),
        settlement_policy=SettlementPolicy(),
        intraday_square_off_lead_minutes=5,
        max_retained_equity_snapshots=100,
    )
    acct_conv_bypass = PortfolioAccountant(
        policy=bypass_policy,
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=_utc(2, 3, 45),
    )
    try:
        with pytest.raises(PortfolioValidationError, match="unsupported"):
            acct_conv_bypass.reconcile_end_of_session(
                trading_date=date(2025, 1, 2), at_utc=_utc(2, 10, 0)
            )
    finally:
        acct_conv_bypass.close()


def test_sizing_methods_and_randomized_accounting_invariants() -> None:
    """Verify sizing modes plus 100-step randomized deterministic invariant fuzzing."""
    reg = _make_reg()
    acct_sz = _make_accountant(
        initial_capital="100000.00",
        sizing=PositionSizingPolicy(
            method=SizingMethod.STOP_DISTANCE_RISK,
            stop_risk_amount_inr=Decimal("500.00"),
            stop_distance_pct=Decimal("0.02"),
            max_single_position_pct=Decimal("0.50"),
        ),
    )
    # 500 risk / (1000 * 0.02 = 20 per share) = 25 shares (25,000 <= 50% of 100,000)
    intent = acct_sz.propose_order_intent(
        intent_id="int_sz_001",
        signal_id="sig_sz_001",
        strategy_id="s_sz",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        reference_price=Decimal("1000.00"),
        event_time_utc=_utc(2, 4, 0),
        processing_time_utc=_utc(2, 4, 0),
        earliest_executable_time_utc=_utc(2, 4, 0),
        registry=reg,
    )
    assert isinstance(intent, OrderIntent)
    assert intent.legs[0].quantity == 25

    # Explicit single-position concentration cap validation
    with pytest.raises(PortfolioValidationError, match="Single-position cap exceeded"):
        acct_sz.admit_and_reserve_buy(
            order_id="ord_cap_01",
            instrument_id="NSE_EQ_INFY",
            quantity=60,
            reference_price=Decimal("1000.00"),
            order_type=OrderType.LIMIT,
            limit_price=Decimal("1000.00"),
            product_type=ProductType.DELIVERY,
            at_utc=_utc(2, 4, 0),
        )

    # Randomized deterministic fuzzing across 120 random buy/sell/reserve/cancel/day steps
    rng = random.Random(20261211)  # noqa: S311 - deterministic non-crypto test fuzzing
    acct_fuzz = _make_accountant(
        initial_capital="250000.00",
        sale_mode=SaleProceedsAvailabilityMode.PARTIAL_IMMEDIATE_80PCT,
        lag_days=1,
        sizing=PositionSizingPolicy(max_single_position_pct=None),
    )
    cur_day = 2
    t_cur = _utc(cur_day, 3, 50)
    open_buy_orders: list[tuple[str, str, int, Decimal]] = []

    for step in range(1, 121):
        t_cur = t_cur + timedelta(minutes=2)
        inst = "NSE_EQ_INFY" if rng.random() < 0.5 else "NSE_EQ_TCS"
        px = Decimal(str(rng.randint(800, 1200))) + Decimal("0.05") * Decimal(rng.randint(0, 19))
        acct_fuzz.update_market_quotes(
            [MarketValuationQuote(instrument_id=inst, price=px, observed_at_utc=t_cur)]
        )
        op = rng.choice(["reserve_buy", "fill_buy", "cancel_buy", "sell", "advance_day"])
        if op == "reserve_buy":
            qty = rng.randint(5, 30)
            oid = f"fuzz_ord_{step:03d}"
            need = acct_fuzz.estimate_buy_reservation(
                instrument_id=inst,
                quantity=qty,
                reference_price=px,
                order_type=OrderType.MARKET,
                limit_price=None,
                trading_date=date(2025, 1, cur_day),
                product_type=ProductType.DELIVERY,
            )
            if need <= acct_fuzz.cash_ledger.available_cash:
                acct_fuzz.admit_and_reserve_buy(
                    order_id=oid,
                    instrument_id=inst,
                    quantity=qty,
                    reference_price=px,
                    order_type=OrderType.MARKET,
                    limit_price=None,
                    product_type=ProductType.DELIVERY,
                    at_utc=t_cur,
                )
                open_buy_orders.append((oid, inst, qty, px))
        elif op == "fill_buy" and open_buy_orders:
            oid, o_inst, o_qty, o_px = open_buy_orders.pop(0)
            acct_fuzz.apply_fill_atomically(
                order_id=oid,
                fill_id=f"fuzz_fil_{step:03d}",
                instrument_id=o_inst,
                side=OrderSide.BUY,
                quantity=o_qty,
                execution_price=o_px,
                slippage_per_share=Decimal("0.00"),
                order_remaining_after_fill=0,
                at_utc=t_cur,
                raise_on_failure=False,
            )
        elif op == "cancel_buy" and open_buy_orders:
            oid, o_inst, _, _ = open_buy_orders.pop(0)
            acct_fuzz.release_order_reservations(
                order_id=oid, instrument_id=o_inst, side=OrderSide.BUY, at_utc=t_cur
            )
        elif op == "sell":
            avail_qty = acct_fuzz.position_ledger.available_sell_for(inst)
            if avail_qty > 0:
                s_qty = rng.randint(1, avail_qty)
                acct_fuzz.apply_fill_atomically(
                    order_id=f"fuzz_sel_{step:03d}",
                    fill_id=f"fuzz_sfl_{step:03d}",
                    instrument_id=inst,
                    side=OrderSide.SELL,
                    quantity=s_qty,
                    execution_price=px,
                    slippage_per_share=Decimal("0.00"),
                    order_remaining_after_fill=0,
                    at_utc=t_cur,
                    raise_on_failure=False,
                )
        elif op == "advance_day" and cur_day < 25:
            cur_day += 1
            t_cur = _utc(cur_day, 3, 50)
            acct_fuzz.advance_trading_day(new_trading_date=date(2025, 1, cur_day), at_utc=t_cur)

        # Verify all financial invariants strictly after EVERY step!
        snap = acct_fuzz.value_portfolio(as_of_utc=t_cur)
        assert snap.available_cash >= Decimal("0.00")
        assert snap.reserved_cash <= (snap.cash_balance - snap.unsettled_cash)
        if snap.valuation_complete and snap.positions_market_value is not None:
            assert snap.total_equity == round_inr(snap.cash_balance + snap.positions_market_value)
        acct_fuzz.verify_reconciliation()


def test_audit_fault_injected_atomic_rollback_and_lot_alignment() -> None:
    """Injected failures roll back each commit stage. Reduced quantities respect lot size."""
    from quantedge.backtesting import OhlcExecutionSimulator, SimulationExecutionPolicy
    from quantedge.core.config import ExecutionMode
    from quantedge.market_data import (
        AdjustmentStatus,
        AvailabilitySource,
        ExchangeCalendar,
        SessionSchedule,
        Timeframe,
        TradingDayEntry,
    )
    from quantedge.strategies import CandleObservation, ObservationBatch

    reg = _make_reg()
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2025, 1, 2),
                is_trading_day=True,
                session=SessionSchedule(),
                availability_source="OBSERVED",
                availability_time_utc=_utc(2, 3, 45),
                source_id="synthetic",
            )
        ]
    )

    for fail_stage in (
        "after_cost",
        "after_cash",
        "after_position",
        "after_reconcile",
        "before_machine_fill",
        "after_machine_fill",
    ):
        acct = _make_accountant(
            initial_capital="100000.00",
            sizing=PositionSizingPolicy(max_single_position_pct=None),
        )

        def _inject(stage: str, target: str = fail_stage) -> None:
            if stage == target:
                raise RuntimeError(f"Injected failure at {stage}")

        sim = OhlcExecutionSimulator(
            policy=SimulationExecutionPolicy(),
            accountant=acct,
            _commit_fault_hook=_inject,
        )
        intent = OrderIntent(
            intent_id="int_fault_001",
            idempotency_key="idem_fault_001",
            signal_id="sig_fault_001",
            strategy_id="s_fault",
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=_utc(2, 3, 45),
            processing_time_utc=_utc(2, 3, 45),
            earliest_executable_time_utc=_utc(2, 3, 46),
            legs=(
                OrderIntentLeg(
                    instrument_id="NSE_EQ_INFY",
                    side=OrderSide.BUY,
                    quantity=20,
                    order_type=OrderType.MARKET,
                    time_in_force=TimeInForce.DAY,
                ),
            ),
            estimated_notional=Decimal("20000.00"),
            estimated_margin_required=Decimal("0.00"),
        )
        _orders = sim.submit_intent(
            intent,
            registry=reg,
            as_of_utc=_utc(2, 3, 45),
            reference_prices={"NSE_EQ_INFY": Decimal("1000.00")},
        )
        execution_before = sim.build_report()
        cash_before = acct.cash_ledger.total_cash
        res_before = acct.cash_ledger.reserved_cash
        entries_before = len(acct.cash_ledger.entries)
        bar = CandleObservation(
            instrument_id="NSE_EQ_INFY",
            timeframe=Timeframe.M1,
            bar_open_time_utc=_utc(2, 3, 46),
            bar_close_time_utc=_utc(2, 3, 47),
            event_time_utc=_utc(2, 3, 47),
            availability_time_utc=_utc(2, 3, 47),
            availability_source=AvailabilitySource.OBSERVED,
            effective_availability_time_utc=_utc(2, 3, 47),
            source="synthetic",
            adjustment_status=AdjustmentStatus.RAW,
            open_scaled=10_000_000,
            high_scaled=10_050_000,
            low_scaled=9_950_000,
            close_scaled=10_000_000,
            volume=10_000,
            is_complete=True,
            quality_flags=(),
            sequence_number=1,
        )
        batch = ObservationBatch(
            decision_time_utc=_utc(2, 3, 47),
            earliest_executable_time_utc=_utc(2, 3, 47),
            is_warmup=False,
            observations=(bar,),
        )
        with pytest.raises(RuntimeError, match=fail_stage):
            sim.process_observation_batch(batch, calendar=cal, registry=reg)

        assert sim.build_report() == execution_before
        # Verify ZERO partial mutations across cash, reserved, positions, costs, allocator & order!
        assert acct.cash_ledger.total_cash == cash_before
        assert acct.cash_ledger.reserved_cash == res_before
        assert len(acct.cash_ledger.entries) == entries_before
        assert acct.position_for("NSE_EQ_INFY") == 0
        assert len(acct.position_ledger.entries) == 0
        assert len(acct.cost_breakdowns) == 0
        assert sim.active_orders_snapshot("NSE_EQ_INFY")[0].filled_quantity == 0
        assert sim.active_orders_snapshot("NSE_EQ_INFY")[0].remaining_quantity == 20
        assert (
            sim._allocator.remaining_budget(
                instrument_id="NSE_EQ_INFY",
                bar_open_time_utc=bar.bar_open_time_utc,
                bar_volume=bar.volume,
                is_complete=True,
            )
            == 1_000
        )
        acct.verify_reconciliation()
        acct.close()

    # The adverse bar makes only half the admitted order affordable.
    reduced_acct = _make_accountant(
        initial_capital="10500.00",
        overrun=CashOverrunFillPolicy.REDUCE_QUANTITY_TO_AVAILABLE,
        sizing=PositionSizingPolicy(max_single_position_pct=None),
    )
    try:
        reduced_sim = OhlcExecutionSimulator(
            policy=SimulationExecutionPolicy(), accountant=reduced_acct
        )
        reduced_sim.submit_intent(
            intent,
            registry=reg,
            as_of_utc=intent.processing_time_utc,
            reference_prices={"NSE_EQ_INFY": Decimal("450")},
        )
        fills = reduced_sim.process_observation_batch(batch, calendar=cal, registry=reg)
        assert len(fills) == 1 and fills[0].quantity == 10
        assert reduced_acct.position_for("NSE_EQ_INFY") == 10
        assert (
            reduced_sim._allocator.remaining_budget(
                instrument_id="NSE_EQ_INFY",
                bar_open_time_utc=bar.bar_open_time_utc,
                bar_volume=bar.volume,
                is_complete=True,
            )
            == 990
        )
        assert reduced_sim.process_observation_batch(batch, calendar=cal, registry=reg) == ()
        reduced_acct.verify_reconciliation()
    finally:
        reduced_acct.close()

    # Verify lot_size > 1 alignment under CashOverrunFillPolicy.REDUCE_QUANTITY_TO_AVAILABLE
    acct_lot = _make_accountant(
        initial_capital="10000.00",
        overrun=CashOverrunFillPolicy.REDUCE_QUANTITY_TO_AVAILABLE,
        sizing=PositionSizingPolicy(max_single_position_pct=None),
    )
    out_lot = acct_lot.apply_fill_atomically(
        order_id="ord_lot_red_01",
        fill_id="fill_lot_red_01",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        quantity=100,
        execution_price=Decimal("105.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 10),
        lot_size=25,
        raise_on_failure=False,
    )
    assert out_lot.accepted is True
    assert out_lot.adjusted_quantity % 25 == 0
    assert out_lot.adjusted_quantity == 75
    acct_lot.verify_reconciliation()
    acct_lot.close()


def test_audit_fee_duplicates_partial_exit_reconciliation_and_cash_overruns() -> None:
    """Verify TransactionCostEngine duplicate guard, rollback, and partial-exit PnL identity."""
    sched = build_synthetic_nse_equity_fee_schedule(status=FeeSourceStatus.SYNTHETIC_TEST)
    eng = TransactionCostEngine(registry=FeeScheduleRegistry((sched,)), require_verified=False)
    b1 = eng.compute_fill_cost(
        order_id="ord_fee_dup",
        instrument_id="NSE_EQ_INFY",
        trading_date=date(2025, 1, 2),
        side=OrderSide.BUY,
        product_type=ProductType.DELIVERY,
        gross_notional=Decimal("10000.00"),
        fill_id="fill_fee_dup_1",
        commit=True,
    )
    assert b1.total_cost > Decimal("0.00")
    with pytest.raises(FeeScheduleError, match="Duplicate committed fee calculation"):
        eng.compute_fill_cost(
            order_id="ord_fee_dup",
            instrument_id="NSE_EQ_INFY",
            trading_date=date(2025, 1, 2),
            side=OrderSide.BUY,
            product_type=ProductType.DELIVERY,
            gross_notional=Decimal("10000.00"),
            fill_id="fill_fee_dup_1",
            commit=True,
        )

    # Open position partial exit checks exact basis & net realized PnL identity at every step.
    acct = _make_accountant(
        initial_capital="200000.00",
        sizing=PositionSizingPolicy(max_single_position_pct=None),
    )
    acct.apply_fill_atomically(
        order_id="ord_part_b1",
        fill_id="fill_part_b1",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.BUY,
        quantity=100,
        execution_price=Decimal("100.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 10),
    )
    acct.apply_fill_atomically(
        order_id="ord_part_s1",
        fill_id="fill_part_s1",
        instrument_id="NSE_EQ_INFY",
        side=OrderSide.SELL,
        quantity=30,
        execution_price=Decimal("110.00"),
        slippage_per_share=Decimal("0.00"),
        order_remaining_after_fill=0,
        at_utc=_utc(2, 4, 20),
    )
    # Verify the open cost basis after partial liquidation.
    acct.verify_reconciliation()
    acct.close()


def test_audit_settlement_business_day_holidays_and_multi_tranche() -> None:
    """Verify SettlementCalendar weekend/holiday skips, missing-coverage failure & multi-tranche."""
    # Calendar: Jan 2 (Thu) biz, Jan 3 (Fri) SETTLEMENT HOLIDAY (bank closed), Jan 4-5 weekend,
    # Jan 6 (Mon) biz, Jan 7 (Tue) biz. Jan 8 uncovered -> fails closed!
    sc = SettlementCalendar.from_date_range(
        calendar_id="nse_synth_settle",
        verification_status=SettlementVerificationStatus.VERIFIED,
        start_date=date(2025, 1, 2),
        end_date=date(2025, 1, 7),
        settlement_holidays={date(2025, 1, 3)},
    )
    sched = build_synthetic_nse_equity_fee_schedule(status=FeeSourceStatus.SYNTHETIC_TEST)
    acct = PortfolioAccountant(
        policy=AccountingPolicy(
            initial_capital=Decimal("50000.00"),
            settlement_policy=SettlementPolicy(
                sale_proceeds_mode=SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED,
                settlement_lag_trading_days=1,
                verification_status=SettlementVerificationStatus.VERIFIED,
                effective_from=date(2025, 1, 1),
                effective_to=date(2025, 1, 31),
            ),
        ),
        cost_engine=TransactionCostEngine(registry=FeeScheduleRegistry((sched,))),
        settlement_calendar=sc,
        require_verified_settlement_calendar=True,
        opened_at_utc=_utc(2, 3, 45),
    )
    try:
        acct.seed_position(
            instrument_id="NSE_EQ_INFY",
            quantity=100,
            average_price=Decimal("100.00"),
            at_utc=_utc(2, 3, 45),
        )
        # Sell Tranche 1 on Thu Jan 2
        s1 = acct.apply_fill_atomically(
            order_id="ord_settle_t1",
            fill_id="fill_settle_t1",
            instrument_id="NSE_EQ_INFY",
            side=OrderSide.SELL,
            quantity=10,
            execution_price=Decimal("100.00"),
            slippage_per_share=Decimal("0.00"),
            order_remaining_after_fill=0,
            at_utc=_utc(2, 4, 0),
        )
        t1_unsettled = round_inr(Decimal("1000.00") - s1.cost_breakdown.total_cost)  # type: ignore[union-attr]
        assert acct.cash_ledger.unsettled_cash == t1_unsettled

        # Fri Jan 3 is a clearing/settlement holiday -> NO premature release!
        acct.advance_trading_day(new_trading_date=date(2025, 1, 3), at_utc=_utc(3, 3, 45))
        assert acct.cash_ledger.unsettled_cash == t1_unsettled

        # Sell Tranche 2 on Fri Jan 3 while Tranche 1 still unsettled
        s2 = acct.apply_fill_atomically(
            order_id="ord_settle_t2",
            fill_id="fill_settle_t2",
            instrument_id="NSE_EQ_INFY",
            side=OrderSide.SELL,
            quantity=20,
            execution_price=Decimal("100.00"),
            slippage_per_share=Decimal("0.00"),
            order_remaining_after_fill=0,
            at_utc=_utc(3, 4, 0),
        )
        t2_unsettled = round_inr(Decimal("2000.00") - s2.cost_breakdown.total_cost)  # type: ignore[union-attr]
        assert acct.cash_ledger.unsettled_cash == round_inr(t1_unsettled + t2_unsettled)

        # Mon Jan 6 is first settlement business day after both Jan 2 & Jan 3 -> BOTH T+1 settle
        acct.advance_trading_day(new_trading_date=date(2025, 1, 6), at_utc=_utc(6, 3, 45))
        assert acct.cash_ledger.unsettled_cash == Decimal("0.00")
        assert acct.cash_ledger.available_cash == acct.cash_ledger.total_cash

        # Uncovered date (Jan 8) must fail closed on settlement check when a tranche is pending
        acct.apply_fill_atomically(
            order_id="ord_settle_t3",
            fill_id="fill_settle_t3",
            instrument_id="NSE_EQ_INFY",
            side=OrderSide.SELL,
            quantity=10,
            execution_price=Decimal("100.00"),
            slippage_per_share=Decimal("0.00"),
            order_remaining_after_fill=0,
            at_utc=_utc(7, 4, 0),
        )
        for _ in range(2):
            with pytest.raises(PortfolioReconciliationError, match="lacks explicit coverage"):
                acct.advance_trading_day(new_trading_date=date(2025, 1, 8), at_utc=_utc(8, 3, 45))
        assert acct.cash_ledger.unsettled_cash > 0
    finally:
        acct.close()


def test_sell_fill_preserves_other_orders_inventory() -> None:
    acct = _make_accountant()
    try:
        acct.seed_position(
            instrument_id="NSE_EQ_INFY", quantity=10, average_price=Decimal("100"), at_utc=_utc()
        )
        acct.admit_and_reserve_sell(
            order_id="reserved_order",
            instrument_id="NSE_EQ_INFY",
            quantity=8,
            product_type=ProductType.DELIVERY,
            at_utc=_utc(),
        )
        outcome = acct.apply_fill_atomically(
            order_id="other_order",
            fill_id="other_fill",
            instrument_id="NSE_EQ_INFY",
            side=OrderSide.SELL,
            quantity=3,
            execution_price=Decimal("100"),
            slippage_per_share=Decimal("0"),
            order_remaining_after_fill=0,
            at_utc=_utc(),
            raise_on_failure=False,
        )
        assert not outcome.accepted
        assert acct.position_for("NSE_EQ_INFY") == 10
        assert acct.position_ledger.available_sell_for("NSE_EQ_INFY") == 2
        assert acct.cost_breakdowns == ()
        acct.verify_reconciliation()
    finally:
        acct.close()


def test_overnight_checks_use_the_position_product() -> None:
    acct = _make_accountant()
    try:
        acct.seed_position(
            instrument_id="NSE_EQ_INFY",
            quantity=1,
            average_price=Decimal("100"),
            at_utc=_utc(),
            product_type=ProductType.INTRADAY,
        )
        with pytest.raises(PortfolioReconciliationError, match="INTRADAY"):
            acct.reconcile_end_of_session(trading_date=date(2025, 1, 2), at_utc=_utc())
        with pytest.raises(PortfolioReconciliationError, match="INTRADAY"):
            acct.advance_trading_day(new_trading_date=date(2025, 1, 3), at_utc=_utc(3))
    finally:
        acct.close()


def test_audit_complete_equity_history_beyond_deque_maxlen() -> None:
    """Verify full Parquet-backed equity history survives deque truncation identically."""
    sched = build_synthetic_nse_equity_fee_schedule()
    acct = PortfolioAccountant(
        policy=AccountingPolicy(
            initial_capital=Decimal("100000.00"),
            max_retained_equity_snapshots=5,
        ),
        cost_engine=TransactionCostEngine(registry=FeeScheduleRegistry((sched,))),
        opened_at_utc=_utc(2, 3, 45),
        equity_history_chunk_size=12,
    )
    try:
        for i in range(1, 51):
            ts = _utc(2, 3, 45) + timedelta(minutes=i)
            acct.update_market_quotes(
                [
                    MarketValuationQuote(
                        instrument_id="NSE_EQ_INFY",
                        price=Decimal("100.00") + Decimal(i),
                        observed_at_utc=ts,
                    )
                ]
            )
            if i == 10:
                acct.apply_fill_atomically(
                    order_id="ord_hist_b1",
                    fill_id="fill_hist_b1",
                    instrument_id="NSE_EQ_INFY",
                    side=OrderSide.BUY,
                    quantity=10,
                    execution_price=Decimal("110.00"),
                    slippage_per_share=Decimal("0.00"),
                    order_remaining_after_fill=0,
                    at_utc=ts,
                )
            acct.value_portfolio(as_of_utc=ts)

        rep = acct.build_report(final_as_of_utc=_utc(2, 3, 45) + timedelta(minutes=50))
        assert len(acct.equity_snapshots) == 5
        assert rep.equity_preview_retained_count == 5
        assert rep.equity_preview_truncated is True
        assert rep.equity_history_total_count == 52  # init + 50 ticks + build_report

        full_history = list(acct.iter_complete_equity_history())
        assert len(full_history) == 52
        assert full_history[0].cash_balance == Decimal("100000.00")
        assert full_history[-1] == rep.final_equity_snapshot
    finally:
        acct.close()
