"""Synthetic pre-trade decisions and the opt-in simulator admission boundary."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentLifecycleEvent,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    Timeframe,
    TradingDayEntry,
)
from quantedge.portfolio import (
    AccountingPolicy,
    FeeScheduleRegistry,
    OrderIntent,
    OrderIntentLeg,
    PortfolioAccountant,
    ProductType,
    TransactionCostEngine,
    build_synthetic_nse_equity_fee_schedule,
)
from quantedge.risk import (
    AccountState,
    AllocationBudget,
    AllocationEvidence,
    AllocationLimits,
    BuyReservation,
    ConcentrationEvidence,
    ConcentrationLimits,
    CorrelationLimit,
    DecisionStatus,
    ExposureState,
    InstrumentEvidence,
    IntervalReturn,
    MarketEvidence,
    PendingBuyRisk,
    PositionRiskEvidence,
    Reason,
    ReturnHistory,
    RiskContext,
    RiskPolicy,
    SectorClassification,
    SectorLimit,
    SizingLimits,
    StrategyBudget,
    StrategyHolding,
    StrategyPendingBuy,
    TradeProposal,
    WorkingOrder,
    evaluate_pretrade,
    fingerprint,
)
from quantedge.strategies import CandleObservation, ObservationBatch

NOW = datetime(2025, 3, 3, 4, 15, tzinfo=UTC)
SYMBOL = "NSE_EQ_FIXTURE"
POLICY = RiskPolicy(
    policy_id="synthetic-test", max_market_age_seconds=60, max_account_age_seconds=10
)


def instrument(**updates):
    return Instrument(
        instrument_id=SYMBOL,
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="FIXTURE",
        listing_date=date(2020, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2020, 1, 1),
                lot_size=5,
                tick_size=Decimal("0.05"),
                is_tradable=True,
            ),
        ),
        **updates,
    )


def proposal(*, side="BUY", quantity=10, mode="backtest", stop="95", **order_fields):
    intent = OrderIntent(
        intent_id="intent_fixture",
        idempotency_key="fixture_entry",
        signal_id="signal_fixture",
        strategy_id="fixture",
        execution_mode=mode,
        event_time_utc=NOW,
        processing_time_utc=NOW,
        earliest_executable_time_utc=NOW,
        estimated_notional=Decimal(100 * quantity),
        estimated_margin_required=Decimal(0),
        product_type="DELIVERY",
        legs=(OrderIntentLeg(instrument_id=SYMBOL, side=side, quantity=quantity, **order_fields),),
    )
    return TradeProposal(intent=intent, account_id="fixture-account", protective_stop=stop)


def context(candidate, **updates):
    return RiskContext(
        decision_at_utc=NOW,
        instrument=InstrumentEvidence(
            instrument=instrument(), reference_id="synthetic", available_at_utc=NOW
        ),
        market=MarketEvidence(
            instrument_id=SYMBOL,
            price="100",
            event_at_utc=NOW,
            available_at_utc=NOW,
            adjustment_status="RAW",
            availability_source="OBSERVED",
        ),
        account=AccountState(
            account_id="fixture-account",
            portfolio_id="fixture-account",
            snapshot_id="snapshot-one",
            instrument_id=SYMBOL,
            observed_at_utc=NOW,
            available_at_utc=NOW,
            available_cash="1100",
            held_quantity=30,
            reserved_sell_quantity=10,
            available_to_sell=20,
            working_orders=(),
        ),
        buy_reservation=BuyReservation(
            intent_sha256=fingerprint(candidate.intent),
            reference_price="100",
            required_cash="1002",
        ),
    ).model_copy(update=updates)


def check_rejected(candidate, evidence, reason, policy=POLICY):
    decision = evaluate_pretrade(candidate, policy, evidence)
    assert decision.status == DecisionStatus.REJECTED
    assert decision.quantity == 0 and decision.checks[-1].reason == reason


def working(key="unrelated_pending", *, quantity=10, side="SELL", group=None, name="fixture_order"):
    return WorkingOrder(
        instrument_id=SYMBOL,
        order_id=name,
        idempotency_key=key,
        side=side,
        remaining_quantity=quantity,
        reservation_group=group,
    )


def test_entry_approval_and_fingerprint_binding():
    candidate = proposal()
    ctx = context(candidate)
    result = evaluate_pretrade(candidate, POLICY, ctx)
    assert result.status == DecisionStatus.APPROVED
    assert result.quantity == 10
    rebuilt = RiskContext.model_validate_json(ctx.model_dump_json())
    assert evaluate_pretrade(candidate, POLICY, rebuilt).decision_sha256 == result.decision_sha256
    updated = ctx.model_copy(
        update={"account": ctx.account.model_copy(update={"available_cash": Decimal(1200)})}
    )
    assert evaluate_pretrade(candidate, POLICY, updated).context_sha256 != result.context_sha256
    updated_policy = POLICY.model_copy(update={"max_market_age_seconds": 90})
    assert evaluate_pretrade(candidate, updated_policy, ctx).policy_sha256 != result.policy_sha256
    updated_stop = candidate.model_copy(update={"protective_stop": Decimal(90)})
    assert evaluate_pretrade(updated_stop, POLICY, ctx).proposal_sha256 != result.proposal_sha256


@pytest.mark.parametrize(
    ("update", "reason"),
    [
        ({"event_at_utc": NOW - timedelta(seconds=61)}, Reason.STALE_MARKET),
        ({"available_at_utc": NOW + timedelta(microseconds=1)}, Reason.FUTURE_MARKET),
        ({"available_at_utc": NOW - timedelta(seconds=1)}, Reason.INVALID_MARKET),
        ({"adjustment_status": "PROVIDER_ADJUSTED"}, Reason.INVALID_MARKET),
        ({"availability_source": "ESTIMATED_RULE"}, Reason.INVALID_MARKET),
    ],
)
def test_market_must_be_causal_and_raw(update, reason):
    candidate = proposal()
    ctx = context(candidate)
    market = MarketEvidence.model_validate(ctx.market.model_dump() | update)
    check_rejected(candidate, ctx.model_copy(update={"market": market}), reason)


@pytest.mark.parametrize(
    ("update", "reason"),
    [
        ({"observed_at_utc": NOW - timedelta(seconds=11)}, Reason.STALE_ACCOUNT),
        ({"available_at_utc": NOW + timedelta(seconds=1)}, Reason.FUTURE_ACCOUNT),
        ({"available_at_utc": NOW - timedelta(seconds=1)}, Reason.INCONSISTENT_ACCOUNT),
        ({"available_cash": Decimal("1001.99")}, Reason.INSUFFICIENT_CASH),
        ({"available_cash": None}, Reason.MISSING_CASH_EVIDENCE),
        ({"working_orders": None}, Reason.MISSING_WORKING_ORDERS),
        ({"working_orders": (working("fixture_entry"),)}, Reason.DUPLICATE_ORDER),
        ({"working_orders": (working(side="BUY"),)}, Reason.WORKING_ORDER_CONFLICT),
        ({"account_id": "wrong-account"}, Reason.MISMATCHED_ACCOUNT),
    ],
)
def test_account_and_working_order_failures(update, reason):
    candidate = proposal()
    ctx = context(candidate)
    account = ctx.account.model_copy(update=update)
    check_rejected(candidate, ctx.model_copy(update={"account": account}), reason)


def test_intent_instrument_and_protection_validation():
    candidate = proposal()
    ctx = context(candidate)
    for mode in ("live", "paper"):
        check_rejected(proposal(mode=mode), ctx, Reason.UNSUPPORTED_MODE)
    check_rejected(proposal(quantity=11), ctx, Reason.INVALID_QUANTITY)
    check_rejected(
        proposal(order_type="LIMIT", limit_price="100.01"), ctx, Reason.INVALID_ORDER_PRICES
    )
    for stop in (None, "100", "101", "95.01"):
        check_rejected(proposal(stop=stop), ctx, Reason.INVALID_PROTECTIVE_STOP)
    check_rejected(candidate, ctx.model_copy(update={"market": None}), Reason.MISSING_MARKET)
    check_rejected(
        candidate, ctx.model_copy(update={"buy_reservation": None}), Reason.MISSING_CASH_EVIDENCE
    )
    misquoted = ctx.buy_reservation.model_copy(update={"required_cash": Decimal(999)})
    check_rejected(
        candidate,
        ctx.model_copy(update={"buy_reservation": misquoted}),
        Reason.INCONSISTENT_RESERVATION,
    )
    for update, reason in (
        ({"available_at_utc": NOW + timedelta(seconds=1)}, Reason.FUTURE_INSTRUMENT),
        (
            {
                "instrument": instrument().model_copy(
                    update={"instrument_type": InstrumentType.INDEX}
                )
            },
            Reason.INSTRUMENT_NOT_TRADABLE,
        ),
        (
            {"instrument": instrument().model_copy(update={"listing_date": date(2026, 1, 1)})},
            Reason.INSTRUMENT_NOT_TRADABLE,
        ),
    ):
        check_rejected(
            candidate,
            ctx.model_copy(update={"instrument": ctx.instrument.model_copy(update=update)}),
            reason,
        )
    with pytest.raises(ValidationError):
        RiskPolicy(policy_id="bad", max_market_age_seconds=0, max_account_age_seconds=10)
    with pytest.raises(ValidationError):
        RiskPolicy(
            policy_id="bad", max_market_age_seconds=60, max_account_age_seconds=10, mode="live"
        )
    with pytest.raises(ValidationError):
        proposal(quantity=0)


@pytest.mark.parametrize("event_type", ["TEMPORARY_SUSPENSION", "DELISTING"])
def test_point_in_time_lifecycle_notice(event_type):
    candidate = proposal()
    ctx = context(candidate)
    notice = InstrumentLifecycleEvent(
        event_id="suspension",
        instrument_id=SYMBOL,
        event_type=event_type,
        effective_date=NOW.date(),
        availability_source="OBSERVED",
        availability_time_utc=NOW + timedelta(seconds=1),
        ingestion_time_utc=NOW + timedelta(seconds=1),
    )
    evidence = ctx.instrument.model_copy(
        update={"instrument": instrument(lifecycle_events=(notice,))}
    )
    assert (
        evaluate_pretrade(
            candidate, POLICY, ctx.model_copy(update={"instrument": evidence})
        ).quantity
        == 10
    )
    known = notice.model_copy(update={"availability_time_utc": NOW})
    evidence = evidence.model_copy(update={"instrument": instrument(lifecycle_events=(known,))})
    check_rejected(
        candidate, ctx.model_copy(update={"instrument": evidence}), Reason.INSTRUMENT_NOT_TRADABLE
    )


def test_protective_exit_reduces_only_to_unreserved_lots():
    candidate = proposal(
        side="SELL", quantity=30, stop=None, order_type="STOP_MARKET", stop_price="95"
    )
    ctx = context(candidate, market=None, buy_reservation=None)
    orders = (working(group="oco", name="stop"), working(group="oco", name="target"))
    account = ctx.account.model_copy(
        update={
            "available_cash": None,
            "available_to_sell": 18,
            "working_orders": orders,
        }
    )
    ctx = ctx.model_copy(update={"account": account})
    check_rejected(candidate, ctx, Reason.INSUFFICIENT_INVENTORY)
    limited = POLICY.model_copy(update={"allow_exit_reduction": True})
    decision = evaluate_pretrade(candidate, limited, ctx)
    assert decision.status == DecisionStatus.REDUCED and decision.quantity == 15
    assert decision.checks[-1].reason == Reason.REDUCED_TO_AVAILABLE_LOTS
    backed = proposal(
        side="SELL", quantity=15, stop=None, order_type="STOP_MARKET", stop_price="95"
    )
    assert evaluate_pretrade(backed, POLICY, ctx).status == DecisionStatus.APPROVED
    malformed = account.model_copy(update={"working_orders": (working(quantity=11),)})
    check_rejected(
        backed, ctx.model_copy(update={"account": malformed}), Reason.INCONSISTENT_RESERVATION
    )
    missing = account.model_copy(update={"available_to_sell": None})
    check_rejected(backed, ctx.model_copy(update={"account": missing}), Reason.MISSING_INVENTORY)
    ctx_stale = ctx.model_copy(
        update={
            "account": account.model_copy(update={"observed_at_utc": NOW - timedelta(seconds=20)})
        }
    )
    check_rejected(backed, ctx_stale, Reason.STALE_ACCOUNT)


@pytest.mark.parametrize("capital", ["1100", "5000"])
def test_opt_in_simulator_admission_uses_current_cash_and_preserves_existing_caps(capital):
    fixture = instrument()
    registry = InstrumentRegistry.from_instruments((fixture,))
    candidate = proposal()
    ctx = context(candidate)
    accountant = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal(capital), portfolio_id="fixture-account"),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=NOW,
    )
    try:
        simulator = OhlcExecutionSimulator(accountant=accountant)
        opts = dict(
            policy=POLICY,
            registry=registry,
            as_of_utc=NOW,
            instrument_evidence=ctx.instrument,
            market=ctx.market,
        )
        decision, orders = simulator.submit_pretrade_checked(candidate, **opts)
        assert decision.status == DecisionStatus.APPROVED and len(orders) == 1
        assert orders[0].requested_quantity == 10
        if capital == "1100":
            assert "Single-position cap exceeded" in orders[0].rejection_reason
            assert accountant.cash_ledger.reserved_cash == 0
            return
        assert not orders[0].rejection_reason, orders[0].rejection_reason
        assert accountant.cash_ledger.reserved_cash > Decimal("1000")
        cash = accountant.cash_ledger.reserved_cash
        decision, orders = simulator.submit_pretrade_checked(candidate, **opts)
        assert decision.status == DecisionStatus.REJECTED and not orders
        assert decision.checks[-1].reason == Reason.DUPLICATE_ORDER
        assert accountant.cash_ledger.reserved_cash == cash
        accountant.value_portfolio(as_of_utc=NOW + timedelta(seconds=1))
        decision, orders = simulator.submit_pretrade_checked(candidate, **opts)
        assert decision.checks[-1].reason == Reason.FUTURE_ACCOUNT and not orders
        assert accountant.cash_ledger.reserved_cash == cash
    finally:
        accountant.close()


def test_opt_in_protective_exit_submits_only_reduced_quantity_without_quote():
    fixture = instrument()
    registry = InstrumentRegistry.from_instruments((fixture,))
    candidate = proposal(
        side="SELL", quantity=30, stop=None, order_type="STOP_MARKET", stop_price="95"
    )
    accountant = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal(5000), portfolio_id="fixture-account"),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=NOW,
    )
    try:
        accountant.seed_position(
            instrument_id=SYMBOL, quantity=20, average_price=Decimal(100), at_utc=NOW
        )
        simulator = OhlcExecutionSimulator(accountant=accountant)
        decision, orders = simulator.submit_pretrade_checked(
            candidate,
            policy=POLICY.model_copy(update={"allow_exit_reduction": True}),
            registry=registry,
            as_of_utc=NOW,
            instrument_evidence=context(candidate).instrument,
        )
        assert decision.status == DecisionStatus.REDUCED
        assert orders[0].requested_quantity == decision.quantity == 20
        assert orders[0].status.value == "TRIGGER_PENDING"
        assert accountant.position_ledger.reserved_sell_for(SYMBOL) == 20
    finally:
        accountant.close()


def sizing_policy(**limits):
    defaults = dict(
        max_trade_risk_fraction="0.10",
        max_instrument_exposure_fraction="1",
        max_gross_exposure_fraction="1",
        max_open_risk_fraction="0.20",
    )
    return RiskPolicy(
        **POLICY.model_dump(exclude={"sizing", "schema_version"}),
        schema_version="1.1.0",
        sizing=SizingLimits(**(defaults | limits)),
    )


def sizing_context(candidate, *, cash="10000", unsettled="0", positions=(), pending=(), orders=()):
    ctx = context(candidate)
    reserved = sum(row.reserved_cash for row in pending)
    held = sum(row.quantity for row in positions if row.market.instrument_id == SYMBOL)
    return RiskContext(
        schema_version="1.1.0",
        decision_at_utc=NOW,
        market=ctx.market,
        instrument=ctx.instrument,
        account=ctx.account.model_copy(
            update={
                "available_cash": Decimal(cash) - reserved - Decimal(unsettled),
                "held_quantity": held,
                "reserved_sell_quantity": 0,
                "available_to_sell": held,
                "working_orders": orders,
            }
        ),
        exposure=ExposureState(
            cash_balance=cash,
            unsettled_cash=unsettled,
            reserved_cash=reserved,
            positions=positions,
            pending_buys=pending,
        ),
        entry_bound="100",
    )


def synthetic_quote(quantity):
    # A flat, non-proportional fee makes pro rata scaling of the full cash quote incorrect.
    return Decimal(100 * quantity + 2)


def holding(candidate, quantity, *, stop="95", instrument_id=SYMBOL, price="100", **updates):
    market = context(candidate).market.model_dump()
    return PositionRiskEvidence(
        market=MarketEvidence.model_validate(
            market | {"instrument_id": instrument_id, "price": price}
        ),
        quantity=quantity,
        protective_stop=stop,
        **({"stop_available_at_utc": NOW} | updates),
    )


def test_sizing_rounds_down_to_risk_budget_and_binds_evidence():
    candidate = proposal(quantity=43)
    ctx = sizing_context(candidate)
    policy = sizing_policy(max_trade_risk_fraction="0.012")
    result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
    assert result.status == DecisionStatus.REDUCED and result.quantity == 20
    assert {Reason.TRADE_RISK_LIMIT, Reason.ENTRY_LOT_ROUNDING} <= {c.reason for c in result.checks}
    assert result.sizing.equity == 10000 and result.sizing.entry_risk_per_share == 5
    assert [(q.quantity, q.required_cash) for q in result.sizing.cash_quotes] == [(20, 2002)]
    rebuilt = RiskContext.model_validate_json(ctx.model_dump_json())
    repeated = evaluate_pretrade(candidate, policy, rebuilt, quote_buy_cash=synthetic_quote)
    assert repeated.decision_sha256 == result.decision_sha256
    updated = evaluate_pretrade(
        candidate, policy, ctx, quote_buy_cash=lambda q: Decimal(100 * q + 3)
    )
    assert updated.decision_sha256 != result.decision_sha256
    assert updated.context_sha256 == result.context_sha256
    assert (
        evaluate_pretrade(proposal(quantity=20), policy, ctx, quote_buy_cash=synthetic_quote).status
        == DecisionStatus.APPROVED
    )


@pytest.mark.parametrize(
    ("spendable", "expected", "status"),
    [
        ("1002", 10, DecisionStatus.REDUCED),
        ("1001.99", 5, DecisionStatus.REDUCED),
        ("501.99", 0, DecisionStatus.REJECTED),
    ],
)
def test_sizing_cash_includes_fixed_charges_and_excludes_unsettled_proceeds(
    spendable, expected, status
):
    candidate = proposal(quantity=20)
    ctx = sizing_context(candidate, unsettled=str(10000 - Decimal(spendable)))
    result = evaluate_pretrade(candidate, sizing_policy(), ctx, quote_buy_cash=synthetic_quote)
    assert result.status == status and result.quantity == expected
    assert result.checks[-1].reason == Reason.INSUFFICIENT_CASH
    assert result.sizing.equity == 10000


@pytest.mark.parametrize(
    ("limits", "binding"),
    [
        ({"max_instrument_exposure_fraction": "0.45"}, Reason.INSTRUMENT_EXPOSURE_LIMIT),
        ({"max_gross_exposure_fraction": "0.50"}, Reason.GROSS_EXPOSURE_LIMIT),
        ({"max_open_risk_fraction": "0.025"}, Reason.COMBINED_OPEN_RISK_LIMIT),
    ],
)
def test_sizing_existing_holdings_consume_each_exposure_cap(limits, binding):
    candidate = proposal(quantity=45)
    same = holding(candidate, 30)
    other = holding(candidate, 10, instrument_id="NSE_EQ_OTHER", price="50", stop="48")
    ctx = sizing_context(candidate, cash="6500", positions=(other, same))
    result = evaluate_pretrade(
        candidate, sizing_policy(**limits), ctx, quote_buy_cash=synthetic_quote
    )
    assert result.status == DecisionStatus.REDUCED and result.quantity == 15
    assert binding in {c.reason for c in result.checks}
    assert result.sizing.held_gross == 3500
    assert result.sizing.instrument_exposure == 3000
    assert result.sizing.open_planned_risk == 170


def test_sizing_reserves_only_pending_remainder_and_never_counts_reserved_cash_as_exposure():
    candidate = proposal(quantity=35)
    order = working(side="BUY", quantity=10)
    pending = PendingBuyRisk(
        order_id=order.order_id, entry_bound="100", protective_stop="98", reserved_cash="1002"
    )
    ctx = sizing_context(
        candidate,
        cash="9000",
        orders=(order,),
        pending=(pending,),
        positions=(holding(candidate, 10),),
    )
    policy = sizing_policy(max_instrument_exposure_fraction="0.35", max_open_risk_fraction="0.0145")
    result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
    assert result.status == DecisionStatus.REDUCED and result.quantity == 15
    assert result.sizing.equity == 10000
    assert result.sizing.held_gross == result.sizing.pending_gross == 1000
    assert result.sizing.instrument_exposure == 2000
    assert result.sizing.open_planned_risk == 50 and result.sizing.pending_planned_risk == 20
    assert {Reason.INSTRUMENT_EXPOSURE_LIMIT, Reason.COMBINED_OPEN_RISK_LIMIT} <= {
        c.reason for c in result.checks
    }
    for evidence, reason in (
        (ctx.exposure.model_copy(update={"pending_buys": ()}), Reason.MISSING_PENDING_BUY_RISK),
        (
            ctx.exposure.model_copy(update={"reserved_cash": Decimal(1003)}),
            Reason.INCONSISTENT_EXPOSURE,
        ),
    ):
        rejected = evaluate_pretrade(
            candidate,
            policy,
            ctx.model_copy(update={"exposure": evidence}),
            quote_buy_cash=synthetic_quote,
        )
        assert rejected.status == DecisionStatus.REJECTED and rejected.checks[-1].reason == reason


def test_sizing_rejects_a_bad_plan_but_preserves_inventory_backed_exit():
    candidate = proposal(quantity=10)
    policy = sizing_policy()
    for evidence in (
        holding(candidate, 10, stop=None),
        holding(candidate, 10, stop="100"),
        holding(candidate, 10, stop_available_at_utc=NOW + timedelta(seconds=1)),
    ):
        ctx = sizing_context(candidate, positions=(evidence,))
        result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
        assert result.status == DecisionStatus.REJECTED
        assert result.checks[-1].reason == Reason.UNKNOWN_OPEN_POSITION_RISK
        stop = proposal(
            side="SELL", quantity=10, stop=None, order_type="STOP_MARKET", stop_price="95"
        )
        exit_result = evaluate_pretrade(
            stop, policy, ctx.model_copy(update={"market": None, "exposure": None})
        )
        assert exit_result.status == DecisionStatus.APPROVED and exit_result.quantity == 10


def test_sizing_fails_closed_before_quoting_invalid_input():
    candidate = proposal()
    policy = sizing_policy()
    ctx = sizing_context(candidate)
    bad_mark = holding(candidate, 10, instrument_id="NSE_EQ_OTHER")
    bad_mark = bad_mark.model_copy(
        update={
            "market": bad_mark.market.model_copy(
                update={"event_at_utc": NOW - timedelta(seconds=61)}
            )
        }
    )

    def unexpected_quote(_qty):
        pytest.fail("Invalid state must fail before cash quotation")

    for order, evidence, risk_policy, reason in (
        (
            candidate,
            ctx.model_copy(update={"entry_bound": None}),
            policy,
            Reason.INVALID_ENTRY_BOUND,
        ),
        (candidate, ctx.model_copy(update={"exposure": None}), policy, Reason.MISSING_EXPOSURE),
        (
            candidate,
            sizing_context(candidate, positions=(bad_mark,)),
            policy,
            Reason.INVALID_OPEN_POSITION_MARK,
        ),
        (proposal(stop=None), ctx, policy, Reason.INVALID_PROTECTIVE_STOP),
        (proposal(stop="95.01"), ctx, policy, Reason.INVALID_PROTECTIVE_STOP),
        (proposal(quantity=4), ctx, policy, Reason.ENTRY_LOT_ROUNDING),
        (candidate, ctx, sizing_policy(max_trade_risk_fraction="0.002"), Reason.TRADE_RISK_LIMIT),
        (proposal(mode="paper"), ctx, policy, Reason.UNSUPPORTED_MODE),
        (proposal(mode="live"), ctx, policy, Reason.UNSUPPORTED_MODE),
    ):
        result = evaluate_pretrade(order, risk_policy, evidence, quote_buy_cash=unexpected_quote)
        assert result.status == DecisionStatus.REJECTED and result.checks[-1].reason == reason
    for quote, reason in (
        (lambda _: None, Reason.MISSING_CASH_EVIDENCE),
        (lambda _: Decimal("0.99"), Reason.INCONSISTENT_RESERVATION),
    ):
        result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=quote)
        assert result.status == DecisionStatus.REJECTED and result.checks[-1].reason == reason


@pytest.mark.parametrize("value", ["1.01", "0", "NaN", True, 0.01])
def test_sizing_requires_explicit_versioned_nonleveraged_limits(value):
    with pytest.raises(ValidationError):
        sizing_policy(max_gross_exposure_fraction=value)
    with pytest.raises(ValidationError):
        RiskPolicy(
            policy_id="missing",
            max_market_age_seconds=1,
            max_account_age_seconds=1,
            schema_version="1.1.0",
        )


def test_sized_simulator_admission_and_partial_fill_exposure_reconcile():
    candidate = proposal(quantity=43)
    ctx = context(candidate)
    registry = InstrumentRegistry.from_instruments((instrument(),))
    policy = sizing_policy(max_trade_risk_fraction="0.012", max_instrument_exposure_fraction="0.25")
    accountant = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal("10000"), portfolio_id="fixture-account"),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=NOW,
    )
    try:
        simulator = OhlcExecutionSimulator(accountant=accountant)
        decision, (order,) = simulator.submit_pretrade_checked(
            candidate,
            policy=policy,
            registry=registry,
            as_of_utc=NOW,
            instrument_evidence=ctx.instrument,
            market=ctx.market,
        )
        assert decision.status == DecisionStatus.REDUCED and decision.quantity == 20
        assert order.requested_quantity == 20 and order.rejection_reason is None
        assert decision.sizing.entry_risk_per_share == Decimal("5.25")
        assert (
            accountant.cash_ledger.reserved_for_order(order.order_id)
            == decision.sizing.cash_quotes[0].required_cash
        )
        calendar = ExchangeCalendar.from_entries(
            (
                TradingDayEntry(
                    trading_date=NOW.date(),
                    is_trading_day=True,
                    session=SessionSchedule(),
                    availability_source="OBSERVED",
                    availability_time_utc=NOW,
                    source_id="synthetic",
                ),
            )
        )
        at = NOW + timedelta(minutes=2)
        bar = CandleObservation(
            instrument_id=SYMBOL,
            timeframe=Timeframe.M1,
            bar_open_time_utc=at - timedelta(minutes=1),
            bar_close_time_utc=at,
            event_time_utc=at,
            availability_time_utc=at,
            effective_availability_time_utc=at,
            availability_source=AvailabilitySource.OBSERVED,
            source="synthetic",
            adjustment_status=AdjustmentStatus.RAW,
            open_scaled=1000000,
            high_scaled=1000000,
            low_scaled=1000000,
            close_scaled=1000000,
            volume=100,
            is_complete=True,
            quality_flags=(),
            sequence_number=1,
        )
        (fill,) = simulator.process_observation_batch(
            ObservationBatch(
                decision_time_utc=at,
                earliest_executable_time_utc=at,
                is_warmup=False,
                observations=(bar,),
            ),
            calendar=calendar,
            registry=registry,
        )
        assert fill.quantity == 10
        assert accountant.position_for(SYMBOL) == 10
        second = candidate.model_copy(
            update={
                "intent": candidate.intent.model_copy(
                    update={
                        "intent_id": "intent_second",
                        "idempotency_key": "fixture_second",
                    }
                )
            }
        )
        mark = ctx.market.model_copy(update={"event_at_utc": at, "available_at_utc": at})
        opts = dict(
            policy=policy,
            registry=registry,
            as_of_utc=at,
            market=mark,
            instrument_evidence=ctx.instrument,
        )
        denied, orders = simulator.submit_pretrade_checked(second, **opts)
        assert not orders and denied.checks[-1].reason == Reason.MISSING_EXPOSURE
        state = PositionRiskEvidence(
            quantity=10, market=mark, protective_stop="95", stop_available_at_utc=NOW
        )
        decision, orders = simulator.submit_pretrade_checked(second, position_risk=(state,), **opts)
        assert decision.sizing.held_gross == 1000
        assert decision.sizing.pending_gross == Decimal("1002.50")
        assert decision.status == DecisionStatus.REJECTED and not orders
        assert decision.checks[-1].reason == Reason.INSTRUMENT_EXPOSURE_LIMIT
        simulator.cancel_order(order.order_id, at_utc=at)
        assert accountant.cash_ledger.reserved_cash == 0
        decision, orders = simulator.submit_pretrade_checked(second, position_risk=(state,), **opts)
        assert decision.sizing.pending_gross == 0
        assert decision.status == DecisionStatus.REJECTED and not orders
        assert decision.checks[-1].reason == Reason.UNVERIFIED_PROTECTION
        accountant.cash_ledger.verify_reconciliation()
    finally:
        accountant.close()


def test_sizing_large_candidate_quotes_at_most_logarithmically_many_lots():
    candidate = proposal(quantity=2**63 - 1)
    ctx = sizing_context(candidate, cash="1000000000000000000", unsettled=str(10**18 - 1002))
    decision = evaluate_pretrade(candidate, sizing_policy(), ctx, quote_buy_cash=synthetic_quote)
    assert decision.quantity == 10
    assert decision.checks[-1].reason == Reason.INSUFFICIENT_CASH
    assert len(decision.sizing.cash_quotes) <= 64
    assert len({quote.quantity for quote in decision.sizing.cash_quotes}) == len(
        decision.sizing.cash_quotes
    )


def test_sized_simulator_blocks_a_buy_against_an_untracked_pending_plan():
    candidate = proposal()
    ctx = context(candidate)
    registry = InstrumentRegistry.from_instruments((instrument(),))
    accountant = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal("10000"), portfolio_id="fixture-account"),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=NOW,
    )
    try:
        simulator = OhlcExecutionSimulator(accountant=accountant)
        (legacy_order,) = simulator.submit_intent(
            candidate.intent,
            registry=registry,
            as_of_utc=NOW,
            reference_prices={SYMBOL: Decimal(100)},
        )
        assert legacy_order.rejection_reason is None
        reserve = accountant.cash_ledger.reserved_cash
        next_candidate = candidate.model_copy(
            update={
                "intent": candidate.intent.model_copy(
                    update={"intent_id": "second_fixture", "idempotency_key": "untracked_fixture"}
                )
            }
        )
        decision, orders = simulator.submit_pretrade_checked(
            next_candidate,
            policy=sizing_policy(),
            registry=registry,
            as_of_utc=NOW,
            instrument_evidence=ctx.instrument,
            market=ctx.market,
        )
        assert decision.status == DecisionStatus.REJECTED and not orders
        assert decision.checks[-1].reason == Reason.MISSING_PENDING_BUY_RISK
        assert accountant.cash_ledger.reserved_cash == reserve
    finally:
        accountant.close()


PEER = "NSE_EQ_PEER"
OTHER = "NSE_EQ_OTHER"


def sector(instrument_id, sector_id="industrial", **updates):
    spec = dict(
        instrument_id=instrument_id,
        sector_id=sector_id,
        taxonomy_id="synthetic-sector",
        effective_from=NOW.date(),
        available_at_utc=NOW,
        availability_source="OBSERVED",
        verified=True,
        reference_sha256="a" * 64,
    )
    return SectorClassification(**(spec | updates))


def history(name, values, *, cutoff=NOW, availability_delay=timedelta(0)):
    observations = []
    for index, value in enumerate(reversed(values)):
        end = cutoff - timedelta(minutes=index)
        observations.append(
            IntervalReturn(
                start_at_utc=end - timedelta(minutes=1),
                end_at_utc=end,
                available_at_utc=end + availability_delay,
                availability_source="OBSERVED",
                value=value,
            )
        )
    return ReturnHistory(
        instrument_id=name,
        timeframe=Timeframe.M1,
        adjustment_status="RAW",
        source_id="synthetic-returns",
        observations=tuple(reversed(observations)),
    )


def concentration_policy(*, sector_cap="0.30", correlated_cap="0.25", **corr_fields):
    correlation = dict(
        timeframe=Timeframe.M1,
        lookback_seconds=600,
        max_age_seconds=120,
        min_observations=4,
        positive_threshold="0.8",
    )
    return RiskPolicy.model_validate(
        sizing_policy().model_dump()
        | {
            "schema_version": "1.2.0",
            "concentration": ConcentrationLimits(
                sector=SectorLimit(taxonomy_id="synthetic-sector", max_exposure_fraction=sector_cap)
                if sector_cap is not None
                else None,
                correlation=CorrelationLimit(
                    **(correlation | corr_fields | {"max_exposure_fraction": correlated_cap})
                )
                if correlated_cap is not None
                else None,
            ),
        }
    )


def concentration_context(ctx, classifications=(), histories=()):
    return RiskContext.model_validate(
        ctx.model_dump()
        | {
            "schema_version": "1.2.0",
            "concentration": ConcentrationEvidence(
                classifications=classifications, histories=histories
            ),
        },
    )


def concentration_fixture():
    candidate = proposal(quantity=30)
    orders = (
        working(name="pending_peer", side="BUY", quantity=5).model_copy(
            update={"instrument_id": PEER}
        ),
    )
    pending = (
        PendingBuyRisk(
            order_id="pending_peer", entry_bound="100", protective_stop="95", reserved_cash="502"
        ),
    )
    positions = (
        holding(candidate, 5),
        holding(candidate, 10, instrument_id=PEER),
        holding(candidate, 10, instrument_id=OTHER),
    )
    ctx = sizing_context(
        candidate, cash="7500", positions=positions, pending=pending, orders=orders
    )
    values = (-0.01, 0.01, -0.02, 0.03)
    histories = (
        history(SYMBOL, values),
        history(PEER, values),
        history(OTHER, tuple(-v for v in values)),
    )
    classifications = (sector(SYMBOL), sector(PEER), sector(OTHER, "finance"))
    return candidate, ctx, classifications, histories


def test_concentration_counts_holding_and_pending_once_and_applies_strictest_cap():
    candidate, base, sectors, histories = concentration_fixture()
    ctx = concentration_context(base, sectors, histories)
    policy = concentration_policy()
    result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
    assert result.status == DecisionStatus.REDUCED and result.quantity == 5
    assert result.sizing.equity == 10000
    evidence = result.sizing.concentration
    assert evidence.sector_exposure == evidence.correlated_exposure == 2000
    assert evidence.correlated_instruments == (PEER,)
    coefficients = {item.instrument_id: item.coefficient for item in evidence.correlations}
    assert coefficients == pytest.approx({OTHER: -1, PEER: 1})
    assert {Reason.SECTOR_EXPOSURE_LIMIT, Reason.CORRELATED_EXPOSURE_LIMIT} <= {
        check.reason for check in result.checks
    }
    reverse = concentration_context(
        base,
        sectors[::-1],
        tuple(
            row.model_copy(update={"observations": row.observations[::-1]})
            for row in histories[::-1]
        ),
    )
    assert (
        evaluate_pretrade(
            candidate, policy, reverse, quote_buy_cash=synthetic_quote
        ).decision_sha256
        == result.decision_sha256
    )
    sector_only = evaluate_pretrade(
        candidate, concentration_policy(correlated_cap=None), ctx, quote_buy_cash=synthetic_quote
    )
    assert sector_only.quantity == 10
    reject = evaluate_pretrade(
        candidate, concentration_policy(sector_cap="0.20"), ctx, quote_buy_cash=synthetic_quote
    )
    assert reject.status == DecisionStatus.REJECTED
    assert reject.checks[-1].reason == Reason.SECTOR_EXPOSURE_LIMIT


@pytest.mark.parametrize("case", ["missing", "unverified", "expired", "conflict", "future"])
def test_sector_rejects_missing_or_ineligible_classification(case):
    candidate, base, sectors, _ = concentration_fixture()
    match case:
        case "missing":
            sectors = sectors[1:]
        case "unverified":
            sectors = (sector(SYMBOL, verified=False), *sectors[1:])
        case "expired":
            sectors = (
                sector(
                    SYMBOL,
                    effective_from=NOW.date() - timedelta(days=1),
                    effective_until=NOW.date(),
                ),
                *sectors[1:],
            )
        case "conflict":
            sectors = (*sectors, sector(SYMBOL, "another"))
        case "future":
            sectors = (sector(SYMBOL, available_at_utc=NOW + timedelta(seconds=1)), *sectors[1:])
    result = evaluate_pretrade(
        candidate,
        concentration_policy(correlated_cap=None),
        concentration_context(base, sectors),
        quote_buy_cash=synthetic_quote,
    )
    assert result.status == DecisionStatus.REJECTED
    assert result.checks[-1].reason == (
        Reason.MISSING_SECTOR if case in ("missing", "future") else Reason.INVALID_SECTOR
    )


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("missing", Reason.MISSING_RETURN_HISTORY),
        ("constant", Reason.CONSTANT_RETURNS),
        ("insufficient", Reason.INSUFFICIENT_ALIGNED_RETURNS),
        ("delayed", Reason.INSUFFICIENT_ALIGNED_RETURNS),
        ("stale", Reason.STALE_CORRELATION),
        ("unaligned", Reason.INSUFFICIENT_ALIGNED_RETURNS),
        ("duplicate", Reason.INVALID_RETURN_HISTORY),
    ],
)
def test_correlation_requires_usable_causally_aligned_nonconstant_returns(case, reason):
    candidate, base, _, histories = concentration_fixture()
    target, peer, other = histories
    values = (-0.01, 0.01, -0.02, 0.03)
    match case:
        case "missing":
            peer = history(PEER, ())
        case "constant":
            peer = history(PEER, (0.01,) * 4)
        case "insufficient":
            peer = history(PEER, values[:3])
        case "delayed":
            peer = history(PEER, values, availability_delay=timedelta(seconds=20))
        case "stale":
            target, peer, other = (
                history(row.instrument_id, values, cutoff=NOW - timedelta(minutes=3))
                for row in histories
            )
        case "unaligned":
            peer = history(PEER, values, cutoff=NOW - timedelta(seconds=30))
        case "duplicate":
            peer = peer.model_copy(
                update={"observations": (*peer.observations, peer.observations[-1])}
            )
    result = evaluate_pretrade(
        candidate,
        concentration_policy(sector_cap=None),
        concentration_context(base, histories=(target, peer, other)),
        quote_buy_cash=synthetic_quote,
    )
    assert result.status == DecisionStatus.REJECTED and result.checks[-1].reason == reason


def test_later_returns_and_sector_reclassifications_do_not_change_earlier_decision():
    candidate, base, sectors, histories = concentration_fixture()
    policy = concentration_policy()
    original = evaluate_pretrade(
        candidate,
        policy,
        concentration_context(base, sectors, histories),
        quote_buy_cash=synthetic_quote,
    )
    future_cutoff = NOW + timedelta(minutes=1)
    for modified_value in (-0.9, 1.8):
        future = history(PEER, (modified_value,), cutoff=future_cutoff).observations[0]
        later = histories[1].model_copy(
            update={"observations": (*histories[1].observations, future)}
        )
        reclassified = sector(PEER, "finance", available_at_utc=future_cutoff)
        ctx = concentration_context(
            base, (*sectors, reclassified), (histories[0], later, histories[2])
        )
        repeated = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
        assert repeated.decision_sha256 == original.decision_sha256


def test_concentration_preserves_inventory_backed_exit_without_evidence():
    _, base, _, _ = concentration_fixture()
    sell = proposal(quantity=5, side="SELL", stop=None, order_type="STOP_MARKET", stop_price="95")
    ctx = concentration_context(base).model_copy(update={"exposure": None, "market": None})
    result = evaluate_pretrade(sell, concentration_policy(), ctx)
    assert result.status == DecisionStatus.APPROVED and result.quantity == 5


def test_sector_limit_reduces_simulator_order_before_reservation():
    candidate = proposal(quantity=30)
    ctx = context(candidate)
    accountant = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal("10000"), portfolio_id="fixture-account"),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=NOW,
    )
    try:
        sim = OhlcExecutionSimulator(accountant=accountant)
        options = dict(
            registry=InstrumentRegistry.from_instruments((instrument(),)),
            policy=concentration_policy(sector_cap="0.15", correlated_cap=None),
            as_of_utc=NOW,
            market=ctx.market,
            instrument_evidence=ctx.instrument,
        )
        rejected, orders = sim.submit_pretrade_checked(candidate, **options)
        assert rejected.status == DecisionStatus.REJECTED and not orders
        assert rejected.checks[-1].reason == Reason.MISSING_SECTOR
        assert accountant.cash_ledger.reserved_cash == 0
        decision, (order,) = sim.submit_pretrade_checked(
            candidate,
            **options,
            concentration=ConcentrationEvidence(classifications=(sector(SYMBOL),)),
        )
        assert decision.status == DecisionStatus.REDUCED and decision.quantity == 10
        assert order.requested_quantity == 10 and not order.rejection_reason
        assert accountant.cash_ledger.reserved_cash == decision.sizing.cash_quotes[0].required_cash
        accountant.cash_ledger.verify_reconciliation()
    finally:
        accountant.close()


def allocated_proposal(strategy="fixture", *, key="new", product="DELIVERY", **kwargs):
    candidate = proposal(**kwargs)
    return candidate.model_copy(
        update={
            "intent": candidate.intent.model_copy(
                update={
                    "strategy_id": strategy,
                    "intent_id": f"intent_{key}_fixture",
                    "idempotency_key": f"idem_{key}_fixture",
                    "product_type": ProductType(product),
                }
            )
        }
    )


def strategy_budget(strategy, product="DELIVERY", priority=0, capital="0.5", risk="0.04"):
    return StrategyBudget(
        strategy_id=strategy,
        product_type=product,
        priority=priority,
        capital_fraction=capital,
        planned_risk_fraction=risk,
    )


def allocation_policy(
    *, strategies=None, reserve="0", intraday="0.7", positional="0.7", group_risk="0.2", base=None
):
    base = base or sizing_policy()
    return RiskPolicy.model_validate(
        base.model_dump()
        | {
            "schema_version": "1.3.0",
            "allocation": AllocationLimits(
                strategies=strategies
                if strategies is not None
                else (
                    strategy_budget("fixture"),
                    strategy_budget("other"),
                ),
                intraday=AllocationBudget(
                    capital_fraction=intraday, planned_risk_fraction=group_risk
                ),
                positional=AllocationBudget(
                    capital_fraction=positional, planned_risk_fraction=group_risk
                ),
                minimum_cash_fraction=reserve,
            ),
        }
    )


def allocation_context(base, holdings=(), pending=()):
    return RiskContext.model_validate(
        base.model_dump()
        | {
            "schema_version": "1.3.0",
            "allocation": AllocationEvidence(holdings=holdings, pending_buys=pending),
        }
    )


def owner(strategy, quantity, *, instrument_id=SYMBOL, product="DELIVERY", digest="a"):
    return StrategyHolding(
        instrument_id=instrument_id,
        strategy_id=strategy,
        product_type=product,
        quantity=quantity,
        acquisition_sha256=digest * 64,
    )


@pytest.mark.parametrize(
    ("capital", "risk", "quantity", "reason"),
    [
        ("0.15", "0.2", 5, Reason.STRATEGY_CAPITAL_LIMIT),
        ("0.05", "0.2", 0, Reason.STRATEGY_CAPITAL_LIMIT),
        ("0.80", "0.0075", 10, Reason.STRATEGY_PLANNED_RISK_LIMIT),
        ("0.80", "0.004", 0, Reason.STRATEGY_PLANNED_RISK_LIMIT),
    ],
)
def test_strategy_allocation_counts_only_owned_shares_in_a_shared_instrument(
    capital,
    risk,
    quantity,
    reason,
):
    candidate = allocated_proposal(quantity=30)
    base = sizing_context(candidate, cash="8000", positions=(holding(candidate, 20),))
    ctx = allocation_context(base, (owner("fixture", 5), owner("other", 15, digest="b")))
    policy = allocation_policy(
        strategies=(
            strategy_budget("fixture", capital=capital, risk=risk),
            strategy_budget("other"),
        )
    )
    result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
    # A ₹1,000 capital headroom buys one five-share lot at ₹502, with ₹2 fixed fees.
    assert result.quantity == quantity
    assert result.status == (DecisionStatus.REDUCED if quantity else DecisionStatus.REJECTED)
    assert reason in {check.reason for check in result.checks}
    assert result.sizing.allocation.strategy_capital_used == 500
    assert result.sizing.allocation.group_capital_used == 2000
    assert result.sizing.allocation.strategy_planned_risk_used == 25


@pytest.mark.parametrize("product", ["DELIVERY", "INTRADAY"])
def test_product_group_capital_and_risk_count_other_strategy_pending_reservations(product):
    candidate = allocated_proposal(quantity=30, product=product)
    pending_order = working(name="pending_alloc", side="BUY", quantity=10)
    pending = PendingBuyRisk(
        order_id=pending_order.order_id,
        entry_bound="100",
        protective_stop="95",
        reserved_cash="1002",
    )
    base = sizing_context(candidate, orders=(pending_order,), pending=(pending,))
    budgets = (strategy_budget("fixture", product), strategy_budget("other", product))
    ctx = allocation_context(
        base,
        pending=(
            StrategyPendingBuy(
                order_id=pending.order_id,
                strategy_id="other",
                product_type=product,
            ),
        ),
    )
    for policy, reason in (
        (
            allocation_policy(strategies=budgets, intraday="0.21", positional="0.21"),
            Reason.GROUP_CAPITAL_LIMIT,
        ),
        (allocation_policy(strategies=budgets, group_risk="0.01"), Reason.GROUP_PLANNED_RISK_LIMIT),
    ):
        result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
        assert result.quantity == 10 and result.status == DecisionStatus.REDUCED
        assert reason in {check.reason for check in result.checks}
        used = result.sizing.allocation
        assert used.strategy_capital_used == 0
        assert used.group_capital_used == 1002 and used.group_planned_risk_used == 50


@pytest.mark.parametrize(("reserve", "quantity"), [("0.8998", 10), ("0.899801", 5), ("0.95", 0)])
def test_minimum_cash_reserve_uses_exact_fee_quote(reserve, quantity):
    candidate = allocated_proposal(quantity=25)
    ctx = allocation_context(sizing_context(candidate))
    result = evaluate_pretrade(
        candidate, allocation_policy(reserve=reserve), ctx, quote_buy_cash=synthetic_quote
    )
    assert result.quantity == quantity and result.checks[-1].reason == Reason.MINIMUM_CASH_RESERVE


def test_unknown_and_inconsistent_attribution_blocks_buys_but_preserves_exits():
    candidate = allocated_proposal(quantity=10)
    base = sizing_context(candidate, cash="9000", positions=(holding(candidate, 10),))
    policy = allocation_policy()
    for rows, reason in (
        ((), Reason.MISSING_STRATEGY_ATTRIBUTION),
        ((owner("fixture", 15),), Reason.INCONSISTENT_STRATEGY_ATTRIBUTION),
        ((owner("unregistered", 10),), Reason.INCONSISTENT_STRATEGY_ATTRIBUTION),
        ((owner("fixture", 10, product="INTRADAY"),), Reason.INCONSISTENT_STRATEGY_ATTRIBUTION),
    ):
        ctx = allocation_context(base, rows)
        result = evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
        assert result.status == DecisionStatus.REJECTED and result.checks[-1].reason == reason
    sell = allocated_proposal(
        strategy="unregistered",
        side="SELL",
        quantity=10,
        stop=None,
        order_type="STOP_MARKET",
        stop_price="95",
    )
    sold = evaluate_pretrade(sell, policy, ctx.model_copy(update={"market": None}))
    assert sold.status == DecisionStatus.APPROVED and sold.quantity == 10
    with pytest.raises(ValidationError):
        allocation_policy(
            strategies=(strategy_budget("fixture"), strategy_budget("fixture", "INTRADAY"))
        )
    mismatch = allocated_proposal(product="INTRADAY")
    assert (
        evaluate_pretrade(
            mismatch,
            policy,
            allocation_context(sizing_context(mismatch)),
            quote_buy_cash=synthetic_quote,
        )
        .checks[-1]
        .reason
        == Reason.STRATEGY_PRODUCT_MISMATCH
    )


def test_allocation_preserves_portfolio_caps_and_binds_ownership_not_just_quantity():
    candidate = allocated_proposal(quantity=25)
    base = sizing_context(candidate, cash="9000", positions=(holding(candidate, 10),))
    policy = allocation_policy(base=sizing_policy(max_gross_exposure_fraction="0.15"))
    first = allocation_context(base, (owner("other", 5, digest="b"), owner("fixture", 5)))
    equivalent = allocation_context(base, first.allocation.holdings[::-1])
    changed = allocation_context(base, (owner("other", 10),))
    results = [
        evaluate_pretrade(candidate, policy, ctx, quote_buy_cash=synthetic_quote)
        for ctx in (first, equivalent, changed)
    ]
    assert all(row.quantity == 5 for row in results)
    assert Reason.GROSS_EXPOSURE_LIMIT in {check.reason for check in results[0].checks}
    assert results[0].decision_sha256 == results[1].decision_sha256
    assert results[0].decision_sha256 != results[2].decision_sha256


def allocation_accountant(*, opened_at=NOW):
    return PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal("10000"), portfolio_id="fixture-account"),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=opened_at,
    )


def test_simulator_priority_and_ties_share_evolving_pending_allocation():
    budgets = (
        strategy_budget("fixture", priority=2),
        strategy_budget("other", priority=1),
        strategy_budget("another", priority=1),
    )
    policy = allocation_policy(strategies=budgets, positional="0.155")
    proposals = (
        allocated_proposal("fixture", key="z", quantity=10),
        allocated_proposal("another", key="b", quantity=10),
        allocated_proposal("other", key="w", quantity=10),
        allocated_proposal("another", key="a", quantity=10),
    )

    def run(sequence):
        ctx = context(sequence[0])
        accountant = allocation_accountant()
        try:
            sim = OhlcExecutionSimulator(accountant=accountant)
            results = sim.submit_pretrade_batch(
                sequence,
                policy=policy,
                registry=InstrumentRegistry.from_instruments((instrument(),)),
                as_of_utc=NOW,
                instruments={SYMBOL: ctx.instrument},
                markets={SYMBOL: ctx.market},
            )
            accountant.cash_ledger.verify_reconciliation()
            assert accountant.cash_ledger.reserved_cash == sum(
                row.sizing.cash_quotes[0].required_cash
                for row, orders in results
                if orders and row.quantity == 10
            ) + accountant.cash_ledger.reserved_for_order(results[1][1][0].order_id)
            return results
        finally:
            accountant.close()

    first = run(proposals)
    assert [row.quantity for row, _ in first] == [10, 5, 0, 0]
    assert [row.sizing.allocation.strategy_id for row, _ in first] == [
        "another",
        "another",
        "other",
        "fixture",
    ]
    assert [order.intent_id for _, orders in first for order in orders] == [
        proposals[3].intent.intent_id,
        proposals[1].intent.intent_id,
    ]
    assert first[2][0].checks[-1].reason == Reason.GROUP_CAPITAL_LIMIT
    assert first == run(proposals[::-1])


def test_simulator_attributes_shared_instrument_fills_and_pending_remainder_to_source_orders():
    registry = InstrumentRegistry.from_instruments((instrument(),))
    first = allocated_proposal(key="first", quantity=5)
    second = allocated_proposal("other", key="second", quantity=10)
    ctx = context(first)
    policy = allocation_policy()
    accountant = allocation_accountant()
    try:
        sim = OhlcExecutionSimulator(accountant=accountant)
        for candidate in (first, second):
            decision, (order,) = sim.submit_pretrade_checked(
                candidate,
                policy=policy,
                registry=registry,
                as_of_utc=NOW,
                instrument_evidence=ctx.instrument,
                market=ctx.market,
            )
            assert decision.status == DecisionStatus.APPROVED and not order.rejection_reason
        at = NOW + timedelta(minutes=2)
        candle = CandleObservation(
            instrument_id=SYMBOL,
            timeframe=Timeframe.M1,
            bar_open_time_utc=at - timedelta(minutes=1),
            bar_close_time_utc=at,
            event_time_utc=at,
            availability_time_utc=at,
            effective_availability_time_utc=at,
            availability_source=AvailabilitySource.OBSERVED,
            source="synthetic",
            adjustment_status=AdjustmentStatus.RAW,
            open_scaled=1000000,
            high_scaled=1000000,
            low_scaled=1000000,
            close_scaled=1000000,
            volume=100,
            is_complete=True,
            quality_flags=(),
            sequence_number=1,
        )
        calendar = ExchangeCalendar.from_entries(
            (
                TradingDayEntry(
                    trading_date=NOW.date(),
                    is_trading_day=True,
                    session=SessionSchedule(),
                    availability_source="OBSERVED",
                    availability_time_utc=NOW,
                    source_id="synthetic",
                ),
            )
        )
        fills = sim.process_observation_batch(
            ObservationBatch(
                decision_time_utc=at,
                earliest_executable_time_utc=at,
                is_warmup=False,
                observations=(candle,),
            ),
            registry=registry,
            calendar=calendar,
        )
        assert tuple(fill.quantity for fill in fills) == (5, 5)
        assert accountant.position_for(SYMBOL) == 10
        mark = ctx.market.model_copy(update={"event_at_utc": at, "available_at_utc": at})
        evidence = PositionRiskEvidence(
            quantity=10, market=mark, protective_stop="95", stop_available_at_utc=NOW
        )
        candidate = allocated_proposal(key="third", quantity=5)
        decision, _ = sim.submit_pretrade_checked(
            candidate,
            registry=registry,
            policy=policy,
            as_of_utc=at,
            market=mark,
            instrument_evidence=ctx.instrument,
            position_risk=(evidence,),
        )
        assert decision.status == DecisionStatus.REJECTED
        assert decision.checks[-1].reason == Reason.UNVERIFIED_PROTECTION
        usage = decision.sizing.allocation
        assert usage.strategy_capital_used == 500 and usage.strategy_planned_risk_used == 25
        assert usage.group_capital_used > 1500 and usage.group_capital_used < 1510
        assert usage.group_planned_risk_used == Decimal("76.25")
        assert decision.sizing.held_gross == 1000 and decision.sizing.pending_gross == Decimal(
            "501.25"
        )
        accountant.cash_ledger.verify_reconciliation()
    finally:
        accountant.close()


def test_allocation_and_sector_caps_combine_under_same_policy():
    candidate = allocated_proposal(quantity=25)
    ctx = concentration_context(sizing_context(candidate), (sector(SYMBOL),))
    policy = allocation_policy(base=concentration_policy(sector_cap="0.10", correlated_cap=None))
    decision = evaluate_pretrade(
        candidate, policy, allocation_context(ctx), quote_buy_cash=synthetic_quote
    )
    assert decision.quantity == 10
    assert Reason.SECTOR_EXPOSURE_LIMIT in {check.reason for check in decision.checks}
    assert decision.sizing.allocation.strategy_capital_used == 0
    assert decision.sizing.concentration.sector_exposure == 0


def test_loss_halt_preserves_orders_until_explicit_cancellation_and_allows_protection(tmp_path):
    from quantedge.backtesting.orders import OrderStatus
    from quantedge.portfolio.accounting import MarketValuationQuote
    from quantedge.risk import LossControlError, LossMonitor
    from tests.unit.test_portfolio_loss_controls import OPEN, calendar_entries, loss_policy

    registry = InstrumentRegistry.from_instruments((instrument(),))
    calendar = ExchangeCalendar.from_entries(calendar_entries())
    candidate = proposal(quantity=5)
    ctx = context(candidate)
    accountant = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal(10000), portfolio_id="fixture-account"),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=OPEN,
    )
    try:
        accountant.seed_position(
            instrument_id=SYMBOL, quantity=20, average_price=Decimal(100), at_utc=OPEN
        )
        limits = loss_policy()
        loss = LossMonitor.initialize(
            tmp_path / "admission.sqlite",
            limits,
            accountant.value_portfolio(as_of_utc=OPEN),
            at=OPEN,
            calendar=calendar,
        )
        sim = OhlcExecutionSimulator(accountant=accountant, loss_monitor=loss)
        accountant.update_market_quotes(
            (MarketValuationQuote(instrument_id=SYMBOL, observed_at_utc=NOW, price=Decimal(100)),)
        )
        check = dict(
            registry=registry,
            policy=limits,
            as_of_utc=NOW,
            instrument_evidence=ctx.instrument,
            market=ctx.market,
            position_risk=(holding(candidate, 20),),
        )
        blocked, orders = sim.submit_pretrade_checked(candidate, **check)
        assert not orders and blocked.checks[-1].reason == Reason.LOSS_EVIDENCE_STALE
        sim.observe_portfolio_loss(at=NOW, calendar=calendar)
        rejected, orders = sim.submit_pretrade_checked(candidate, **check)
        assert not orders and rejected.checks[-1].reason == Reason.UNVERIFIED_PROTECTION
        # Check the separate loss-only route on the attached monitor.
        (entry,) = sim.submit_intent(
            candidate.intent,
            registry=registry,
            as_of_utc=NOW,
            reference_prices={SYMBOL: Decimal(100)},
        )
        assert entry.status == OrderStatus.OPEN
        cash = accountant.cash_ledger.reserved_cash
        assert cash > 0
        loss.emergency_halt(at=NOW, operator_id="research-owner", detail="synthetic emergency")
        competing = candidate.model_copy(
            update={
                "intent": candidate.intent.model_copy(
                    update={
                        "intent_id": "competing_fixture",
                        "idempotency_key": "competing_fixture",
                    }
                )
            }
        )
        denied, orders = sim.submit_pretrade_checked(competing, **check)
        assert denied.checks[-1].reason == Reason.LOSS_MANUAL_HALT and not orders
        assert accountant.cash_ledger.reserved_cash == cash
        assert sim.active_orders_snapshot(SYMBOL) == (entry,)

        sell = proposal(
            side="SELL", quantity=5, stop=None, order_type="STOP_MARKET", stop_price="95"
        )
        sell = sell.model_copy(
            update={
                "intent": sell.intent.model_copy(
                    update={"intent_id": "protect_fixture", "idempotency_key": "protect_fixture"}
                )
            }
        )
        approved_exit, (protective,) = sim.submit_pretrade_checked(sell, **check)
        assert approved_exit.status == DecisionStatus.APPROVED
        assert protective.status == OrderStatus.TRIGGER_PENDING

        sim.observe_portfolio_loss(at=NOW, calendar=calendar)
        with pytest.raises(LossControlError, match="no working buys"):
            sim.reset_portfolio_loss(at=NOW, operator_id="research-owner", detail="early reset")
        (cancelled,) = sim.cancel_loss_halt_buys(at=NOW)
        assert cancelled.order_id == entry.order_id and cancelled.status == OrderStatus.CANCELLED
        assert sim.cancel_loss_halt_buys(at=NOW) == ()
        assert sim.active_orders_snapshot(SYMBOL) == (protective,)
        assert accountant.cash_ledger.reserved_cash == 0
        assert accountant.position_ledger.reserved_sell_for(SYMBOL) == 5
        recovered = sim.reset_portfolio_loss(
            at=NOW, operator_id="research-owner", detail="confirmed"
        )
        assert recovered.event == "reset"
        accountant.cash_ledger.verify_reconciliation()
    finally:
        accountant.close()
