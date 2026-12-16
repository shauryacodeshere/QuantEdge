"""Regression coverage for the local governed position-ownership boundary."""

from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.orders import OrderExecutionError, OrderStatus
from quantedge.portfolio import OrderSide, TimeInForce
from quantedge.risk import DecisionStatus, PositionRiskEvidence, Reason
from quantedge.risk.allocation import allocation_usage
from tests.unit.test_governed_replay import (
    NOW,
    PEER,
    SYMBOL,
    admit,
    batch,
    complete_policy,
    concentration,
    governed_fixture,
    mark,
    order,
)
from tests.unit.test_pretrade_risk import (
    allocation_context,
    holding,
    sizing_context,
    strategy_budget,
)
from tests.unit.test_protection_failure_recovery import market_evidence


def at(minutes):
    return NOW + timedelta(minutes=minutes)


def carried_exit(strategy, when):
    proposal = order(
        strategy=strategy, key=f"{strategy}-exit", at=when, quantity=5, side="SELL", stop=None
    )
    intent = proposal.intent
    leg = intent.legs[0].model_copy(update={"time_in_force": TimeInForce.GTC})
    return proposal.model_copy(update={"intent": intent.model_copy(update={"legs": (leg,)})})


def test_legacy_reproduces_fifo_ownership_and_budget_mismatch(tmp_path):
    _, book, _, registry, refs, calendar = governed_fixture(tmp_path / "legacy.sqlite")
    sim = OhlcExecutionSimulator(accountant=book)
    fixture = (sim, book, None, registry, refs, calendar)

    def place(strategy, minute, side):
        when = at(minute)
        proposal = order(
            strategy=strategy, key=f"{strategy}-{minute}", at=when, quantity=5, side=side, stop=None
        )
        intent = proposal.intent
        leg = intent.legs[0].model_copy(update={"time_in_force": TimeInForce.DAY})
        return sim.submit_intent(
            intent.model_copy(update={"legs": (leg,)}),
            registry=registry,
            reference_prices={SYMBOL: Decimal(100)},
        )[0]

    def budgets(quantity):
        usage = {}
        for owner in ("fixture", "other"):
            candidate = order(strategy=owner)
            ctx = sizing_context(candidate, positions=(holding(candidate, quantity),))
            attributed = sim._pretrade_allocation(book, ctx.exposure)
            context = allocation_context(ctx, holdings=attributed.holdings)
            assessment, reason = allocation_usage(
                complete_policy().allocation,
                context,
                context.account,
                candidate.intent,
                Decimal(10000),
            )
            assert reason == Reason.OK
            usage[owner] = (assessment.strategy_capital_used, assessment.strategy_planned_risk_used)
        return usage

    try:
        place("fixture", 0, "BUY")
        (first,) = mark(fixture, batch(at(1), (SYMBOL, 100, 100, 100, 100)))
        place("other", 1, "BUY")
        (second,) = mark(fixture, batch(at(2), (SYMBOL, 100, 100, 100, 100)))
        assert budgets(10) == {"fixture": (500, 25), "other": (500, 25)}
        exit_order = place("other", 2, "SELL")
        (exit_fill,) = mark(fixture, batch(at(3), (SYMBOL, 100, 100, 100, 100)))
        assert exit_fill.order_id == exit_order.order_id and exit_order.strategy_id == "other"
        surviving_lots = book.position_ledger.get_position(SYMBOL).open_lots
        assert tuple(lot.fill_id for lot in surviving_lots) == (second.fill_id,)
        assert first.fill_id != second.fill_id
        assert budgets(5) == {"fixture": (0, 0), "other": (500, 25)}
        book.verify_reconciliation()
    finally:
        book.close()


@pytest.mark.parametrize(
    ("allocations", "cash_reserve", "winner"),
    [
        ((strategy_budget("fixture"), strategy_budget("other")), "0", "fixture"),
        (
            (strategy_budget("fixture", priority=9), strategy_budget("other", priority=1)),
            "0.10",
            "other",
        ),
        (
            (
                strategy_budget("fixture", priority=9),
                strategy_budget("other", priority=1),
                strategy_budget("intraday", "INTRADAY", priority=0),
            ),
            "0.05",
            "other",
        ),
    ],
)
def test_batch_retains_single_owner_under_equal_reversed_and_mixed_product_allocations(
    tmp_path, allocations, cash_reserve, winner
):
    base = complete_policy()
    policy = base.model_validate(
        base.model_dump()
        | {
            "allocation": base.allocation.model_dump()
            | {"strategies": allocations, "minimum_cash_fraction": Decimal(cash_reserve)}
        }
    )
    fixture = governed_fixture(tmp_path / "governed.sqlite", policy=policy)
    sim, book, _, registry, refs, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 100, 100, 100)))
        proposals = (order(strategy="other", key="B"), order(strategy="fixture", key="A"))
        outcomes = sim.submit_pretrade_batch(
            proposals,
            policy=policy,
            registry=registry,
            as_of_utc=NOW,
            instruments=refs,
            markets={SYMBOL: market_evidence(SYMBOL, NOW)},
            concentration=concentration(NOW),
        )
        (_, admitted), (denied, competing) = outcomes
        (entry,) = admitted
        assert entry.strategy_id == winner
        assert denied.status == DecisionStatus.REJECTED and not competing
        assert denied.checks[-1].reason == Reason.STRATEGY_OWNERSHIP_CONFLICT
        assert (
            book.cash_ledger.reserved_for_order(entry.order_id)
            == book.cash_ledger.reserved_cash
            > 0
        )

        same_owner, _ = admit(fixture, order(strategy=winner, key="same-owner-pending", quantity=5))
        assert same_owner.checks[-1].reason == Reason.STRATEGY_OWNERSHIP_CONFLICT
        (partial,) = mark(fixture, batch(at(1), (SYMBOL, 100, 98, 100, 50)))
        assert partial.order_id == entry.order_id and partial.is_partial and partial.quantity == 5
        assert book.cash_ledger.reserved_cash == 0
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        assert stop.strategy_id == winner and stop.remaining_quantity == 5
        assert stop.status == OrderStatus.TRIGGER_PENDING
        stranger = "fixture" if winner == "other" else "other"
        for buyer in (winner, stranger):
            denied, orders = sim.submit_pretrade_checked(
                order(strategy=buyer, key=f"{buyer}-scale-in", at=at(1), quantity=5),
                policy=policy,
                registry=registry,
                as_of_utc=at(1),
                instrument_evidence=refs[SYMBOL],
                market=market_evidence(SYMBOL, at(1)),
                position_risk=(
                    PositionRiskEvidence(
                        quantity=5,
                        market=market_evidence(SYMBOL, at(1)),
                        protective_stop=stop.stop_price,
                        stop_available_at_utc=stop.accepted_at_utc,
                    ),
                ),
                concentration=concentration(at(1)),
            )
            assert not orders and denied.status == DecisionStatus.REJECTED
            assert denied.checks[-1].reason == Reason.WORKING_ORDER_CONFLICT
        with pytest.raises(OrderExecutionError, match="verified ownership"):
            sim.submit_intent(carried_exit(stranger, at(1)).intent, registry=registry)
        (exit_fill,) = mark(fixture, batch(at(2), (SYMBOL, 94, 94, 100, 100)))
        assert exit_fill.order_id == stop.order_id and exit_fill.side == OrderSide.SELL
        assert book.position_for(SYMBOL) == book.position_ledger.reserved_sell_for(SYMBOL) == 0
        assert not sim.active_orders_snapshot(SYMBOL)
        approved, (transferred,) = admit(
            fixture, order(strategy=stranger, key="new-owner-after-close", at=at(2), quantity=5)
        )
        assert approved.status == DecisionStatus.APPROVED and transferred.strategy_id == stranger
        book.verify_reconciliation()
    finally:
        book.close()


@pytest.mark.parametrize(
    "corruption", ["missing_acquisition", "foreign_working_exit", "missing_reserve"]
)
def test_inconsistent_ownership_evidence_blocks_admission_and_sell_matching(tmp_path, corruption):
    fixture = governed_fixture(tmp_path / f"{corruption}.sqlite")
    sim, book, _, registry, _, _ = fixture
    try:
        mark(fixture, batch(at(0), (SYMBOL, 100, 100, 100, 100)))
        admit(fixture, order(quantity=5))
        mark(fixture, batch(at(1), (SYMBOL, 100, 99, 100, 100)))
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        ledger = book.position_ledger
        if corruption == "missing_acquisition":
            snapshot = ledger.snapshot_state()
            position = snapshot["positions"][SYMBOL]
            (lot,) = position.open_lots
            snapshot["positions"][SYMBOL] = position.model_copy(
                update={
                    "open_lots": (
                        lot.model_copy(update={"fill_id": "missing_existing_acquisition"}),
                    ),
                }
            )
            ledger.restore_state(snapshot)
        elif corruption == "missing_reserve":
            ledger.sync_sell_reservation_remaining(
                instrument_id=SYMBOL,
                reservation_key=stop.order_id,
                remaining_quantity=0,
                at_utc=at(1),
            )
        else:
            machine = sim._machines[stop.order_id]
            snapshot = machine.snapshot_state()
            snapshot["order"] = stop.model_copy(update={"strategy_id": "other"})
            machine.restore_state(snapshot)
        for strategy in ("fixture", "other"):
            with pytest.raises(OrderExecutionError, match="verified ownership"):
                sim.submit_intent(carried_exit(strategy, at(1)).intent, registry=registry)
        assert not mark(fixture, batch(at(2), (SYMBOL, 94, 93, 100, 100)))
        assert book.position_for(SYMBOL) == 5
        (unchanged,) = sim.active_orders_snapshot(SYMBOL)
        assert unchanged.order_id == stop.order_id and not unchanged.stop_triggered
        decision, orders = admit(
            fixture, order(PEER, "other", key="corrupt-account", at=at(2), quantity=5)
        )
        assert decision.status == DecisionStatus.REJECTED and not orders
    finally:
        book.close()
