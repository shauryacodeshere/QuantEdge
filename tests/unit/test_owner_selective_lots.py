"""FIFO, reservation and lifecycle regressions for synthetic owner-selective delivery."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting.orders import OrderExecutionError
from quantedge.portfolio import (
    OrderSide,
    PortfolioError,
    PositionLedger,
    ProductType,
    TimeInForce,
)
from quantedge.risk import DecisionStatus, PositionRiskEvidence, Reason
from tests.unit.test_causal_session_governance import causal_fixture, delay
from tests.unit.test_governed_replay import (
    CLOSE,
    NOW,
    OPEN,
    SYMBOL,
    batch,
    concentration,
    mark,
    order,
)
from tests.unit.test_protection_failure_recovery import market_evidence


def instant(minutes):
    return NOW + timedelta(minutes=minutes)


def tape(minutes, opening, low, close, volume=100):
    return batch(instant(minutes), (SYMBOL, opening, low, close, volume))


def book_fixture(path, hook=None, **kwargs):
    return causal_fixture(path, owner_selective_lots=True, hook=hook, **kwargs)


def buy(fixture, owner, minutes, price, *, stop, quantity=5):
    sim, _, _, registry, refs, _ = fixture
    at = instant(minutes)
    quote = market_evidence(SYMBOL, at).model_copy(update={"price": Decimal(price)})
    portfolio_risk = ()
    evidence = sim.position_stop_evidence(SYMBOL, at)
    if evidence is not None:
        portfolio_risk = (
            PositionRiskEvidence(
                quantity=sim.position_for(SYMBOL),
                market=quote,
                protective_stop=evidence[0],
                stop_available_at_utc=evidence[1],
            ),
        )
    return sim.submit_pretrade_checked(
        order(SYMBOL, owner, key=f"{owner}-{minutes}", quantity=quantity, at=at, stop=stop),
        policy=sim.governed_policy,
        registry=registry,
        instrument_evidence=refs[SYMBOL],
        market=quote,
        position_risk=portfolio_risk,
        as_of_utc=at,
        concentration=concentration(at),
    )


def open_two(fixture, *, first=5, second=10):
    mark(fixture, tape(0, 100, 99, 100))
    a, _ = buy(fixture, "fixture", 0, 100, stop="95", quantity=first)
    assert a.status == DecisionStatus.APPROVED
    (first_fill,) = mark(fixture, tape(1, 100, 96, 120, volume=200))
    b, _ = buy(fixture, "other", 1, 120, stop="115", quantity=second)
    assert b.status == DecisionStatus.APPROVED, b.checks
    (second_fill,) = mark(fixture, tape(2, 120, 118, 120, volume=200))
    return first_fill, second_fill


def carried_sell(owner, quantity, *, at, key="exit"):
    proposal = order(SYMBOL, owner, key=key, at=at, quantity=quantity, side="SELL", stop=None)
    intent = proposal.intent
    leg = intent.legs[0].model_copy(update={"time_in_force": TimeInForce.GTC})
    return intent.model_copy(update={"legs": (leg,)})


def test_fifo_within_owner_retains_other_cost_and_rounding_remainder():
    ledger = PositionLedger(owner_selective=True)

    def fill(key, owner, side, quantity, price, fees, remaining=None, minute=0):
        return ledger.apply_fill(
            order_id=key,
            fill_id=f"{key}-fill",
            instrument_id=SYMBOL,
            side=side,
            quantity=quantity,
            price=Decimal(price),
            fees=Decimal(fees),
            product_type=ProductType.DELIVERY,
            at_utc=instant(minute),
            strategy_id=owner,
            reservation_key=key if side == OrderSide.SELL else None,
            remaining_group_sell_qty=remaining,
        )

    fill("acquire-a1", "A", OrderSide.BUY, 5, "100", "1.01")
    fill("acquire-b1", "B", OrderSide.BUY, 5, "120", "2.03")
    fill("acquire-b2", "B", OrderSide.BUY, 5, "122", "2.01")
    ledger.reserve_for_sell(
        instrument_id=SYMBOL,
        strategy_id="B",
        reservation_key="selective-b",
        quantity=10,
        at_utc=instant(1),
    )
    after, sale = fill("selective-b", "B", OrderSide.SELL, 7, "130", "3.01", 3, minute=2)
    assert [
        (lot.strategy_id, lot.remaining_qty, lot.remaining_cost_ex_fees) for lot in after.open_lots
    ] == [
        ("A", 5, 500),
        ("B", 3, 366),
    ]
    assert after.remaining_acquisition_fees == Decimal("2.22")
    assert sale.realized_gross_pnl_delta == 66
    assert sale.realized_net_pnl_delta == Decimal("60.16")
    assert ledger.reserved_for_owner(SYMBOL, "A") == 0
    assert ledger.reserved_for_owner(SYMBOL, "B") == 3
    ledger.verify_reconciliation()


@pytest.mark.parametrize("owner", [None, "A", "unknown"])
def test_missing_or_foreign_owner_cannot_consume_b_reserved_shares(owner):
    ledger = PositionLedger(owner_selective=True)
    fields = dict(
        instrument_id=SYMBOL,
        quantity=5,
        price=Decimal(100),
        fees=Decimal(1),
        product_type=ProductType.DELIVERY,
        at_utc=NOW,
    )
    ledger.apply_fill(
        order_id="origin-b", fill_id="first-b1", side=OrderSide.BUY, strategy_id="B", **fields
    )
    ledger.reserve_for_sell(
        instrument_id=SYMBOL, strategy_id="B", reservation_key="working-b", quantity=5, at_utc=NOW
    )
    before = ledger.snapshot_state()
    with pytest.raises(PortfolioError, match="owner"):
        ledger.apply_fill(
            order_id="working-b",
            fill_id="attempt-b",
            side=OrderSide.SELL,
            strategy_id=owner,
            reservation_key="working-b",
            remaining_group_sell_qty=0,
            **fields,
        )
    assert ledger.snapshot_state() == before


def test_separate_stops_partial_exit_and_strategy_budget_release(tmp_path):
    fixture = book_fixture(tmp_path / "owners.sqlite")
    sim, book, _, _, _, _ = fixture
    try:
        a, b = open_two(fixture)
        assert a.execution_price == 100 and b.execution_price == 120
        ledger = book.position_ledger
        assert ledger.reserved_for_owner(SYMBOL, "fixture") == 5
        assert ledger.reserved_for_owner(SYMBOL, "other") == 10
        stops = {row.strategy_id: row for row in sim.active_orders_snapshot(SYMBOL)}
        assert sim.position_stop_evidence(SYMBOL, instant(2))[0] == 95
        assert b.quantity == 10
        (partial,) = mark(fixture, tape(3, 120, 114, 119, volume=50))
        assert partial.order_id == stops["other"].order_id and partial.quantity == 5
        state = book.build_report(final_as_of_utc=instant(3))
        a_view, b_view = state.owner_positions
        assert (a_view.remaining_cost, b_view.remaining_cost) == (500, 600)
        assert b_view.gross_realized_pnl == -25
        assert b_view.lots[0].fill_id == b.fill_id
        assert (
            sum(p.cumulative_fees for p in state.owner_positions)
            == state.cumulative_transaction_costs
        )
        assert ledger.reserved_for_owner(SYMBOL, "other") == 5
        (last,) = mark(fixture, tape(4, 119, 118, 119))
        assert last.order_id == partial.order_id
        state = book.build_report(final_as_of_utc=instant(4))
        a_view, b_view = state.owner_positions
        assert (a_view.quantity, b_view.quantity, b_view.remaining_cost) == (5, 0, 0)
        assert b_view.gross_realized_pnl == -30
        assert a_view.lots[0].fill_id == a.fill_id
        assert ledger.reserved_for_owner(SYMBOL, "other") == 0
        decision, _ = buy(fixture, "other", 4, 119, stop="115")
        assert decision.status == DecisionStatus.APPROVED
        usage = decision.sizing.allocation
        assert usage.strategy_capital_used == usage.strategy_planned_risk_used == 0
        assert decision.sizing.held_gross == usage.group_capital_used == 595
        assert usage.group_planned_risk_used == 120
    finally:
        book.close()


def test_same_instrument_simultaneous_orders_and_cross_owner_exit_denial(tmp_path):
    fixture = book_fixture(tmp_path / "simultaneous.sqlite")
    sim, book, monitor, registry, refs, _ = fixture
    try:
        mark(fixture, tape(0, 100, 99, 100))
        proposals = (order(quantity=5), order(SYMBOL, "other", key="other", quantity=5))
        results = sim.submit_pretrade_batch(
            proposals,
            policy=sim.governed_policy,
            registry=registry,
            as_of_utc=NOW,
            instruments=refs,
            markets={SYMBOL: market_evidence(SYMBOL, NOW)},
            concentration=concentration(NOW),
        )
        assert all(d.status == DecisionStatus.APPROVED for d, _ in results)
        assert len(mark(fixture, tape(1, 100, 99, 100))) == 2
        assert buy(fixture, "fixture", 1, 100, stop="95")[0].status == DecisionStatus.REJECTED
        with pytest.raises(OrderExecutionError, match="verified ownership"):
            sim.submit_intent(carried_sell("foreign", 5, at=instant(1)), registry=registry)
        with pytest.raises(OrderExecutionError, match="owner"):
            sim.replace_governed_stop(
                carried_sell("foreign", 5, at=instant(1)), registry=registry, at=instant(1)
            )
        (b_stop,) = [
            row for row in sim.active_orders_snapshot(SYMBOL) if row.strategy_id == "other"
        ]
        with pytest.raises(OrderExecutionError, match="replacement"):
            sim.cancel_order(b_stop.order_id, at_utc=instant(1))

        # Competing replacements by the same owner cannot release or claim the peer's stop.
        def attempt(key):
            try:
                return sim.replace_governed_stop(
                    carried_sell("fixture", 5, at=instant(1), key=key),
                    registry=registry,
                    at=instant(1),
                )
            except OrderExecutionError:
                return None

        with ThreadPoolExecutor(max_workers=2) as executor:
            assert (
                sum(row is not None for row in executor.map(attempt, ("compete-1", "compete-2")))
                == 1
            )
        assert b_stop in sim.active_orders_snapshot(SYMBOL)
        assert book.position_ledger.reserved_sell_for(SYMBOL) == 10
        close = delay(batch(CLOSE, (SYMBOL, 100, 99, 100, 100)), 1)
        assert not mark(fixture, close)
        assert monitor.state().last_good.closing is not None
        (a_exit,) = mark(
            fixture, batch(OPEN + timedelta(days=1, minutes=1), (SYMBOL, 100, 99, 100, 100))
        )
        assert a_exit.side == OrderSide.SELL
        assert book.position_ledger.quantity_for_owner(SYMBOL, "other") == 5
    finally:
        book.close()


def fail_second_stop():
    attempts = 0

    def hook(stage):
        nonlocal attempts
        if stage == "after_governed_protect_reservation":
            attempts += 1
            if attempts == 2:
                raise RuntimeError("second stop installation fixture")

    return hook


def test_protection_failure_recovery_cannot_touch_peer_lot_or_reservation(tmp_path):
    fixture = book_fixture(tmp_path / "recovery.sqlite", hook=fail_second_stop())
    sim, book, monitor, _, _, _ = fixture
    try:
        a, b = open_two(fixture)
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        assert stop.strategy_id == "fixture"
        (failure,) = sim.build_report(observed_through_utc=instant(2)).protection_failures
        assert failure.entry_fill_id == b.fill_id
        assert failure.unprotected_quantity == 10 and failure.protected_quantity == 0
        assert monitor.state().emergency == Reason.LOSS_SYSTEM_HALT
        mark(fixture, tape(3, 120, 118, 120))
        assert sim.reserved_sell_for(SYMBOL) == 15
        (recovery,) = mark(fixture, tape(4, 119, 117, 119))
        assert recovery.quantity == 10
        assert sim.active_orders_snapshot(SYMBOL) == (stop,)
        report = book.build_report(final_as_of_utc=instant(4))
        assert report.owner_positions[0].lots[0].fill_id == a.fill_id
        assert report.owner_positions[1].quantity == 0
        assert monitor.state().emergency == Reason.LOSS_SYSTEM_HALT
    finally:
        book.close()


def test_conflicting_lot_provenance_denies_protection_matching(tmp_path):
    fixture = book_fixture(tmp_path / "conflict.sqlite")
    sim, book, _, _, _, _ = fixture
    try:
        open_two(fixture)
        ledger = book.position_ledger
        snapshot = ledger.snapshot_state()
        position = snapshot["positions"][SYMBOL]
        first, second = position.open_lots
        snapshot["positions"][SYMBOL] = position.model_copy(
            update={"open_lots": (first.model_copy(update={"strategy_id": "other"}), second)}
        )
        ledger.restore_state(snapshot)
        assert not mark(fixture, tape(3, 120, 94, 120, volume=200))
        assert book.position_for(SYMBOL) == 15 and sim.reserved_sell_for(SYMBOL) == 15
        assert all(not order.stop_triggered for order in sim.active_orders_snapshot(SYMBOL))
    finally:
        book.close()


def test_accountant_rejects_forged_owner_and_rolls_back_failed_owner_sale(tmp_path):
    fixture = book_fixture(tmp_path / "rollback.sqlite")
    sim, book, _, _, _, _ = fixture
    try:
        open_two(fixture)
        stop = next(row for row in sim.active_orders_snapshot(SYMBOL) if row.strategy_id == "other")
        initial = book.value_portfolio(as_of_utc=instant(2), record=False)
        initial_positions = book.position_ledger.all_positions()
        arguments = dict(
            order_id=stop.order_id,
            fill_id="manual-sell-owner",
            instrument_id=SYMBOL,
            side=OrderSide.SELL,
            quantity=5,
            execution_price=Decimal(115),
            slippage_per_share=Decimal(0),
            order_remaining_after_fill=5,
            at_utc=instant(3),
            reservation_key=stop.order_id,
            remaining_group_sell_qty=5,
        )
        with pytest.raises(PortfolioError, match="ownership"):
            book.apply_fill_atomically(strategy_id="fixture", **arguments)

        def fault(stage):
            if stage == "after_position":
                raise ValueError("rollback fixture")

        with pytest.raises(ValueError, match="rollback fixture"):
            book.apply_fill_atomically(
                strategy_id="other",
                raise_on_failure=False,
                _fault_injection_hook=fault,
                **arguments,
            )
        assert book.value_portfolio(as_of_utc=instant(2), record=False) == initial
        assert book.position_ledger.all_positions() == initial_positions
        assert book.position_ledger.reservation_owner(SYMBOL, stop.order_id) == "other"
    finally:
        book.close()
