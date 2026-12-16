"""Synthetic enforcement checks for simulators with an attached loss monitor."""

from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.orders import OrderExecutionError, OrderStatus
from quantedge.market_data import ExchangeCalendar, InstrumentRegistry
from quantedge.risk import LossMonitor
from tests.unit.test_governed_replay import batch
from tests.unit.test_portfolio_loss_controls import OPEN, calendar_entries, loss_policy
from tests.unit.test_pretrade_risk import SYMBOL, allocation_accountant, instrument, proposal


@pytest.fixture
def monitored(tmp_path):
    book = allocation_accountant(opened_at=OPEN)
    try:
        mark = book.value_portfolio(as_of_utc=OPEN, record=False)
        calendar = ExchangeCalendar.from_entries(calendar_entries())
        monitor = LossMonitor.initialize(
            tmp_path / "halt.sqlite",
            loss_policy(),
            mark,
            at=OPEN,
            calendar=calendar,
        )
        sim = OhlcExecutionSimulator(accountant=book, loss_monitor=monitor)
        yield sim, book, monitor, calendar, InstrumentRegistry.from_instruments((instrument(),))
    finally:
        book.close()


def opening_buy():
    return proposal(quantity=5).intent.model_copy(
        update={
            "event_time_utc": OPEN,
            "processing_time_utc": OPEN,
            "earliest_executable_time_utc": OPEN,
        }
    )


def test_attached_emergency_blocks_direct_buy(monitored):
    sim, book, monitor, _, registry = monitored
    monitor.emergency_halt(at=OPEN, detail="synthetic emergency")
    with pytest.raises(OrderExecutionError, match="loss_system_halt"):
        sim.submit_intent(
            opening_buy(),
            registry=registry,
            as_of_utc=OPEN,
            reference_prices={SYMBOL: Decimal(100)},
        )
    assert book.cash_ledger.reserved_cash == 0


def test_pending_day_buy_is_cancelled_before_matching(monitored):
    sim, book, monitor, calendar, registry = monitored
    (order,) = sim.submit_intent(
        opening_buy(), registry=registry, as_of_utc=OPEN, reference_prices={SYMBOL: Decimal(100)}
    )
    assert order.status == OrderStatus.OPEN
    monitor.emergency_halt(at=OPEN, detail="synthetic emergency")
    fills = sim.process_observation_batch(
        batch(OPEN + timedelta(minutes=1), (SYMBOL, 100, 99, 100, 100)),
        calendar=calendar,
        registry=registry,
    )
    assert not fills
    assert sim.build_report().final_orders[0].status == OrderStatus.CANCELLED
    assert book.cash_ledger.reserved_cash == 0
    book.cash_ledger.verify_reconciliation()


@pytest.mark.parametrize("evidence", ["stale", "invalid"])
def test_pending_buy_fails_closed_when_checkpoint_cannot_be_used(monitored, tmp_path, evidence):
    import sqlite3
    from contextlib import closing

    sim, book, _, calendar, registry = monitored
    sim.submit_intent(
        opening_buy(), registry=registry, as_of_utc=OPEN, reference_prices={SYMBOL: Decimal(100)}
    )
    if evidence == "invalid":
        with closing(sqlite3.connect(tmp_path / "halt.sqlite")) as connection, connection:
            connection.execute("UPDATE loss_states SET sha = 'invalid'")
    assert not sim.process_observation_batch(
        batch(OPEN + timedelta(minutes=2), (SYMBOL, 100, 99, 100, 100)),
        calendar=calendar,
        registry=registry,
    )
    assert book.cash_ledger.reserved_cash == 0
    assert sim.build_report().final_orders[0].status == OrderStatus.CANCELLED


def test_cancellation_failure_preserves_reserve_and_allows_protective_sell(tmp_path):
    book = allocation_accountant(opened_at=OPEN)
    try:
        book.seed_position(
            instrument_id=SYMBOL, quantity=5, average_price=Decimal(100), at_utc=OPEN
        )
        calendar = ExchangeCalendar.from_entries(calendar_entries())
        monitor = LossMonitor.initialize(
            tmp_path / "failure.sqlite",
            loss_policy(),
            book.value_portfolio(as_of_utc=OPEN),
            at=OPEN,
            calendar=calendar,
        )

        def fail(stage):
            if stage == "after_governed_cancellation":
                raise RuntimeError("injected cancellation failure")

        sim = OhlcExecutionSimulator(accountant=book, loss_monitor=monitor, _commit_fault_hook=fail)
        registry = InstrumentRegistry.from_instruments((instrument(),))
        (buy,) = sim.submit_intent(
            opening_buy(),
            registry=registry,
            as_of_utc=OPEN,
            reference_prices={SYMBOL: Decimal(100)},
        )
        reserved = book.cash_ledger.reserved_cash
        exit_intent = opening_buy().model_copy(
            update={
                "intent_id": "test_stop_only",
                "idempotency_key": "test_stop_only",
                "legs": proposal(
                    side="SELL", stop=None, quantity=5, order_type="STOP_MARKET", stop_price="95"
                ).intent.legs,
            }
        )
        (stop,) = sim.submit_intent(exit_intent, registry=registry, as_of_utc=OPEN)
        monitor.emergency_halt(at=OPEN, detail="synthetic emergency")
        (exit_fill,) = sim.process_observation_batch(
            batch(OPEN + timedelta(minutes=1), (SYMBOL, 90, 89, 90, 1000)),
            calendar=calendar,
            registry=registry,
        )
        assert exit_fill.order_id == stop.order_id
        assert sim.active_orders_snapshot(SYMBOL) == (buy,)
        assert book.cash_ledger.reserved_cash == reserved
        report = sim.build_report()
        assert report.entry_controls_faulted and report.execution_profile.value == "partial_risk"
        assert book.position_for(SYMBOL) == 0
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


def test_partial_policy_requires_matching_position_stop_and_ledger_reservation():
    from quantedge.risk import DecisionStatus, PositionRiskEvidence, Reason
    from tests.unit.test_governed_replay import PEER, order
    from tests.unit.test_pretrade_risk import NOW, context, sizing_policy

    book = allocation_accountant()
    try:
        book.seed_position(
            instrument_id=SYMBOL, quantity=10, average_price=Decimal(100), at_utc=NOW
        )
        held = instrument()
        peer = held.model_copy(update={"instrument_id": PEER, "symbol": "PEER"})
        registry = InstrumentRegistry.from_instruments((held, peer))
        sim = OhlcExecutionSimulator(accountant=book)
        plan = order(PEER, quantity=5)
        ctx = context(plan)
        claimed = PositionRiskEvidence(
            quantity=10, market=ctx.market, protective_stop="95", stop_available_at_utc=NOW
        )
        opts = dict(
            policy=sizing_policy(),
            registry=registry,
            as_of_utc=NOW,
            instrument_evidence=ctx.instrument.model_copy(update={"instrument": peer}),
            market=ctx.market.model_copy(update={"instrument_id": PEER}),
        )
        missing, orders = sim.submit_pretrade_checked(plan, **opts)
        assert not orders and missing.checks[-1].reason == Reason.MISSING_EXPOSURE
        fabricated, orders = sim.submit_pretrade_checked(plan, position_risk=(claimed,), **opts)
        assert not orders and fabricated.checks[-1].reason == Reason.UNVERIFIED_PROTECTION

        stop = proposal(
            side="SELL", stop=None, quantity=10, order_type="STOP_MARKET", stop_price="95"
        )
        (created,) = sim.submit_intent(stop.intent, registry=registry, as_of_utc=NOW)
        assert created.status == OrderStatus.TRIGGER_PENDING
        wrong = claimed.model_copy(update={"protective_stop": Decimal(96)})
        denied, orders = sim.submit_pretrade_checked(plan, position_risk=(wrong,), **opts)
        assert not orders and denied.checks[-1].reason == Reason.UNVERIFIED_PROTECTION
        broken = book.position_ledger.snapshot_state()
        book.position_ledger.sync_sell_reservation_remaining(
            instrument_id=SYMBOL,
            reservation_key=created.order_id,
            remaining_quantity=5,
            at_utc=NOW,
        )
        denied, orders = sim.submit_pretrade_checked(plan, position_risk=(claimed,), **opts)
        assert not orders and denied.checks[-1].reason == Reason.UNVERIFIED_PROTECTION
        book.position_ledger.restore_state(broken)
        allowed, orders = sim.submit_pretrade_checked(plan, position_risk=(claimed,), **opts)
        assert orders and allowed.status == DecisionStatus.APPROVED
        assert sim.build_report().execution_profile.value == "partial_risk"
    finally:
        book.close()


def test_execution_profile_distinguishes_profiles_and_binds_fingerprints(tmp_path):
    from quantedge.backtesting.fingerprints import execution_digest
    from quantedge.backtesting.orders import ExecutionProfile, ExecutionReport
    from tests.unit.test_governed_replay import governed_fixture

    legacy = OhlcExecutionSimulator().build_report()
    assert legacy.execution_profile == ExecutionProfile.LEGACY_EXPLORATORY
    historical = ExecutionReport.model_validate(legacy.model_dump(exclude={"execution_profile"}))
    assert historical.execution_profile is None
    assert "execution_profile" not in historical.model_dump()

    sim, book, *_ = governed_fixture(tmp_path / "governed.sqlite")
    try:
        full = sim.build_report()
        assert full.execution_profile == ExecutionProfile.FULLY_GOVERNED
        alleged = full.model_copy(update={"execution_profile": ExecutionProfile.PARTIAL_RISK})
        assert execution_digest(full, None) != execution_digest(alleged, None)
    finally:
        book.close()
