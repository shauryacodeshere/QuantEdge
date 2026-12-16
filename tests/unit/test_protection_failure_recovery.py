"""Offline F3 regressions at the governed fill and protection boundary."""

from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting.governed_replay import run_governed_replay
from quantedge.backtesting.orders import ExecutionReport, OrderExecutionError, OrderStatus
from quantedge.market_data import (
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
    InstrumentRegistry,
)
from quantedge.portfolio import OrderSide, OrderType, TimeInForce
from quantedge.risk import DecisionStatus, LossMonitor, LossStatus, Reason, fingerprint
from tests.unit.test_governed_replay import (
    NOW,
    PEER,
    PORTFOLIO,
    SYMBOL,
    _submit_siblings,
    admit,
    batch,
    concentration,
    governed_fixture,
    mark,
    order,
)


def at(minute):
    return NOW + timedelta(minutes=minute)


def candle(name=SYMBOL, minute=1, opening=100, low=91, closing=98, volume=50):
    return batch(at(minute), (name, opening, low, closing, volume))


def lifecycle_registry(registry, kind, when, *, end_date=None):
    instrument = registry.get(SYMBOL)
    event = InstrumentLifecycleEvent(
        event_id=f"SYNTHETIC_{kind.value}",
        instrument_id=SYMBOL,
        event_type=kind,
        effective_date=when.date(),
        availability_time_utc=when,
        ingestion_time_utc=when,
        availability_source="OBSERVED",
        end_date=end_date,
    )
    return InstrumentRegistry.from_instruments(
        (instrument.model_copy(update={"lifecycle_events": (event,)}), registry.get(PEER))
    )


def with_registry(fixture, registry):
    sim, book, monitor, _, references, calendar = fixture
    return (
        sim,
        book,
        monitor,
        registry,
        {
            name: ref.model_copy(update={"instrument": registry.get(name)})
            for name, ref in references.items()
        },
        calendar,
    )


def reconcile(book):
    book.cash_ledger.verify_reconciliation()
    book.position_ledger.verify_reconciliation()


def test_before_commit_failure_rolls_back_every_economic_effect(tmp_path):
    def inject(stage):
        if stage == "after_machine_fill":
            raise RuntimeError("before fill commitment")

    sim, book, monitor, _, _, _ = fixture = governed_fixture(tmp_path / "before.sqlite", inject)
    try:
        mark(fixture, candle(minute=0, closing=100))
        _, (pending,) = admit(fixture, order(quantity=5))
        entries = tuple(book.cash_ledger.entries)
        with pytest.raises(RuntimeError, match="before fill commitment"):
            mark(fixture, candle())
        assert tuple(book.cash_ledger.entries) == entries
        assert not book.position_ledger.entries
        assert book.position_for(SYMBOL) == 0
        assert sim.active_orders_snapshot(SYMBOL) == (pending,)
        assert not sim.build_report().fills
        assert not sim.build_report().protection_failures
        assert monitor.state().status == LossStatus.NORMAL
        reconcile(book)
    finally:
        book.close()


@pytest.mark.parametrize(
    ("lifecycle", "reason"),
    [
        (InstrumentLifecycleEventType.TEMPORARY_SUSPENSION, "TEMPORARILY_SUSPENDED"),
        (InstrumentLifecycleEventType.DELISTING, "DELISTED"),
    ],
)
@pytest.mark.parametrize("known_at_admission", [True, False])
def test_lifecycle_first_known_at_recognition_rejects_stop_not_fill(
    tmp_path, lifecycle, reason, known_at_admission
):
    journal = tmp_path / "lifecycle.sqlite"
    fixture = governed_fixture(journal)
    sim, book, monitor, registry, _, _ = fixture
    updated = lifecycle_registry(registry, lifecycle, at(1))
    try:
        initial = with_registry(fixture, updated) if known_at_admission else fixture
        mark(initial, candle(minute=0, closing=100))
        decision, _ = admit(initial, order(quantity=15))
        assert decision.status != DecisionStatus.REJECTED
        current = with_registry(fixture, updated)
        (fill,) = mark(current, candle())
        (evidence,) = sim.build_report(observed_through_utc=at(1)).protection_failures
        assert fill.is_partial and fill.quantity == 5 and fill.fill_time_utc == NOW
        assert evidence.entry_fill_id == fill.fill_id
        assert evidence.failure_reason == f"INSTRUMENT_NOT_TRADABLE:{reason}"
        assert evidence.failed_at_utc == at(1)
        assert (evidence.initial_protected_quantity, evidence.initial_unprotected_quantity) == (
            0,
            5,
        )
        assert evidence.halt_state_sha256
        assert book.position_for(SYMBOL) == 5 and book.cash_ledger.reserved_cash == 0
        assert monitor.state().reason == Reason.LOSS_SYSTEM_HALT
        assert (
            LossMonitor.restore(journal, sim.governed_policy, PORTFOLIO).state() == monitor.state()
        )
        assert not mark(current, candle(minute=2, volume=1000))
        report = sim.build_report(observed_through_utc=at(2))
        (unresolved,) = report.protection_failures
        assert unresolved.recovery_status == "waiting"
        assert unresolved.recovery_reason == "RECOVERY_INSTRUMENT_NOT_TRADABLE"
        assert unresolved.recovery_attempted_at_utc is None
        assert unresolved.unprotected_quantity == 5
        assert any(
            row.side == OrderSide.SELL and row.status == OrderStatus.REJECTED
            for row in report.final_orders
        )
        reconcile(book)
    finally:
        book.close()


def test_lifecycle_known_at_execution_prevents_buy(tmp_path):
    fixture = governed_fixture(tmp_path / "known.sqlite")
    sim, book, _, registry, _, _ = fixture
    try:
        mark(fixture, candle(minute=0, closing=100))
        admit(fixture, order(quantity=5))
        updated = lifecycle_registry(
            registry, InstrumentLifecycleEventType.TEMPORARY_SUSPENSION, NOW
        )
        assert not mark(with_registry(fixture, updated), candle())
        assert not sim.build_report().protection_failures
        assert book.position_for(SYMBOL) == 0
        assert not book.cash_ledger.reserved_cash
    finally:
        book.close()


@pytest.mark.parametrize("cancel_fails", [False, True])
def test_stop_install_exception_cancels_siblings_and_retains_committed_fees(tmp_path, cancel_fails):
    stages = []

    def inject(stage):
        stages.append(stage)
        if stage == "after_governed_protect_reservation" or (
            cancel_fails and stage == "after_governed_cancellation"
        ):
            raise RuntimeError("injected lifecycle fault")

    fixture = governed_fixture(tmp_path / "siblings.sqlite", inject)
    sim, book, monitor, _, _, _ = fixture
    try:
        outcomes, _, _ = _submit_siblings(
            fixture, (SYMBOL, PEER), strategy_ids=("fixture", "other"), quantities=(15, 10)
        )
        peer = next(row for _, rows in outcomes for row in rows if row.instrument_id == PEER)
        (fill,) = mark(fixture, batch(at(1), (SYMBOL, 100, 91, 98, 50), (PEER, 100, 99, 100, 100)))
        assert fill.instrument_id == SYMBOL and fill.quantity == 5
        report = sim.build_report(observed_through_utc=at(1))
        (failure,) = report.protection_failures
        assert failure.failure_reason == "PROTECTION_INSTALLATION_ERROR"
        assert book.position_for(SYMBOL) == 5 and book.position_for(PEER) == 0
        assert book.position_ledger.reserved_sell_for(SYMBOL) == 0
        assert book.cash_ledger.cumulative_transaction_costs > 0
        assert monitor.state().status == LossStatus.EMERGENCY_HALT
        settled_peer = next(row for row in report.final_orders if row.order_id == peer.order_id)
        if cancel_fails:
            assert settled_peer == peer
            assert peer.order_id in failure.buy_cancellation_failures
            assert book.cash_ledger.reserved_for_order(peer.order_id) > 0
        else:
            assert settled_peer.status == OrderStatus.CANCELLED
            assert book.cash_ledger.reserved_cash == 0
        count = stages.count("after_governed_cancellation")
        assert not mark(fixture, candle(PEER, minute=2, volume=500))
        sim.finish_governed_entries(at=at(2))
        assert stages.count("after_governed_cancellation") == count
        assert admit(fixture, order(PEER, "other", key="blocked", at=at(2)))[0].status == (
            DecisionStatus.REJECTED
        )
        reconcile(book)
    finally:
        book.close()


def test_recovery_leaves_unrelated_stop_and_respects_partial_existing_protection(tmp_path):
    protection_requests = 0

    def inject(stage):
        nonlocal protection_requests
        if stage == "after_governed_protect_reservation":
            protection_requests += 1
            if protection_requests == 2:
                raise RuntimeError("only the second stop fails")

    fixture = governed_fixture(tmp_path / "partial.sqlite", inject)
    sim, book, monitor, registry, _, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 99, 100, 100), (PEER, 100, 99, 100, 100)))
        admit(fixture, order(PEER, "other", quantity=5))
        mark(fixture, batch(at(1), (SYMBOL, 100, 99, 100, 100), (PEER, 100, 99, 100, 100)))
        (peer_stop,) = sim.active_orders_snapshot(PEER)
        # Supply the simulator with the already recognized stop and mark evidence for the peer.
        from quantedge.risk import PositionRiskEvidence

        at_one = at(1)
        _, _, _, _, instruments, _ = fixture
        dec, _ = sim.submit_pretrade_checked(
            order(quantity=10, at=at_one, key="second_instrument"),
            policy=sim.governed_policy,
            registry=registry,
            as_of_utc=at_one,
            instrument_evidence=instruments[SYMBOL],
            market=market_evidence(SYMBOL, at_one),
            position_risk=(
                PositionRiskEvidence(
                    market=market_evidence(PEER, at_one),
                    quantity=5,
                    protective_stop=peer_stop.stop_price,
                    stop_available_at_utc=peer_stop.accepted_at_utc,
                ),
            ),
            concentration=concentration(at_one),
        )
        assert dec.status != DecisionStatus.REJECTED, dec.checks[-1]
        mark(fixture, batch(at(2), (SYMBOL, 100, 96, 100, 100), (PEER, 100, 99, 100, 100)))
        assert book.position_for(SYMBOL) == 10
        # An owner may protect some of the surviving inventory explicitly during the halt.
        exit_proposal = order(
            quantity=5, at=at(2), key="manual_stop", side="SELL", stop=None
        ).intent
        leg = exit_proposal.legs[0].model_copy(
            update={
                "order_type": OrderType.STOP_MARKET,
                "stop_price": Decimal(95),
                "time_in_force": TimeInForce.GTC,
            }
        )
        (stop,) = sim.submit_intent(
            exit_proposal.model_copy(update={"legs": (leg,)}), registry=registry
        )
        assert stop.status == OrderStatus.TRIGGER_PENDING
        (partial,) = sim.build_report().protection_failures
        assert (
            partial.held_quantity,
            partial.protected_quantity,
            partial.unprotected_quantity,
        ) == (10, 5, 5)
        assert not mark(fixture, candle(minute=3, opening=100, low=96, closing=100, volume=50))
        pending = [
            row for row in sim.active_orders_snapshot(SYMBOL) if row.order_type == OrderType.MARKET
        ]
        (recovery,) = pending
        assert recovery.remaining_quantity == 5
        (filled,) = mark(fixture, candle(minute=4, opening=98, low=96, closing=100, volume=50))
        assert filled.order_id == recovery.order_id and filled.quantity == 5
        assert sim.active_orders_snapshot(SYMBOL) == (stop,)
        assert sim.active_orders_snapshot(PEER) == (peer_stop,)
        assert book.position_ledger.reserved_sell_for(SYMBOL) == book.position_for(SYMBOL) == 5
        (protected,) = sim.build_report().protection_failures
        assert protected.exposure_resolution == "protected" and protected.unprotected_quantity == 0
        assert protected.recovery_status == "filled"
        assert monitor.state().status == LossStatus.EMERGENCY_HALT
        reconcile(book)
    finally:
        book.close()


def market_evidence(name, when):
    from tests.unit.test_pretrade_risk import context

    return context(order(name)).market.model_copy(
        update={
            "instrument_id": name,
            "event_at_utc": when,
            "available_at_utc": when,
        }
    )


def test_replacement_rejection_retains_existing_protection(tmp_path):
    fixture = governed_fixture(tmp_path / "replace.sqlite")
    sim, book, _, registry, _, _ = fixture
    try:
        mark(fixture, candle(minute=0, closing=100))
        admit(fixture, order(quantity=5))
        mark(fixture, candle())
        (old,) = sim.active_orders_snapshot(SYMBOL)
        exit_intent = order(quantity=5, at=at(1), key="bad_tick", side="SELL", stop=None).intent
        leg = exit_intent.legs[0].model_copy(
            update={
                "order_type": OrderType.STOP_MARKET,
                "stop_price": Decimal("95.01"),
                "time_in_force": TimeInForce.GTC,
            }
        )
        with pytest.raises(OrderExecutionError, match="Existing stop retained"):
            sim.replace_governed_stop(
                exit_intent.model_copy(update={"legs": (leg,)}), registry=registry, at=at(1)
            )
        assert sim.active_orders_snapshot(SYMBOL) == (old,)
        assert book.position_ledger.reserved_sell_for(SYMBOL) == 5
        assert not sim.build_report().protection_failures
        reconcile(book)
    finally:
        book.close()


@pytest.mark.parametrize(
    "fault_stage", ["after_governed_recover_reservation", "after_machine_fill"]
)
def test_recovery_transaction_failure_is_bounded_and_conserves_inventory(tmp_path, fault_stage):
    stages = {"after_governed_protect_reservation"}

    def inject(stage):
        if stage in stages:
            raise RuntimeError("recovery fault")

    fixture = governed_fixture(tmp_path / "recovery-fail.sqlite", inject)
    sim, book, _, _, _, _ = fixture
    try:
        mark(fixture, candle(minute=0, closing=100))
        admit(fixture, order(quantity=5))
        mark(fixture, candle())
        assert not mark(fixture, candle(minute=2, volume=0))
        (waiting,) = sim.build_report().protection_failures
        assert waiting.recovery_reason == "RECOVERY_NO_OBSERVED_LIQUIDITY"
        assert waiting.recovery_attempted_at_utc is None
        stages.add(fault_stage)
        for minute in (3, 4, 5):
            assert not mark(fixture, candle(minute=minute, volume=100))
        report = sim.build_report()
        (failure,) = report.protection_failures
        assert failure.recovery_attempted_at_utc == at(3)
        assert failure.recovery_status == "failed"
        assert failure.unprotected_quantity == 5
        assert len(report.fills) == 1 and book.position_for(SYMBOL) == 5
        assert not sim.active_orders_snapshot(SYMBOL)
        assert book.position_ledger.reserved_sell_for(SYMBOL) == 0
        reconcile(book)
    finally:
        book.close()


def protection_failure_observations():
    return (
        candle(minute=0, low=99, closing=100, volume=100),
        candle(),
        candle(minute=2, opening=98, low=94, closing=96, volume=50),
        candle(minute=3, opening=96, low=95, closing=96, volume=0),
        candle(minute=4, opening=93, low=92, closing=95, volume=50),
        candle(minute=5, opening=94, low=92, closing=95, volume=100),
    )


def simulate_protection_failure(path):
    def inject(stage):
        if stage == "after_governed_protect_reservation":
            raise RuntimeError("injected stop installation error")

    fixture = governed_fixture(path, inject)
    sim, book, monitor, registry, instruments, calendar = fixture
    try:
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=instruments,
            loss_monitor=monitor,
            batches=protection_failure_observations(),
            propose=lambda observed: (order(),) if observed.decision_time_utc == NOW else (),
            concentration=concentration,
        )
        reconcile(book)
        return result, book.build_report(final_as_of_utc=at(5))
    finally:
        book.close()


def test_bounded_recovery_is_causal_reconciled_and_fingerprinted(tmp_path):
    result, accounting = simulate_protection_failure(tmp_path / "first.sqlite")
    repeat, _ = simulate_protection_failure(tmp_path / "repeat.sqlite")
    report = result.execution
    (failure,) = report.protection_failures
    buy, sell = report.fills
    assert failure.entry_fill_id == buy.fill_id
    assert failure.initial_unprotected_quantity == 5 and failure.held_quantity == 0
    assert failure.recovery_status == "filled" and failure.exposure_resolution == "closed"
    assert failure.recovery_attempted_at_utc == at(2) and failure.recovery_order_id == sell.order_id
    assert buy.quantity == sell.quantity == failure.recovery_filled_quantity == 5
    assert sell.fill_time_utc == at(3) and sell.recognized_at_utc == at(4)
    assert failure.uncovered_duration_microseconds == 180_000_000
    assert tuple(row.status for row in result.loss_transitions) == (
        LossStatus.NORMAL,
        LossStatus.EMERGENCY_HALT,
    )
    assert result.final_loss.status == LossStatus.EMERGENCY_HALT
    assert result.final_equity.total_equity == accounting.final_equity_snapshot.total_equity
    assert ExecutionReport.model_validate_json(report.model_dump_json()) == report
    assert result.replay_sha256 == repeat.replay_sha256
    assert fingerprint(report) != fingerprint(report.model_copy(update={"protection_failures": ()}))
    protection = report.protection
    assert protection is not None
    assert protection.max_confirmed_adverse_excursion_inr_per_share == Decimal(7)
    assert protection.max_possible_adverse_excursion_inr_per_share == Decimal(9)
    assert protection.ambiguous_breach_candles >= 1


def test_partial_recovery_fills_use_one_reserved_order(tmp_path):
    def inject(stage):
        if stage == "after_governed_protect_reservation":
            raise RuntimeError("stop installation failure")

    fixture = governed_fixture(tmp_path / "partial-exit.sqlite", inject)
    sim, book, _, _, _, _ = fixture
    try:
        mark(fixture, candle(minute=0, closing=100))
        admit(fixture, order(quantity=10))
        mark(fixture, candle(volume=100))
        assert not mark(fixture, candle(minute=2))
        (working,) = sim.active_orders_snapshot(SYMBOL)
        interim = sim.build_report(observed_through_utc=at(2))
        assert interim.protection.recent_initial_intervals[-1].end_reason == "observation_ended"
        assert book.position_ledger.reserved_sell_for(SYMBOL) == 10
        (first,) = mark(fixture, candle(minute=3, volume=50))
        (pending,) = sim.active_orders_snapshot(SYMBOL)
        assert first.order_id == pending.order_id == working.order_id
        assert first.quantity == 5
        assert pending.remaining_quantity == book.position_for(SYMBOL) == 5
        assert book.position_ledger.reserved_sell_for(SYMBOL) == 5
        (second,) = mark(fixture, candle(minute=4, volume=1000))
        assert second.order_id == first.order_id and second.quantity == 5
        assert not mark(fixture, candle(minute=5, volume=1000))
        assert not sim.active_orders_snapshot(SYMBOL)
        assert book.position_for(SYMBOL) == book.position_ledger.reserved_sell_for(SYMBOL) == 0
        terminal = sim.build_report(observed_through_utc=at(5))
        (failure,) = terminal.protection_failures
        assert failure.recovery_filled_quantity == 10
        assert terminal.protection.recent_initial_intervals[-1].end_reason == "position_closed"
        reconcile(book)
    finally:
        book.close()


def test_transient_halt_journal_failure_retries_once_before_valuation(tmp_path, monkeypatch):
    from quantedge.risk import LossControlError

    def inject(stage):
        if stage == "after_governed_protect_reservation":
            raise RuntimeError("stop installation failure")

    path = tmp_path / "halt-retry.sqlite"
    fixture = governed_fixture(path, inject)
    sim, book, monitor, _, _, _ = fixture
    halt = monitor.emergency_halt
    calls = []

    def fail_once(**kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            raise LossControlError("transient journal failure")
        return halt(**kwargs)

    monkeypatch.setattr(monitor, "emergency_halt", fail_once)
    try:
        mark(fixture, candle(minute=0, closing=100))
        admit(fixture, order(quantity=5))
        (fill,) = mark(fixture, candle())
        assert fill.quantity == 5
        (failure,) = sim.build_report().protection_failures
        assert len(calls) == 2 and failure.halt_state_sha256
        assert LossMonitor.restore(path, sim.governed_policy, PORTFOLIO).state().emergency == (
            Reason.LOSS_SYSTEM_HALT
        )
    finally:
        book.close()
