"""Crash and evidence regressions for the synthetic execution journal."""

import json
import multiprocessing
import os
import sqlite3
import tempfile
from contextlib import closing
from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting.execution_journal import ExecutionJournal
from quantedge.backtesting.execution_recovery import (
    AdmitExecution,
    ConfirmSyntheticFill,
    ExecutionJournalError,
    ExecutionJournalSettings,
    HaltExecution,
    ObserveExecution,
    UncertainSubmission,
)
from quantedge.backtesting.fingerprints import canonical_bytes, digest
from quantedge.backtesting.orders import OrderStatus
from quantedge.portfolio import AccountingPolicy, build_synthetic_nse_equity_fee_schedule
from quantedge.risk import LossStatus
from tests.unit.test_governed_replay import NOW, OPEN, PEER, SYMBOL, concentration, order
from tests.unit.test_portfolio_loss_controls import PORTFOLIO, calendar_entries
from tests.unit.test_pretrade_risk import allocated_proposal, context, instrument


def settings():
    from tests.unit.test_governed_replay import complete_policy

    policy = complete_policy()
    policy = policy.model_copy(
        update={"loss": policy.loss.model_copy(update={"closing_grace_seconds": 5})}
    )
    reference = context(allocated_proposal()).instrument
    return ExecutionJournalSettings(
        opened_at_utc=OPEN,
        accounting=AccountingPolicy(
            initial_capital=10000,
            portfolio_id=PORTFOLIO,
            owner_selective_lots=True,
        ),
        risk=policy,
        fees=(build_synthetic_nse_equity_fee_schedule(),),
        calendar=tuple(calendar_entries()),
        instruments=tuple(
            reference.model_copy(
                update={
                    "instrument": instrument().model_copy(
                        update={"instrument_id": name, "symbol": name}
                    )
                }
            )
            for name in (SYMBOL, PEER)
        ),
    )


def observation(at, *, low=99, close=100, volume=100):
    from tests.unit.test_governed_replay import batch

    return ObserveExecution(batch=batch(at, (SYMBOL, 100, low, close, volume)))


def admission(*, at=NOW, key="entry"):
    return AdmitExecution(
        at_utc=at, proposals=(order(key=key, at=at),), concentration=concentration(at)
    )


def start(journal):
    journal.append(observation(NOW))
    accepted = journal.append(admission())
    assert accepted.reservations[0].reserved_cash > 0
    return accepted


def partial():
    return observation(NOW + timedelta(minutes=1), volume=50)


def protective_exit():
    return observation(NOW + timedelta(minutes=2), low=93, close=94)


def _crash_at(path, scratch, stage):
    tempfile.tempdir = str(scratch)

    def crash(moment):
        if moment == stage:
            os._exit(77)

    journal = ExecutionJournal.recover(path, settings(), _fault_hook=crash)
    journal.append(partial())


@pytest.mark.parametrize("stage", ["before_commit", "after_commit"])
def test_recovery_from_process_exit_on_either_side_of_commit(tmp_path, stage):
    config = settings()
    path = tmp_path / "crashed.sqlite"
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)

    ctx = multiprocessing.get_context("spawn")
    process = ctx.Process(target=_crash_at, args=(path, tmp_path, stage))
    process.start()
    process.join(15)
    if process.is_alive():
        process.kill()
        process.join()
        pytest.fail("Crash fixture did not reach the transaction boundary.")
    assert process.exitcode == 77

    with (
        closing(ExecutionJournal.recover(path, config)) as recovered,
        closing(ExecutionJournal.initialize(tmp_path / "reference.sqlite", config)) as reference,
    ):
        start(reference)
        expected = reference.append(partial())
        before_retry = recovered.state()
        assert len(before_retry.execution.fills) == (1 if stage == "after_commit" else 0)
        assert recovered.append(partial()) == expected
        assert len(expected.fills) == 1 and expected.fills[0].is_partial
        assert expected.fills[0].quantity == 5
        assert expected.position_entries and expected.cash_entries and expected.charges
        assert sum(item.reserved_shares for item in expected.reservations) == 5
        assert recovered.state() == reference.state()
        # Continue past recovery through the original protective route.
        assert recovered.append(protective_exit()) == reference.append(protective_exit())
        end = recovered.state()
        assert end == reference.state()
        assert end.positions[0].quantity == 0
        assert end.equity.total_equity == end.equity.cash_balance
        assert end.equity.reserved_cash == 0
        assert len(end.charges) == 2 and sum(x.total_cost for x in end.charges) == (
            end.equity.cumulative_transaction_costs
        )


def test_repeated_fill_and_command_identities_do_not_change_financial_state(tmp_path):
    path = tmp_path / "events.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        first = start(journal)
        assert journal.append(admission()) == first
        trade = journal.append(partial())
        state = journal.state()
        notice = ConfirmSyntheticFill(fill=trade.fills[0])
        attestation = journal.append(notice)
        assert not (attestation.fills or attestation.cash_entries or attestation.charges)
        assert journal.append(notice) == attestation
        assert journal.state() == state
    with closing(ExecutionJournal.recover(path, config)) as recovered:
        assert recovered.append(notice) == attestation
        assert recovered.state() == state
        inconsistent = notice.fill.model_copy(update={"quantity": 6})
        with pytest.raises(ExecutionJournalError, match="Conflicting execution event"):
            recovered.append(ConfirmSyntheticFill(fill=inconsistent))
        with pytest.raises(ExecutionJournalError, match="closed"):
            recovered.state()


def test_halt_recovery_preserves_stop_and_rejects_new_exposure(tmp_path):
    path = tmp_path / "halt.sqlite"
    config = settings()
    at = partial().batch.decision_time_utc
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        journal.append(partial())
        halt = journal.append(
            HaltExecution(
                at_utc=at,
                operator_id=config.risk.loss.operator_ids[0],
                detail="synthetic review",
            )
        )
        state = journal.state()
    with closing(ExecutionJournal.recover(path, config)) as recovered:
        assert state == recovered.state()
        assert halt.loss.status == LossStatus.EMERGENCY_HALT
        assert any(x.status == OrderStatus.TRIGGER_PENDING for x in state.execution.final_orders)
        assert sum(x.reserved_shares for x in state.reservations) == 5
        rejected = recovered.append(admission(at=at, key="after-halt"))
        assert not rejected.order_updates
        assert recovered.append(protective_exit()).fills
        assert recovered.state().loss.status == LossStatus.EMERGENCY_HALT


def test_uncertain_submission_stays_unresolved_without_resend(tmp_path):
    path = tmp_path / "uncertain.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        event = UncertainSubmission(
            at_utc=NOW, submission_id="unknown-ref", intent_id="external-id"
        )
        hold = journal.append(event)
        assert hold.loss.status == LossStatus.EMERGENCY_HALT
        assert all(row.status == OrderStatus.CANCELLED for row in hold.order_updates)
        assert hold.equity.reserved_cash == 0
    with closing(ExecutionJournal.recover(path, config)) as recovered:
        assert recovered.append(event) == hold
        assert recovered.state().unresolved_submissions == ("unknown-ref",)
        assert not recovered.append(partial()).fills
        with pytest.raises(ExecutionJournalError, match="unresolved"):
            recovered.append(admission(at=partial().batch.decision_time_utc, key="new-entry"))


@pytest.mark.parametrize("damage", ["truncate", "corrupt", "contradict", "schema"])
def test_journal_rejects_invalid_evidence(tmp_path, damage):
    path = tmp_path / "damaged.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        journal.append(partial())
    with closing(sqlite3.connect(path)) as db, db:
        if damage == "truncate":
            db.execute("DELETE FROM execution_events WHERE seq = 3")
        elif damage == "corrupt":
            db.execute("UPDATE execution_events SET evidence = 'invalid' WHERE seq = 3")
        elif damage == "schema":
            db.execute("UPDATE journal SET schema_version = 2")
        else:
            event_id, previous, command, evidence = db.execute(
                "SELECT event_id, previous_sha, command, evidence FROM execution_events WHERE seq=3"
            ).fetchone()
            payload = json.loads(evidence)
            payload["equity"]["total_equity"] = str(Decimal("999.00"))
            forged = canonical_bytes(payload).decode()
            checksum = digest([3, event_id, previous, command, forged])
            db.execute(
                "UPDATE execution_events SET evidence=?, event_sha=? WHERE seq=3",
                (forged, checksum),
            )
            db.execute("UPDATE journal SET head_sha=?", (checksum,))
    with pytest.raises(ExecutionJournalError):
        ExecutionJournal.recover(path, config)


def test_bound_settings_and_stale_writer_fail_closed(tmp_path):
    path = tmp_path / "fence.sqlite"
    config = settings()
    with (
        closing(ExecutionJournal.initialize(path, config)) as first,
        closing(ExecutionJournal.recover(path, config)) as stale,
    ):
        first.append(observation(NOW))
        with pytest.raises(ExecutionJournalError, match="changed"):
            stale.append(observation(NOW))
        with pytest.raises(ExecutionJournalError, match="settings mismatch"):
            ExecutionJournal.recover(
                path,
                config.model_copy(
                    update={
                        "accounting": config.accounting.model_copy(
                            update={"initial_capital": Decimal(9000)}
                        )
                    }
                ),
            )
        assert not first.state().execution.fills


def test_partial_protective_exit_matches_direct_simulator_after_recovery(tmp_path):
    from tests.unit.test_governed_replay import admit, governed_fixture, mark

    config = settings()
    path = tmp_path / "partial-stop.sqlite"
    fixture = governed_fixture(
        tmp_path / "direct.sqlite",
        policy=config.risk,
        slippage_reserve=config.accounting.slippage_reserve_bps,
        owner_selective_lots=True,
    )
    simulator, book, monitor, *_ = fixture
    observations = (
        observation(NOW + timedelta(minutes=1), volume=100),
        observation(NOW + timedelta(minutes=2), low=93, close=94, volume=50),
        observation(NOW + timedelta(minutes=3), low=93, close=94, volume=50),
    )
    with closing(book), closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        mark(fixture, observation(NOW).batch)
        admit(fixture, order())
        for command in observations[:2]:
            journal.append(command)
            mark(fixture, command.batch)
        partial_state = journal.state()
        assert partial_state.positions[0].quantity == 5
        assert sum(row.reserved_shares for row in partial_state.reservations) == 5
        assert partial_state.execution.fills[-1].is_partial

        with closing(ExecutionJournal.recover(path, config)) as recovered:
            assert recovered.state() == partial_state
            direct_exit = mark(fixture, observations[-1].batch)
            assert recovered.append(observations[-1]).fills == direct_exit
            result = recovered.state()

        assert result.execution.fills == simulator.build_report().fills
        assert result.execution.final_orders == simulator.build_report().final_orders
        assert result.positions == book.position_ledger.all_positions()
        assert result.charges == book.cost_breakdowns
        assert result.loss == monitor.state()
        assert result.equity == book.value_portfolio(
            as_of_utc=observations[-1].batch.decision_time_utc, record=False
        )
        assert not result.reservations


def test_new_intent_cannot_reuse_existing_account_idempotency_key(tmp_path):
    config = settings()
    path = tmp_path / "key.sqlite"
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        cmd = admission()
        proposed = cmd.proposals[0]
        other = proposed.model_copy(
            update={"intent": proposed.intent.model_copy(update={"intent_id": "different-intent"})}
        )
        with pytest.raises(ExecutionJournalError, match="Duplicate or incompatible intent"):
            journal.append(cmd.model_copy(update={"proposals": (other,)}))
    with closing(ExecutionJournal.recover(path, config)) as recovered:
        assert len(recovered.state().execution.final_orders) == 1


def test_committed_halt_survives_lost_acknowledgment(tmp_path):
    path = tmp_path / "lost-halt-ack.sqlite"
    config = settings()
    at = partial().batch.decision_time_utc
    halt = HaltExecution(
        at_utc=at, operator_id=config.risk.loss.operator_ids[0], detail="lost synthetic ACK"
    )
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        journal.append(partial())

    def fail(stage):
        if stage == "after_commit":
            raise RuntimeError("lost acknowledgment")

    with (
        closing(ExecutionJournal.recover(path, config, _fault_hook=fail)) as journal,
        pytest.raises(RuntimeError, match="lost acknowledgment"),
    ):
        journal.append(halt)
    with closing(ExecutionJournal.recover(path, config)) as recovered:
        before = recovered.state()
        assert before.loss.status == LossStatus.EMERGENCY_HALT
        assert recovered.append(halt).loss == before.loss
        assert recovered.state() == before
        assert recovered.append(protective_exit()).fills


def test_non_synthetic_bar_and_paper_intent_fail_closed(tmp_path):
    from dataclasses import replace

    from quantedge.core import ExecutionMode

    path = tmp_path / "operational-gates.sqlite"
    config = settings()
    bar = observation(NOW).batch
    wrong = ObserveExecution(
        batch=replace(bar, observations=(replace(bar.observations[0], source="external"),))
    )
    with (
        closing(ExecutionJournal.initialize(path, config)) as journal,
        pytest.raises(ExecutionJournalError, match="observed synthetic RAW"),
    ):
        journal.append(wrong)
    with closing(ExecutionJournal.recover(path, config)) as recovered:
        recovered.append(observation(NOW))
        candidate = admission()
        proposed = candidate.proposals[0]
        paper = proposed.model_copy(
            update={
                "intent": proposed.intent.model_copy(update={"execution_mode": ExecutionMode.PAPER})
            }
        )
        with pytest.raises(ExecutionJournalError, match="incompatible intent"):
            recovered.append(candidate.model_copy(update={"proposals": (paper,)}))
    with closing(ExecutionJournal.recover(path, config)) as recovered:
        assert not recovered.state().execution.final_orders
