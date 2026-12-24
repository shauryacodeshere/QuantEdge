"""Verified checkpoint restoration, fallback, and durable commit boundaries."""

import multiprocessing
import os
import sqlite3
import tempfile
from contextlib import closing
from datetime import timedelta

import pytest

from quantedge.backtesting.broker_reconciliation import ReconciliationStatus
from quantedge.backtesting.execution_journal import ExecutionJournal
from quantedge.backtesting.execution_recovery import (
    ExecutionJournalError,
    HaltExecution,
    ReconcileBrokerSnapshot,
    RecoverBrokerExecution,
)
from quantedge.risk import LossStatus
from tests.unit.test_broker_reconciliation import assess, bound_settings, open_pair, snap
from tests.unit.test_execution_journal import (
    NOW,
    admission,
    observation,
    partial,
    protective_exit,
    settings,
    start,
)


@pytest.mark.parametrize("boundary", ["reserved", "partial", "unsettled", "halt"])
def test_checkpoint_and_full_history_produce_identical_suffix_results(tmp_path, boundary):
    path = tmp_path / "journal.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        if boundary == "reserved":
            checkpoint = journal.checkpoint()
        journal.append(partial())
        if boundary == "partial":
            checkpoint = journal.checkpoint()
        if boundary == "halt":
            at = partial().batch.decision_time_utc
            journal.append(
                HaltExecution(
                    at_utc=at,
                    operator_id=config.risk.loss.operator_ids[0],
                    detail="checkpoint evaluation",
                )
            )
            checkpoint = journal.checkpoint()
        journal.append(protective_exit())
        if boundary == "unsettled":
            checkpoint = journal.checkpoint()
        journal.append(observation(NOW + timedelta(minutes=3)))
        expected = journal.state()
    with (
        closing(ExecutionJournal.recover(path, config)) as restored,
        closing(ExecutionJournal.recover(path, config, use_checkpoint=False)) as full,
    ):
        assert restored.state() == full.state() == expected
        assert expected.equity.unsettled_cash > 0
        assert expected.equity.cumulative_transaction_costs > 0
        assert len(expected.execution.fills) == 2
        if boundary == "halt":
            assert expected.loss.status == LossStatus.EMERGENCY_HALT
        assert checkpoint.size_bytes > 0
        assert restored.append(protective_exit()) == full.append(protective_exit())
        future = observation(NOW + timedelta(minutes=4))
        new_receipt = restored.append(future)
    with (
        closing(ExecutionJournal.recover(path, config)) as restored,
        closing(ExecutionJournal.recover(path, config, use_checkpoint=False)) as full,
    ):
        assert full.append(future) == new_receipt
        assert full.state().equity.total_equity == expected.equity.total_equity
        at = future.batch.decision_time_utc
        assert restored._projection.book.build_report(
            final_as_of_utc=at
        ) == full._projection.book.build_report(final_as_of_utc=at)


@pytest.mark.parametrize("mutation", ["checksum", "schema", "anchor", "prefix_gap"])
def test_invalid_checkpoints_and_missing_original_events_fail_closed(tmp_path, mutation):
    path = tmp_path / "journal.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        journal.append(partial())
        journal.checkpoint()
        journal.append(protective_exit())
        expected = journal.state()
    with closing(sqlite3.connect(path)) as db, db:
        if mutation == "checksum":
            db.execute("UPDATE execution_checkpoints SET payload='modified'")
        elif mutation == "schema":
            db.execute("UPDATE execution_checkpoints SET schema_version=99")
        elif mutation == "anchor":
            from quantedge.backtesting.fingerprints import digest

            seq, schema, _, binding, payload = db.execute(
                "SELECT seq,schema_version,journal_sha,settings_sha,payload "
                "FROM execution_checkpoints"
            ).fetchone()
            bad = "1" * 64
            db.execute(
                "UPDATE execution_checkpoints SET journal_sha=?,sha=?",
                (bad, digest((seq, schema, bad, binding, payload))),
            )
        else:
            db.execute("DELETE FROM execution_events WHERE seq=1")
    with pytest.raises(ExecutionJournalError):
        ExecutionJournal.recover(path, config)
    if mutation != "prefix_gap":
        with closing(ExecutionJournal.recover(path, config, use_checkpoint=False)) as journal:
            assert journal.state() == expected
    else:
        with pytest.raises(ExecutionJournalError):
            ExecutionJournal.recover(path, config, use_checkpoint=False)


def _kill_checkpoint(path, scratch, stage):
    tempfile.tempdir = str(scratch)

    def die(point):
        if point == stage:
            os._exit(77)

    journal = ExecutionJournal.recover(path, settings(), _fault_hook=die)
    journal.checkpoint()


@pytest.mark.parametrize("stage", ["before_checkpoint_commit", "after_checkpoint_commit"])
def test_interrupted_checkpoint_does_not_rewrite_the_journal(tmp_path, stage):
    path = tmp_path / "interrupted.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        first = journal.checkpoint()
        journal.append(partial())
        expected = journal.state()

    worker = multiprocessing.get_context("spawn").Process(
        target=_kill_checkpoint, args=(path, tmp_path, stage)
    )
    worker.start()
    worker.join(20)
    if worker.is_alive():
        worker.kill()
        worker.join()
        pytest.fail("Checkpoint worker did not reach its transactional boundary.")
    assert worker.exitcode == 77
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT COUNT(*) FROM execution_events").fetchone()[0] == 3
        latest = db.execute("SELECT MAX(seq) FROM execution_checkpoints").fetchone()[0]
        assert latest == (first.sequence if stage == "before_checkpoint_commit" else 3)
    with closing(ExecutionJournal.recover(path, config)) as restored:
        assert restored.state() == expected
        assert restored.append(protective_exit()).fills


@pytest.mark.parametrize("use_checkpoint", [True, False])
def test_checkpointed_broker_recovery_requires_a_new_verified_report(tmp_path, use_checkpoint):
    path = tmp_path / "bound.sqlite"
    config = bound_settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        journal.append(observation(NOW))
        first = snap(journal, 1)
        committed = journal.append(ReconcileBrokerSnapshot(checked_at_utc=NOW, snapshot=first))
        checkpoint = journal.checkpoint()
        assert journal.checkpoint() == checkpoint

    with closing(ExecutionJournal.recover(path, config, use_checkpoint=use_checkpoint)) as journal:
        assert not journal.state().exposure_reconciled
        assert (
            journal.append(ReconcileBrokerSnapshot(checked_at_utc=NOW, snapshot=first)) == committed
        )
        assert not journal.state().exposure_reconciled
        with pytest.raises(ExecutionJournalError, match="fresh broker reconciliation"):
            journal.append(admission())

    with closing(ExecutionJournal.recover(path, config, use_checkpoint=use_checkpoint)) as journal:
        assert assess(journal, snap(journal, 2)).status == ReconciliationStatus.VERIFIED
        assert journal.state().exposure_reconciled
        assert journal.append(admission()).order_updates


def test_checkpoint_recovery_can_reconcile_a_partial_fill_received_during_downtime(tmp_path):
    path = tmp_path / "bound.sqlite"
    config = bound_settings()
    with closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote:
        with closing(ExecutionJournal.initialize(path, config)) as local:
            local.append(open_pair(local, remote))
            local.checkpoint()
        remote.append(partial())
        with closing(ExecutionJournal.recover(path, config)) as local:
            snapshot = snap(remote, 2)
            assert assess(local, snapshot).missed_fill_ids
            command = RecoverBrokerExecution(
                checked_at_utc=snapshot.observed_at_utc,
                snapshot=snapshot,
                batches=(partial().batch,),
            )
            receipt = local.append(command)
            assert receipt.reconciliation.status == ReconciliationStatus.VERIFIED
            assert local.state().execution == remote.state().execution
            assert local.state().reservations == remote.state().reservations
            assert local.state().equity == remote.state().equity
        with closing(ExecutionJournal.recover(path, config, use_checkpoint=False)) as full:
            assert full.append(command) == receipt
            assert not full.state().exposure_reconciled
