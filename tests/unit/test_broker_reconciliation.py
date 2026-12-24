"""Synthetic broker reconciliation and downtime recovery regressions."""

import multiprocessing
import os
import tempfile
from contextlib import closing
from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting.broker_reconciliation import (
    BrokerBinding,
    BrokerSnapshot,
    ReconciliationStatus,
)
from quantedge.backtesting.execution_journal import ExecutionJournal
from quantedge.backtesting.execution_recovery import (
    ExecutionJournalError,
    HaltExecution,
    ReconcileBrokerSnapshot,
    RecordBrokerSubmission,
    RecoverBrokerExecution,
)
from quantedge.backtesting.synthetic_broker import SyntheticBrokerAdapter
from quantedge.risk import LossStatus
from tests.unit.test_execution_journal import (
    admission,
    observation,
    partial,
    protective_exit,
    settings,
)
from tests.unit.test_governed_replay import NOW, OPEN

BINDING = BrokerBinding(
    account_id="broker-synthetic-account",
    stream_id="test-ledger",
    max_age_seconds=90,
    acknowledgment_grace_seconds=5,
)


def bound_settings():
    return settings().model_copy(update={"broker": BINDING})


def snap(journal, sequence, *, page_size=1, observed_at=None):
    state = journal.state()
    return SyntheticBrokerAdapter(BINDING, OPEN).capture(
        state,
        sequence=sequence,
        page_size=page_size,
        observed_at=observed_at or state.equity.snapshot_time_utc,
    )


def assess(journal, snapshot, *, at=None):
    return journal.append(
        ReconcileBrokerSnapshot(
            checked_at_utc=at or snapshot.observed_at_utc,
            snapshot=snapshot,
        )
    ).reconciliation


def open_pair(local, remote):
    local.append(observation(NOW))
    remote.append(observation(NOW))
    assert assess(local, snap(remote, 1)).status == ReconciliationStatus.VERIFIED
    accepted = local.append(admission()).order_updates[0]
    remote.append(admission())
    return RecordBrokerSubmission(at_utc=NOW, client_order_id=accepted.order_id)


def _die_after_dispatch_marker(path, scratch, marker):
    tempfile.tempdir = str(scratch)

    def crash(stage):
        if stage == "after_commit":
            os._exit(77)

    journal = ExecutionJournal.recover(path, bound_settings(), _fault_hook=crash)
    journal.append(marker)


def test_lost_ack_and_partial_fill_reconcile_after_process_exit(tmp_path):
    path = tmp_path / "local.sqlite"
    with closing(ExecutionJournal.initialize(tmp_path / "synthetic.sqlite", settings())) as remote:
        with closing(ExecutionJournal.initialize(path, bound_settings())) as local:
            marker = open_pair(local, remote)
        ctx = multiprocessing.get_context("spawn")
        worker = ctx.Process(target=_die_after_dispatch_marker, args=(path, tmp_path, marker))
        worker.start()
        worker.join(15)
        if worker.is_alive():
            worker.kill()
            worker.join()
            pytest.fail("Synthetic dispatch crash fixture did not finish.")
        assert worker.exitcode == 77
        remote.append(partial())
        with closing(ExecutionJournal.recover(path, bound_settings())) as local:
            pending = local.state()
            assert pending.exposure_reconciled is False
            assert not pending.execution.fills and pending.reservations[0].reserved_cash > 0
            first_receipt = local.append(marker)
            assert local.append(marker) == first_receipt
            evidence = snap(remote, 2)
            report = assess(local, evidence)
            assert report.missed_fill_ids
            assert any(issue.code == "missed_fill" for issue in report.findings)
            assert local.state().exposure_reconciled is False
            command = RecoverBrokerExecution(
                checked_at_utc=evidence.observed_at_utc,
                snapshot=evidence,
                batches=(partial().batch,),
            )
            recovered = local.append(command)
            assert recovered.reconciliation.status == ReconciliationStatus.VERIFIED
            assert recovered.fills[0].quantity == 5 and recovered.fills[0].is_partial
            assert local.state().equity == remote.state().equity
            assert local.state().positions == remote.state().positions
            assert local.state().reservations == remote.state().reservations
            assert local.state().charges == remote.state().charges
            assert local.state().execution == remote.state().execution
        with closing(ExecutionJournal.recover(path, bound_settings())) as local:
            assert local.append(command) == recovered
            assert len(local.state().execution.fills) == 1
            remote.append(protective_exit())
            local.append(protective_exit())
            terminal = assess(local, snap(remote, 3))
            assert terminal.status == ReconciliationStatus.VERIFIED
            assert local.state().equity == remote.state().equity
            assert local.state().equity.total_equity == Decimal("9955.91")


def test_missing_acknowledgment_classifies_recent_and_blocks_admission(tmp_path):
    path = tmp_path / "local.sqlite"
    with (
        closing(ExecutionJournal.initialize(path, bound_settings())) as local,
        closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote,
    ):
        local.append(observation(NOW))
        remote.append(observation(NOW))
        assess(local, snap(remote, 1))
        accepted = local.append(admission()).order_updates[0]
        local.append(RecordBrokerSubmission(at_utc=NOW, client_order_id=accepted.order_id))
        snapshot = snap(remote, 2)
        report = assess(local, snapshot)
        finding = next(row for row in report.findings if row.code == "missing_acknowledgment")
        assert finding.status == ReconciliationStatus.TIMING_DIFFERENCE
        report = assess(local, snapshot, at=NOW + timedelta(seconds=6))
        finding = next(row for row in report.findings if row.code == "missing_acknowledgment")
        assert finding.status == ReconciliationStatus.UNRESOLVED
        with pytest.raises(ExecutionJournalError, match="blocks new exposure"):
            local.append(admission(key="another-entry"))
    with closing(ExecutionJournal.recover(path, bound_settings())) as local:
        assert not local.state().exposure_reconciled
        assert not local.append(partial()).fills


@pytest.mark.parametrize(
    ("mutation", "reason"),
    [
        ("missing_page", "missing_or_duplicate_pages"),
        ("stale", "stale_snapshot"),
        ("unknown_order", "unknown_broker_order"),
        ("balance", "balance_difference"),
        ("available", "inconsistent_available_funds"),
        ("position", "position_disagrees_with_fill_history"),
    ],
)
def test_incomplete_or_inconsistent_snapshots_remain_durably_blocked(tmp_path, mutation, reason):
    path = tmp_path / "local.sqlite"
    with (
        closing(ExecutionJournal.initialize(path, bound_settings())) as local,
        closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote,
    ):
        local.append(observation(NOW))
        remote.append(observation(NOW))
        assert assess(local, snap(remote, 1)).status == ReconciliationStatus.VERIFIED
        if mutation in ("unknown_order", "missing_page", "position"):
            remote.append(admission())
            remote.append(partial())
        at = remote.state().equity.snapshot_time_utc
        sample = snap(remote, 2)
        pages = list(sample.pages)
        if mutation == "missing_page":
            pages.pop()
        elif mutation == "stale":
            at += timedelta(seconds=91)
        elif mutation in ("balance", "available"):
            available = pages[0].funds.available + Decimal(1)
            changes = {"available": available}
            if mutation == "balance":
                changes["cash"] = pages[0].funds.cash + Decimal(1)
            pages[0] = pages[0].model_copy(
                update={
                    "funds": pages[0].funds.model_copy(update=changes),
                }
            )
        elif mutation == "position":
            pages[0] = pages[0].model_copy(
                update={
                    "positions": (pages[0].positions[0].model_copy(update={"quantity": 6}),),
                }
            )
        report = assess(local, sample.model_copy(update={"pages": tuple(pages)}), at=at)
        assert report.status == ReconciliationStatus.UNRESOLVED
        assert reason in {finding.code for finding in report.findings}
        assert not local.state().execution.fills and not local.state().positions
    with closing(ExecutionJournal.recover(path, bound_settings())) as local:
        assert local.state().reconciliation == report
        with pytest.raises(ExecutionJournalError, match="blocks new exposure"):
            local.append(admission())


def test_reordered_pages_and_exact_duplicate_notifications_are_deterministic(tmp_path):
    with (
        closing(ExecutionJournal.initialize(tmp_path / "local.sqlite", bound_settings())) as local,
        closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote,
    ):
        local.append(open_pair(local, remote))
        remote.append(partial())
        sample = snap(remote, 2)
        report = assess(local, sample)
        local.append(
            RecoverBrokerExecution(
                checked_at_utc=sample.observed_at_utc, snapshot=sample, batches=(partial().batch,)
            )
        )
        assert report.missed_fill_ids
        sample = snap(remote, 3)
        first, *rest = sample.pages
        trial = sample.model_copy(
            update={
                "pages": (*rest, first.model_copy(update={"fills": first.fills * 2})),
            }
        )
        # Construction canonicalizes page and notification order.
        normalized = BrokerSnapshot.model_validate_json(trial.model_dump_json())
        expected = assess(local, normalized)
        assert expected.status == ReconciliationStatus.VERIFIED
        assert expected.duplicate_notifications == 1
        reversed_pages = normalized.model_copy(update={"pages": tuple(reversed(normalized.pages))})
        assert assess(local, reversed_pages) == expected
        assert len(local.state().execution.fills) == 1


def test_conflicting_recovery_rolls_back_and_halt_preserves_backed_stop(tmp_path):
    path = tmp_path / "local.sqlite"
    with (
        closing(ExecutionJournal.initialize(path, bound_settings())) as local,
        closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote,
    ):
        local.append(open_pair(local, remote))
        remote.append(partial())
        snapshot = snap(remote, 2)
        report = assess(local, snapshot)
        assert report.missed_fill_ids
        with pytest.raises(ExecutionJournalError, match="Recovered fills disagree"):
            local.append(
                RecoverBrokerExecution(
                    checked_at_utc=snapshot.observed_at_utc,
                    snapshot=snapshot,
                    batches=(observation(partial().batch.decision_time_utc, volume=0).batch,),
                )
            )
    with closing(ExecutionJournal.recover(path, bound_settings())) as local:
        assert not local.state().execution.fills
        assert local.state().reconciliation == report
        accepted = local.append(
            RecoverBrokerExecution(
                checked_at_utc=snapshot.observed_at_utc,
                snapshot=snapshot,
                batches=(partial().batch,),
            )
        )
        assert accepted.reconciliation.status == ReconciliationStatus.VERIFIED
        local.append(
            HaltExecution(
                at_utc=partial().batch.decision_time_utc,
                operator_id="research-owner",
                detail="synthetic emergency",
            )
        )
        assert local.append(protective_exit()).fills
        assert local.state().loss.status == LossStatus.EMERGENCY_HALT


def test_newer_missing_pages_cannot_be_cleared_by_old_snapshot(tmp_path):
    with (
        closing(ExecutionJournal.initialize(tmp_path / "local.sqlite", bound_settings())) as local,
        closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote,
    ):
        local.append(observation(NOW))
        remote.append(observation(NOW))
        valid = snap(remote, 1)
        assert assess(local, valid).status == ReconciliationStatus.VERIFIED
        latest = snap(remote, 2).model_copy(update={"page_count": 2})
        assert assess(local, latest).status == ReconciliationStatus.UNRESOLVED
        # Exact replay of an earlier verified report is historical evidence only.
        assert assess(local, valid).status == ReconciliationStatus.VERIFIED
        assert not local.state().exposure_reconciled
        stale = assess(local, valid, at=NOW + timedelta(seconds=1))
        assert any(row.code == "snapshot_clock_or_sequence_conflict" for row in stale.findings)
        assert not local.state().exposure_reconciled
        newer = snap(remote, 3)
        assess(local, newer, at=NOW + timedelta(seconds=2))
        for sequence in (4, 5):
            backdated = assess(local, snap(remote, sequence))
            assert backdated.status == ReconciliationStatus.UNRESOLVED
        assert not local.state().exposure_reconciled


def test_exact_fills_cannot_commit_against_conflicting_cash(tmp_path):
    path = tmp_path / "local.sqlite"
    with (
        closing(ExecutionJournal.initialize(path, bound_settings())) as local,
        closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote,
    ):
        local.append(open_pair(local, remote))
        before = local.state()
        remote.append(partial())
        snapshot = snap(remote, 2)
        page, *other = snapshot.pages
        assert page.funds is not None
        funds = page.funds.model_copy(
            update={
                "cash": page.funds.cash + Decimal(1),
                "available": page.funds.available + Decimal(1),
            }
        )
        snapshot = snapshot.model_copy(
            update={
                "pages": (page.model_copy(update={"funds": funds}), *other),
            }
        )
        report = assess(local, snapshot)
        assert report.missed_fill_ids
        with pytest.raises(ExecutionJournalError, match="accounting did not reconcile"):
            local.append(
                RecoverBrokerExecution(
                    checked_at_utc=snapshot.observed_at_utc,
                    snapshot=snapshot,
                    batches=(partial().batch,),
                )
            )
    with closing(ExecutionJournal.recover(path, bound_settings())) as local:
        after = local.state()
        assert after.reconciliation == report
        assert not after.execution.fills and not after.positions and not after.charges
        assert after.equity == before.equity
        assert after.reservations == before.reservations


def test_reordering_fill_notifications_does_not_change_closed_trade_evidence(tmp_path):
    with (
        closing(ExecutionJournal.initialize(tmp_path / "local.sqlite", bound_settings())) as local,
        closing(ExecutionJournal.initialize(tmp_path / "remote.sqlite", settings())) as remote,
    ):
        local.append(open_pair(local, remote))
        remote.append(partial())
        remote.append(protective_exit())
        snapshot = snap(remote, 2, page_size=10)
        report = assess(local, snapshot)
        assert len(report.missed_fill_ids) == 2
        result = local.append(
            RecoverBrokerExecution(
                checked_at_utc=snapshot.observed_at_utc,
                snapshot=snapshot,
                batches=(partial().batch, protective_exit().batch),
            )
        )
        assert result.reconciliation.status == ReconciliationStatus.VERIFIED
        assert local.state().equity == remote.state().equity
        (original,) = snapshot.pages
        reordered = snapshot.model_copy(
            update={
                "pages": (original.model_copy(update={"fills": tuple(reversed(original.fills))}),),
            }
        )
        assert assess(local, reordered) == report
        assert len(local.state().execution.fills) == 2
