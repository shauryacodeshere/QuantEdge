"""Regressions for independent durable-recovery audit findings."""

import json
import sqlite3
from contextlib import closing
from datetime import timedelta
from shutil import copyfile

import pytest

from quantedge.backtesting.execution_event_log import ExecutionEvent
from quantedge.backtesting.execution_journal import ExecutionJournal
from quantedge.backtesting.execution_recovery import (
    ExecutionJournalError,
    HaltExecution,
    command_id,
)
from quantedge.backtesting.fingerprints import canonical_bytes, digest
from quantedge.backtesting.orders import LiquidationScope, OrderStatus
from quantedge.portfolio import ProductType
from quantedge.research.warehouse_recovery import durable_strategy_identity
from tests.unit.test_broker_reconciliation import assess, bound_settings, snap
from tests.unit.test_execution_journal import (
    NOW,
    admission,
    observation,
    partial,
    protective_exit,
    settings,
    start,
)
from tests.unit.test_governed_intraday import entry, intraday_fixture
from tests.unit.test_governed_replay import SYMBOL


def test_halt_identity_distinguishes_liquidation_and_canonical_owner_scope():
    halt = HaltExecution(at_utc=NOW, operator_id="operator", detail="synthetic halt")
    a = LiquidationScope(strategy_id="a", instrument_id=SYMBOL, product_type=ProductType.DELIVERY)
    b = a.model_copy(update={"strategy_id": "b"})
    liquidation = halt.model_copy(update={"liquidate": True, "scope": (a, b)})
    assert command_id(halt) != command_id(liquidation)
    assert command_id(liquidation) == command_id(liquidation.model_copy(update={"scope": (b, a)}))
    assert command_id(liquidation) != command_id(liquidation.model_copy(update={"scope": (b,)}))


def test_checkpoint_does_not_forget_observation_clock(tmp_path):
    path = tmp_path / "bound.sqlite"
    config = bound_settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        journal.append(observation(NOW))
        prior = snap(journal, 1, observed_at=NOW + timedelta(seconds=5))
        assert assess(journal, prior)
        regressed = snap(journal, 2, observed_at=NOW + timedelta(seconds=1))
        journal.checkpoint()
    with closing(ExecutionJournal.recover(path, config)) as journal:
        report = assess(journal, regressed, at=prior.observed_at_utc)
        assert "snapshot_clock_or_sequence_conflict" in {row.code for row in report.findings}


def test_open_broker_order_cannot_claim_a_partial_fill(tmp_path):
    with (
        closing(ExecutionJournal.initialize(tmp_path / "broker.sqlite", settings())) as remote,
        closing(ExecutionJournal.initialize(tmp_path / "local.sqlite", bound_settings())) as local,
    ):
        start(remote)
        remote.append(partial())
        local.append(observation(NOW))
        evidence = snap(remote, 1, page_size=10)
        page = evidence.pages[0]
        orders = tuple(
            row.model_copy(update={"status": OrderStatus.OPEN}) if row.filled_quantity else row
            for row in page.orders
        )
        invalid = evidence.model_copy(
            update={"pages": (page.model_copy(update={"orders": orders}),)}
        )
        report = assess(local, invalid)
        assert "inconsistent_order_execution" in {row.code for row in report.findings}


def _second_exit():
    return observation(NOW + timedelta(minutes=5), low=93, close=94, volume=100)


def _rewrite_checkpoint(path, change):
    with closing(sqlite3.connect(path)) as conn, conn:
        seq, schema, anchor, config, payload = conn.execute(
            "SELECT seq, schema_version, journal_sha, settings_sha, payload "
            "FROM execution_checkpoints ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        state = json.loads(payload)
        change(state)
        raw = canonical_bytes(state).decode()
        conn.execute(
            "UPDATE execution_checkpoints SET payload=?, sha=? WHERE seq=?",
            (raw, digest((seq, schema, anchor, config, raw)), seq),
        )


def test_resealed_checkpoint_cannot_charge_dp_twice(tmp_path):
    path = tmp_path / "partial.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        journal.append(partial())
        first = journal.append(protective_exit())
        assert first.charges[0].dp_charges == 15
        at = NOW + timedelta(minutes=3)
        journal.append(observation(at))
        journal.append(admission(at=at, key="second"))
        journal.append(observation(at + timedelta(minutes=1), volume=50))
        journal.checkpoint()
    _rewrite_checkpoint(path, lambda state: state["economy"]["fees"]["_day_accruals"].clear())
    with pytest.raises(ExecutionJournalError, match="fee accruals"):
        ExecutionJournal.recover(path, config)
    with closing(ExecutionJournal.recover(path, config, use_checkpoint=False)) as recovery:
        second = recovery.append(_second_exit())
        assert second.charges[0].dp_charges == 0


@pytest.mark.parametrize("mutation", ["mode", "hardlink"])
def test_journal_recovery_rejects_unsafe_file_layout(tmp_path, mutation):
    path = tmp_path / "journal.sqlite"
    with closing(ExecutionJournal.initialize(path, settings())) as journal:
        start(journal)
    if mutation == "mode":
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute("PRAGMA journal_mode = DELETE").fetchone() == ("delete",)
    else:
        (tmp_path / "alias.sqlite").hardlink_to(path)
    with pytest.raises(ExecutionJournalError):
        ExecutionJournal.recover(path, settings())


def test_unknown_order_fill_is_not_a_recovery_candidate(tmp_path):
    with (
        closing(ExecutionJournal.initialize(tmp_path / "broker.sqlite", settings())) as remote,
        closing(ExecutionJournal.initialize(tmp_path / "local.sqlite", bound_settings())) as local,
    ):
        start(remote)
        remote.append(partial())
        local.append(observation(NOW))
        report = assess(local, snap(remote, 1))
        assert not report.missed_fill_ids
        assert "fill_for_unverified_local_order" in {row.code for row in report.findings}


def test_legacy_halt_retry_reuses_the_original_receipt(tmp_path):
    path = tmp_path / "legacy.sqlite"
    config = settings()
    halt = HaltExecution(
        at_utc=NOW, operator_id=config.risk.loss.operator_ids[0], detail="audit fixture"
    )
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        journal.append(observation(NOW))
        original = journal.append(halt)
    # Reproduce the journal's original sequence identity without changing the command.
    legacy_id = digest([halt.kind, halt.at_utc.isoformat()])
    with closing(sqlite3.connect(path)) as conn, conn:
        _, _, previous, command, receipt, _ = conn.execute(
            "SELECT * FROM execution_events WHERE seq=2"
        ).fetchone()
        evidence = json.loads(receipt)
        evidence["event_id"] = legacy_id
        event = ExecutionEvent.seal(
            2, legacy_id, previous, command, canonical_bytes(evidence).decode()
        )
        conn.execute(
            "UPDATE execution_events SET event_id=?, evidence=?, event_sha=? WHERE seq=2",
            (legacy_id, event.evidence, event.checksum),
        )
        conn.execute("UPDATE journal SET head_sha=?", (event.checksum,))
    with closing(ExecutionJournal.recover(path, config, verify_full_chain=True)) as journal:
        receipt = journal.append(halt)
        assert receipt == original.model_copy(update={"event_id": legacy_id})
        assert journal.append(halt) == receipt


def test_relocked_handle_rejects_replaced_journal_inode(tmp_path):
    path = tmp_path / "journal.sqlite"
    with closing(ExecutionJournal.initialize(path, settings())) as journal:
        start(journal)
        replacement = tmp_path / "replacement.sqlite"
        copyfile(path, replacement)
        replacement.replace(path)
        with pytest.raises(ExecutionJournalError, match="file ownership changed"):
            journal.append(partial())


def test_retimed_and_regressing_snapshots_stay_unresolved_after_checkpoint(tmp_path):
    path = tmp_path / "bound.sqlite"
    config = bound_settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        journal.append(observation(NOW))
        earlier = snap(journal, 3)
        journal.append(observation(NOW + timedelta(minutes=1)))
        current = snap(journal, 2)
        assert assess(journal, current).status.value == "verified"
        journal.checkpoint()
    with closing(ExecutionJournal.recover(path, config)) as journal:
        at = current.as_of_utc
        regressed = earlier.model_copy(update={"observed_at_utc": at})
        assert "snapshot_clock_or_sequence_conflict" in {
            row.code for row in assess(journal, regressed).findings
        }
        recycled = current.model_copy(update={"sequence": 4})
        assert "snapshot_clock_or_sequence_conflict" in {
            row.code for row in assess(journal, recycled, at=at + timedelta(seconds=1)).findings
        }
        late = current.model_copy(update={"snapshot_id": "new-id", "sequence": 5})
        page = late.pages[0].model_copy(update={"snapshot_id": "new-id"})
        late = late.model_copy(
            update={"pages": (page,), "observed_at_utc": at + timedelta(minutes=5)}
        )
        assert "stale_snapshot" in {row.code for row in assess(journal, late).findings}
        assert not journal.state().exposure_reconciled


def _two_sales(journal, *, save=False):
    start(journal)
    journal.append(partial())
    journal.append(protective_exit())
    when = NOW + timedelta(minutes=3)
    journal.append(observation(when))
    journal.append(admission(at=when, key="second"))
    journal.append(observation(when + timedelta(minutes=1), volume=50))
    if save:
        journal.checkpoint()


def test_checkpoint_and_full_chain_match_independent_same_day_sales(tmp_path):
    expected = []
    reports = []
    for mode in ("uninterrupted", "checkpoint", "full-chain"):
        path = tmp_path / f"{mode}.sqlite"
        config = settings()
        with closing(ExecutionJournal.initialize(path, config)) as journal:
            _two_sales(journal, save=mode != "uninterrupted")
            if mode == "uninterrupted":
                journal.append(_second_exit())
        with closing(
            ExecutionJournal.recover(path, config, verify_full_chain=mode == "full-chain")
        ) as journal:
            journal.append(_second_exit())
            state = journal.state()
            expected.append(state)
            reports.append(
                journal._projection.book.build_report(
                    final_as_of_utc=state.equity.snapshot_time_utc
                )
            )
    assert expected[0] == expected[1] == expected[2]
    assert reports[0] == reports[1] == reports[2]
    assert [row.dp_charges for row in expected[0].charges] == [0, 15, 0, 0]


def test_historical_ledger_mutation_is_detected_before_suffix(tmp_path):
    path = tmp_path / "history.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        _two_sales(journal, save=True)

    def change(state):
        entries = state["economy"]["cash"]["_entries"]
        entries[0]["timestamp_utc"] = "2025-03-03T04:14:01Z"

    _rewrite_checkpoint(path, change)
    with pytest.raises(ExecutionJournalError, match="historical accounting evidence"):
        ExecutionJournal.recover(path, config)
    with pytest.raises(ExecutionJournalError, match="Full-chain replay contradicts"):
        ExecutionJournal.recover(path, config, verify_full_chain=True)


def test_full_chain_compares_historical_checkpoints(tmp_path):
    path = tmp_path / "older-checkpoint.sqlite"
    config = settings()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        start(journal)
        journal.checkpoint()
        journal.append(partial())
        # Re-open after committing the newest valid state below.
        journal.checkpoint()
        expected = journal.state()
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE execution_checkpoints SET sha='invalid' WHERE seq=2")
    with closing(ExecutionJournal.recover(path, config)) as journal:
        assert journal.state() == expected
    with pytest.raises(ExecutionJournalError, match="binding or checksum"):
        ExecutionJournal.recover(path, config, verify_full_chain=True)


class _ExternalStrategyFixture:
    config_digest = "fixture"


def test_defining_module_helpers_are_bound_to_durable_strategy_identity(tmp_path, monkeypatch):
    path = tmp_path / "external_fixture.py"
    path.write_text("def helper(): return 1")
    monkeypatch.setattr(
        "quantedge.research.warehouse_recovery.inspect.getsourcefile", lambda _: path
    )
    monkeypatch.setattr(
        "quantedge.research.warehouse_recovery.inspect.getsource",
        lambda _: "class _ExternalStrategyFixture: pass",
    )
    strategy = _ExternalStrategyFixture()
    before = durable_strategy_identity(strategy)
    path.write_text("def helper(): return 2")
    after = durable_strategy_identity(strategy)
    assert before[:2] == after[:2]
    assert before[2] != after[2]


def test_halt_can_be_followed_by_owner_liquidation_at_the_same_cutoff(tmp_path):
    sim, book, *_ = intraday_fixture(tmp_path / "risk.sqlite")
    with closing(book):
        config = settings().model_copy(
            update={"risk": sim.governed_policy, "execution": sim.policy, "accounting": book.policy}
        )
    path = tmp_path / "journal.sqlite"
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        journal.append(observation(NOW))
        proposal = admission().model_copy(update={"proposals": (entry("fixture"),)})
        assert journal.append(proposal).order_updates
        filled = journal.append(partial())
        assert filled.fills
        halt = HaltExecution(
            at_utc=filled.at_utc,
            operator_id=config.risk.loss.operator_ids[0],
            detail="operator requests a halt",
        )
        halted = journal.append(halt)
        scope = LiquidationScope(
            strategy_id="fixture", instrument_id=SYMBOL, product_type=ProductType.INTRADAY
        )
        request = halt.model_copy(update={"liquidate": True, "scope": (scope,)})
        liquidation = journal.append(request)
        assert liquidation.event_id != halted.event_id
        assert any(
            row.trigger == "emergency" and row.status == "exit_pending"
            for row in journal.state().execution.liquidation_events
        )
        assert journal.append(request) == liquidation
    with closing(ExecutionJournal.recover(path, config, verify_full_chain=True)) as journal:
        assert journal.append(halt) == halted
        assert journal.append(request) == liquidation
