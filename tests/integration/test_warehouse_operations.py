"""Operational gates exercised through the existing durable warehouse runner."""

import json
import sqlite3
from contextlib import closing

import pytest

from quantedge.backtesting.exceptions import BacktestGovernanceError
from quantedge.backtesting.execution_recovery import ExecutionJournalError
from quantedge.cli import main
from quantedge.monitoring.alerts import AlertAction, AlertStore
from quantedge.monitoring.health import HealthPolicy, ProbeObservation, ProbeStatus
from quantedge.monitoring.operational import WarehouseOperational
from quantedge.portfolio import OrderSide
from quantedge.research.warehouse_recovery import WarehouseDurability
from quantedge.risk import LossStatus
from tests.integration.test_governed_warehouse import MINUTE, OPEN, setup
from tests.integration.test_warehouse_recovery import BROKER, capture_reference, emergency


def operational_options(path, snapshots, *, heartbeat_failure=None, mismatch=None, policy=None):
    pulses = tuple(
        ProbeObservation(
            kind="execution_heartbeat",
            source_id="synthetic-worker",
            sequence=i,
            event_at_utc=at,
            observed_at_utc=at,
            verified=True,
            status=ProbeStatus.FAILED if at == heartbeat_failure else ProbeStatus.READY,
        )
        for i, at in enumerate(sorted(snapshots))
    )
    tape = tuple(
        bad_snapshot(snapshot) if at == mismatch else snapshot
        for at, snapshot in sorted(snapshots.items())
    )
    return WarehouseOperational(
        alert_path=path, heartbeats=pulses, snapshots=tape, policy=policy or HealthPolicy()
    )


def bad_snapshot(snapshot):
    first, *rest = snapshot.pages
    assert first.funds is not None
    funds = first.funds.model_copy(
        update={
            "cash": first.funds.cash + 1,
            "available": first.funds.available + 1,
        }
    )
    return snapshot.model_copy(update={"pages": (first.model_copy(update={"funds": funds}), *rest)})


def decision(path, at):
    with closing(sqlite3.connect(path)) as conn:
        row = conn.execute(
            "SELECT evidence FROM execution_events WHERE json_extract(command, '$.kind')='decision'"
            " AND json_extract(command, '$.at_utc')=?",
            (at.isoformat().replace("+00:00", "Z"),),
        ).fetchone()
    return json.loads(row[0])["operational"]


def test_healthy_warehouse_preserves_financial_fingerprints_and_exposes_status(tmp_path, capsys):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    expected, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    options = operational_options(tmp_path / "alerts.sqlite", snapshots)
    path = tmp_path / "guarded.sqlite"
    guarded = fixture.run(durability=WarehouseDurability(path, BROKER, operational=options))
    assert guarded.result_sha256 == expected.result_sha256
    assert guarded.execution_sha256 == expected.execution_sha256
    assert guarded.accounting_sha256 == expected.accounting_sha256
    assert main(["operational-status", "--store", str(options.alert_path)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["last_projected_journal_sequence"] >= guarded.replay.batches
    assert report["latest_admission"]["scope"] == "synthetic"
    assert report["latest_admission"]["recommend_block_new_exposure"]
    alerts = AlertStore(options.alert_path)
    history = alerts.history()
    assert fixture.run(durability=WarehouseDurability(path, BROKER, operational=options)) == guarded
    assert alerts.history() == history
    options.alert_path.rename(tmp_path / "prior-alerts.sqlite")
    assert fixture.run(durability=WarehouseDurability(path, BROKER, operational=options)) == guarded
    assert alerts.history() == history
    with pytest.raises(ExecutionJournalError, match="bound settings mismatch"):
        fixture.run(durability=WarehouseDurability(path, BROKER))


@pytest.mark.parametrize("failure", ["heartbeat", "broker"])
def test_operational_fault_cancels_working_entry_and_requires_fresh_evidence(tmp_path, failure):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    expected, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    assert expected.replay.execution.fills
    fill_at = expected.replay.execution.fills[0].recognized_at_utc
    if failure == "heartbeat":
        overrides = {"heartbeat_failure": fill_at}
    else:
        prior = max(at for at in snapshots if at < fill_at)
        overrides = {"mismatch": prior}
        # Deliver the independent previous-cutoff snapshot at the next decision.
        snapshots[prior] = snapshots[prior].model_copy(update={"observed_at_utc": fill_at})
    options = operational_options(tmp_path / "alerts.sqlite", snapshots, **overrides)
    path = tmp_path / "guarded.sqlite"
    actual = fixture.run(durability=WarehouseDurability(path, BROKER, operational=options))
    assert not actual.replay.execution.fills
    assert any(
        row.rejection_reason == "OPERATIONAL_READINESS_BLOCKED"
        for row in actual.replay.execution.final_orders
    )
    assert decision(path, fill_at)["matching"]["recommend_block_new_exposure"]
    if failure == "heartbeat":
        after = decision(path, fill_at + MINUTE)["admission"]
        heartbeat = next(row for row in after["checks"] if row["check"] == "execution_heartbeat")
        assert heartbeat["state"] == "healthy"
        # The baseline broker still claims the entry filled, so its recovery evidence disagrees.
        assert after["recommend_block_new_exposure"]
    assert AlertStore(options.alert_path).active()


def test_verified_emergency_exit_survives_heartbeat_failure(tmp_path):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    kwargs = {"emergency_commands": (emergency(),)}
    expected, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite", **kwargs)
    options = operational_options(
        tmp_path / "alerts.sqlite", snapshots, heartbeat_failure=emergency().at_utc
    )
    actual = fixture.run(
        durability=WarehouseDurability(tmp_path / "guarded.sqlite", BROKER, operational=options),
        **kwargs,
    )
    assert actual.replay.final_loss.status == LossStatus.EMERGENCY_HALT
    assert [row.side for row in actual.replay.execution.fills] == [OrderSide.BUY, OrderSide.SELL]
    assert actual.accounting_sha256 == expected.accounting_sha256


class FailedSink:
    def deliver(self, notification):
        raise RuntimeError("synthetic notification failure")


def test_primary_fault_and_failed_notification_survive_resume(tmp_path):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    expected, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    options = operational_options(tmp_path / "alerts.sqlite", snapshots)
    path = tmp_path / "guarded.sqlite"
    cutoff = OPEN + 6 * MINUTE

    def fail(stage, at):
        if stage == "before_commit" and at == cutoff:
            raise sqlite3.OperationalError("synthetic primary journal fault")

    with pytest.raises(BacktestGovernanceError, match="Cannot commit"):
        fixture.run(
            durability=WarehouseDurability(path, BROKER, operational=options),
            _journal_fault_hook=fail,
        )
    alerts = AlertStore(options.alert_path)
    assert alerts.operational_status()["execution_fault_pending"]
    assert alerts.deliver_next(FailedSink(), at=cutoff)
    assert any(row.action == AlertAction.DELIVERY_FAILED for row in alerts.history())
    prior = max(at for at in snapshots if at < cutoff)
    with pytest.raises(BacktestGovernanceError, match="verified broker reconciliation"):
        fixture.run(
            durability=WarehouseDurability(
                path, BROKER, bad_snapshot(snapshots[prior]), operational=options
            )
        )
    assert any(row.check == "reconciliation" for row in alerts.active())
    actual = fixture.run(
        durability=WarehouseDurability(path, BROKER, snapshots[prior], operational=options)
    )
    assert actual.accounting_sha256 == expected.accounting_sha256
    status = alerts.operational_status()
    assert not status["execution_fault_pending"]
    with closing(sqlite3.connect(path)) as conn:
        recorded = conn.execute("SELECT head_seq FROM journal").fetchone()[0]
    assert status["last_projected_journal_sequence"] == recorded
    assert recorded == actual.replay.batches + 2  # One resume and one completion record.
    assert any(row.action == AlertAction.DELIVERY_FAILED for row in alerts.history())


def test_fresh_heartbeat_and_verified_snapshot_reopen_entry_after_warmup_fault(tmp_path):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    expected, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    failure = OPEN + 3 * MINUTE
    options = operational_options(tmp_path / "alerts.sqlite", snapshots, heartbeat_failure=failure)
    path = tmp_path / "governed.sqlite"
    actual = fixture.run(durability=WarehouseDurability(path, BROKER, operational=options))
    assert decision(path, failure)["admission"]["recommend_block_new_exposure"]
    assert not decision(path, failure + MINUTE)["admission"]["recommend_block_new_exposure"]
    assert actual.execution_sha256 == expected.execution_sha256


def test_feed_interruption_invalidates_pre_gap_entry_at_first_available_bar(tmp_path):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1, missing=(5,))
    _, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    policies = HealthPolicy(
        data_freshness=60,
        reconciliation=180,
        broker_connectivity=180,
        risk=180,
    )
    options = operational_options(tmp_path / "alerts.sqlite", snapshots, policy=policies)
    path = tmp_path / "governed.sqlite"
    actual = fixture.run(durability=WarehouseDurability(path, BROKER, operational=options))
    cutoff = OPEN + 7 * MINUTE
    result = decision(path, cutoff)
    checks = {row["check"]: row for row in result["matching"]["checks"]}
    assert checks["data_freshness"]["reason"] == "stale_evidence"
    assert not actual.replay.execution.fills
    assert any(
        row.check == "data_freshness" and row.reason == "stale_evidence"
        for row in AlertStore(options.alert_path).history()
    )
    assert any(
        order.rejection_reason == "OPERATIONAL_READINESS_BLOCKED"
        for order in actual.replay.execution.final_orders
    )


@pytest.mark.parametrize("corrupt_cursor", [False, True])
def test_unavailable_alert_projection_cannot_authorize_buy(tmp_path, corrupt_cursor):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    baseline, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    cutoff = baseline.replay.execution.fills[0].recognized_at_utc
    alerts = tmp_path / "alerts.sqlite"
    if not corrupt_cursor:
        alerts.write_text("Unavailable synthetic secondary database.")
    options = operational_options(alerts, snapshots, heartbeat_failure=cutoff)
    path = tmp_path / "guarded.sqlite"

    def damage_projection(state):
        if corrupt_cursor and state.loss.evaluated_at_utc == OPEN + MINUTE:
            with closing(sqlite3.connect(alerts)) as conn, conn:
                conn.execute("UPDATE settings SET value='invalid' WHERE key='execution_sequence'")

    result = fixture.run(
        durability=WarehouseDurability(
            path, BROKER, on_checkpoint=damage_projection, operational=options
        )
    )
    assert not result.replay.execution.fills
    assert decision(path, cutoff)["matching"]["recommend_block_new_exposure"]
    if corrupt_cursor:
        with closing(sqlite3.connect(alerts)) as conn:
            assert conn.execute(
                "SELECT value FROM settings WHERE key='execution_sequence'"
            ).fetchone() == ("invalid",)
    else:
        assert alerts.read_text() == "Unavailable synthetic secondary database."


def test_temporary_alert_outage_replays_missing_critical_decision_in_order(tmp_path, monkeypatch):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    baseline, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    cutoff = OPEN + 2 * MINUTE
    options = operational_options(tmp_path / "alerts.sqlite", snapshots, heartbeat_failure=cutoff)
    path = tmp_path / "guarded.sqlite"
    durability = WarehouseDurability(path, BROKER, operational=options)
    attempts = []
    original = AlertStore.record_execution

    def unavailable_once(store, *, binding, sequence, matching, admission):
        attempts.append(sequence)
        if sequence == 2 and attempts.count(2) == 1:
            raise sqlite3.OperationalError("temporary secondary store failure")
        return original(
            store, binding=binding, sequence=sequence, matching=matching, admission=admission
        )

    monkeypatch.setattr(AlertStore, "record_execution", unavailable_once)
    uninterrupted = fixture.run(durability=durability)
    assert uninterrupted.execution_sha256 == baseline.execution_sha256
    assert uninterrupted.accounting_sha256 == baseline.accounting_sha256
    assert 3 in attempts
    alerts = AlertStore(options.alert_path)
    assert alerts.operational_status()["last_projected_journal_sequence"] == 1
    assert not any(row.check == "execution_heartbeat" for row in alerts.history())
    assert decision(path, cutoff)["admission"]["recommend_block_new_exposure"]
    assert not decision(path, cutoff + MINUTE)["admission"]["recommend_block_new_exposure"]

    assert fixture.run(durability=durability) == uninterrupted
    history = alerts.history()
    heartbeat = [row for row in history if row.check == "execution_heartbeat"]
    assert [row.action for row in heartbeat] == [AlertAction.OPENED]
    assert heartbeat[0].at_utc == cutoff
    assert heartbeat[0].severity == "critical"
    status = alerts.operational_status()
    assert status["last_projected_journal_sequence"] == uninterrupted.replay.batches + 1
    assert fixture.run(durability=durability) == uninterrupted
    assert alerts.operational_status() == status
    assert alerts.history() == history


def test_interrupt_after_primary_commit_replays_fault_before_resume_marker(tmp_path):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    baseline, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    cutoff = OPEN + 2 * MINUTE
    path = tmp_path / "guarded.sqlite"
    options = operational_options(tmp_path / "alerts.sqlite", snapshots, heartbeat_failure=cutoff)

    def interrupt(stage, at):
        if stage == "after_commit" and at == cutoff:
            raise RuntimeError("interrupted before the secondary projection")

    with pytest.raises(RuntimeError, match="interrupted before the secondary projection"):
        fixture.run(
            durability=WarehouseDurability(path, BROKER, operational=options),
            _journal_fault_hook=interrupt,
        )
    store = AlertStore(options.alert_path)
    assert store.operational_status()["last_projected_journal_sequence"] == 1
    assert decision(path, cutoff)["admission"]["recommend_block_new_exposure"]
    recovered = fixture.run(
        durability=WarehouseDurability(path, BROKER, snapshots[cutoff], operational=options)
    )
    events = [row for row in store.history() if row.check == "execution_heartbeat"]
    assert [row.action for row in events] == [AlertAction.OPENED]
    assert events[0].at_utc == cutoff
    assert (
        store.operational_status()["last_projected_journal_sequence"]
        == recovered.replay.batches + 2
    )
    assert recovered.execution_sha256 == baseline.execution_sha256
    assert recovered.accounting_sha256 == baseline.accounting_sha256


@pytest.mark.parametrize("linked_file", ["alerts.sqlite", "journal.sqlite-wal"])
def test_operational_alert_setup_rejects_hardlink_alias(tmp_path, linked_file):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    _, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    linked = tmp_path / linked_file
    if linked_file == "alerts.sqlite":
        AlertStore.initialize(linked)
    else:
        linked.touch()
    alias = tmp_path / "alias.sqlite"
    alias.hardlink_to(linked)
    before = linked.read_bytes()
    journal = tmp_path / "journal.sqlite"
    options = operational_options(alias, snapshots)
    with pytest.raises(BacktestGovernanceError, match="single-link regular files"):
        fixture.run(durability=WarehouseDurability(journal, BROKER, operational=options))
    assert not journal.exists()
    assert linked.read_bytes() == before


def test_operational_alert_rechecks_links_before_later_writes(tmp_path):
    fixture = setup(tmp_path / "data", owners=("fixture",), sessions=1)
    baseline, snapshots = capture_reference(fixture, tmp_path / "baseline.sqlite")
    alerts = tmp_path / "alerts.sqlite"
    alias = tmp_path / "alias.sqlite"
    options = operational_options(alerts, snapshots)

    def link_after_first_projection(_):
        if not alias.exists():
            alias.hardlink_to(alerts)

    actual = fixture.run(
        durability=WarehouseDurability(
            tmp_path / "guarded.sqlite",
            BROKER,
            on_checkpoint=link_after_first_projection,
            operational=options,
        )
    )
    assert actual.accounting_sha256 == baseline.accounting_sha256
    assert actual.execution_sha256 == baseline.execution_sha256
    assert AlertStore(alias).operational_status()["last_projected_journal_sequence"] == 1
