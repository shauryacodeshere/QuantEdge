"""Synthetic persistent alerts, lifecycle, and notification boundary tests."""

import json
from datetime import timedelta

import pytest

from quantedge.backtesting.broker_reconciliation import ReconciliationStatus
from quantedge.cli import main
from quantedge.monitoring.alerts import (
    AlertAction,
    AlertPolicy,
    AlertStore,
    AlertStoreError,
    Severity,
    SyntheticNotificationSink,
)
from quantedge.monitoring.health import (
    HealthCheck,
    ProbeObservation,
    ProbeStatus,
    ReconciliationObservation,
    RiskObservation,
)
from quantedge.risk.contracts import LossStatus, Reason
from tests.unit.test_operational_health import AT, fixture


def moment(seconds):
    return AT + timedelta(seconds=seconds)


def inspection(base, seconds, *, data=ProbeStatus.READY, risk=False, mismatch=False):
    at = moment(seconds)
    rows = []
    for row in base.observations:
        changes = {"observed_at_utc": at}
        if isinstance(row, ProbeObservation):
            changes["event_at_utc"] = at
            if row.kind == HealthCheck.DATA:
                changes["status"] = data
        elif isinstance(row, RiskObservation):
            changes["state"] = row.state.model_copy(
                update={
                    "evaluated_at_utc": at,
                    "status": LossStatus.EMERGENCY_HALT if risk else LossStatus.NORMAL,
                    "reason": Reason.LOSS_MANUAL_HALT if risk else Reason.OK,
                    "emergency": Reason.LOSS_MANUAL_HALT if risk else None,
                }
            )
        elif isinstance(row, ReconciliationObservation):
            changes["report"] = row.report.model_copy(
                update={
                    "local_at_utc": at,
                    "snapshot_at_utc": at,
                    "checked_at_utc": at,
                    "status": ReconciliationStatus.UNRESOLVED
                    if mismatch
                    else (ReconciliationStatus.VERIFIED),
                }
            )
        rows.append(row.model_copy(update=changes))
    return base.model_copy(update={"as_of_utc": at, "observations": tuple(rows)})


def test_duplicate_escalation_acknowledgment_and_cooldown_across_restart(tmp_path):
    base = fixture(tmp_path)
    path = tmp_path / "alerts.sqlite"
    store = AlertStore.initialize(path, AlertPolicy(critical_cooldown_seconds=10))
    warn = inspection(base, 0, data=ProbeStatus.IMPAIRED)
    store.record(warn)
    (incident,) = store.active()
    assert incident.severity == Severity.WARNING
    store = AlertStore(path)
    store.record(warn)
    assert len(store.history()) == 1
    store.acknowledge(incident.incident_id, at=moment(1))
    sink = SyntheticNotificationSink()
    store.record(inspection(base, 2, data=ProbeStatus.FAILED))
    (important,) = store.active()
    assert important.incident_id == incident.incident_id
    assert important.severity == Severity.CRITICAL
    assert important.acknowledged_at_utc is None
    assert store.deliver_next(sink, at=moment(3))
    (only,) = sink.delivered.values()
    assert only.event.action == AlertAction.ESCALATED
    store.record(inspection(base, 12, data=ProbeStatus.FAILED))
    assert not store.deliver_next(sink, at=moment(12))
    store.record(inspection(base, 13, data=ProbeStatus.FAILED))
    assert store.deliver_next(sink, at=moment(13))
    assert len(sink.delivered) == 2


def test_acknowledgment_is_separate_from_verified_risk_and_reconciliation_resolution(tmp_path):
    base = fixture(tmp_path)
    path = tmp_path / "alerts.sqlite"
    store = AlertStore.initialize(path)
    fault = inspection(base, 0, risk=True, mismatch=True)
    store.record(fault)
    ids = {row.check: row.incident_id for row in store.active()}
    assert set(ids) == {HealthCheck.RISK, HealthCheck.RECONCILIATION}
    for identity in ids.values():
        ack = store.acknowledge(identity, at=moment(1))
        assert store.acknowledge(identity, at=moment(1)) == ack
        assert ack.resolved_at_utc is None
        with pytest.raises(AlertStoreError):
            store.resolve(identity, inspection(base, 2, risk=True, mismatch=True))
    reopened = AlertStore(path)
    assert all(incident.severity == Severity.CRITICAL for incident in reopened.active())
    healthy = inspection(base, 3)
    reopened.record(healthy)
    assert len(reopened.active()) == 2
    for identity in ids.values():
        assert reopened.resolve(identity, healthy).resolved_at_utc == moment(3)
    assert not reopened.active()
    assert not reopened.deliver_next(SyntheticNotificationSink(), at=moment(3))
    reopened.record(inspection(base, 4, risk=True))
    assert reopened.active()[0].incident_id != ids[HealthCheck.RISK]


class _FailingSink:
    def deliver(self, notification):
        raise RuntimeError("account ACTUAL-ID and credential secret_bearer_fixture")


class _InterruptedSink:
    def __init__(self):
        self.notification = None

    def deliver(self, notification):
        self.notification = notification
        raise KeyboardInterrupt


@pytest.mark.parametrize("interrupted", [False, True])
def test_critical_and_delivery_attempts_survive_failure_or_interruption(tmp_path, interrupted):
    base = fixture(tmp_path)
    path = tmp_path / "alerts.sqlite"
    store = AlertStore.initialize(path, AlertPolicy(delivery_retry_seconds=5))
    store.record(inspection(base, 0, risk=True))
    if interrupted:
        broken = _InterruptedSink()
        with pytest.raises(KeyboardInterrupt):
            store.deliver_next(broken, at=AT)
    else:
        assert store.deliver_next(_FailingSink(), at=AT)
    store = AlertStore(path)
    assert store.active()[0].severity == Severity.CRITICAL
    before = store.history()
    attempted = next(
        event.notification_id for event in before if event.action == AlertAction.DELIVERY_STARTED
    )
    if not interrupted:
        assert before[0].action == AlertAction.DELIVERY_FAILED
    sink = SyntheticNotificationSink()
    assert not store.deliver_next(sink, at=moment(4))
    assert store.deliver_next(sink, at=moment(5))
    assert list(sink.delivered) == [attempted]
    for event in store.history():
        assert "secret_bearer_fixture" not in event.model_dump_json()
        assert "ACTUAL-ID" not in event.model_dump_json()
    assert store.history()[0].action == AlertAction.DELIVERED


def test_conflicts_and_stale_resolution_fail_closed(tmp_path):
    base = fixture(tmp_path)
    store = AlertStore.initialize(tmp_path / "alerts.sqlite")
    fail = inspection(base, 0, data=ProbeStatus.FAILED)
    store.record(fail)
    with pytest.raises(AlertStoreError, match="Conflicting"):
        store.record(base)
    original = store.active()[0]
    newer = inspection(base, 1)
    old_feed = tuple(
        row.model_copy(update={"event_at_utc": AT}) if row.kind == HealthCheck.DATA else row
        for row in newer.observations
    )
    with pytest.raises(AlertStoreError, match="newer verified"):
        store.resolve(original.incident_id, newer.model_copy(update={"observations": old_feed}))
    with pytest.raises(AlertStoreError, match="predates"):
        store.record(inspection(base, -1))
    assert store.active() == (original,)


def test_offline_cli_active_and_history_use_sanitized_envelopes(tmp_path, capsys):
    base = fixture(tmp_path)
    request = inspection(base, 0, mismatch=True)
    request = request.model_copy(
        update={
            "observations": tuple(
                row.model_copy(update={"source_id": "token-or-account-identifier"})
                for row in request.observations
            )
        }
    )
    evidence = tmp_path / "health.json"
    evidence.write_text(request.model_dump_json())
    database = str(tmp_path / "alerts.sqlite")
    assert main(["alerts-record", "--store", database, "--evidence", str(evidence)]) == 0
    capsys.readouterr()
    assert main(["alerts-inspect", "--store", database]) == 0
    active = capsys.readouterr().out
    assert json.loads(active)["records"][0]["reason"] == "reconciliation_unresolved"
    assert "token-or-account-identifier" not in active
    assert main(["alerts-inspect", "--store", database, "--history", "--limit", "1"]) == 0
    assert json.loads(capsys.readouterr().out)["records"][0]["action"] == "opened"
    absent = tmp_path / "absent.sqlite"
    assert main(["alerts-inspect", "--store", str(absent)]) == 2
    assert not absent.exists()
