"""Recovery and transaction guarantees for the synthetic alert projection."""

import sqlite3
from contextlib import closing

import pytest

from quantedge.monitoring.alerts import (
    AlertAction,
    AlertProjectionGapError,
    AlertStore,
    AlertStoreError,
    Severity,
    SyntheticNotificationSink,
)
from quantedge.monitoring.health import ProbeStatus, evaluate_health
from tests.unit.test_operational_alerts import inspection, moment
from tests.unit.test_operational_health import fixture

BINDING = "synthetic-execution-journal"


def project(store, sequence, report):
    store.record_execution(binding=BINDING, sequence=sequence, matching=report, admission=report)


@pytest.mark.parametrize("after_cursor", [False, True])
def test_interrupted_projection_cannot_skip_fault_or_duplicate_recovery(tmp_path, after_cursor):
    base = fixture(tmp_path)
    path = tmp_path / "alerts.sqlite"
    store = AlertStore.initialize(path)
    warning, critical, recovered = (
        evaluate_health(inspection(base, 0, data=ProbeStatus.IMPAIRED)),
        evaluate_health(inspection(base, 1, data=ProbeStatus.FAILED)),
        evaluate_health(inspection(base, 2)),
    )
    project(store, 1, warning)
    original = store.active()
    before = store.operational_status()
    with closing(sqlite3.connect(path)) as conn, conn:
        if after_cursor:
            conn.execute(
                """CREATE TRIGGER fail_sequence_2 BEFORE UPDATE OF value ON settings
                   WHEN NEW.key='execution_matching' AND
                        (SELECT value FROM settings WHERE key='execution_sequence')='2'
                   BEGIN SELECT RAISE(ABORT, 'synthetic storage failure'); END"""
            )
        else:
            conn.execute(
                """CREATE TRIGGER fail_sequence_2 BEFORE UPDATE OF value ON settings
                   WHEN NEW.key='execution_sequence' AND NEW.value='2'
                   BEGIN SELECT RAISE(ABORT, 'synthetic storage failure'); END"""
            )
    # Abort on either side of the cursor update after the escalation and outbox writes.
    with pytest.raises(sqlite3.IntegrityError, match="synthetic storage failure"):
        project(store, 2, critical)
    assert store.operational_status() == before
    assert store.active() == original
    assert [row.action for row in store.history()] == [AlertAction.OPENED]
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("DROP TRIGGER fail_sequence_2")
    with pytest.raises(AlertProjectionGapError, match="expected journal sequence 2"):
        project(store, 3, recovered)
    with pytest.raises(AlertProjectionGapError):
        store.record_execution_boundary(binding=BINDING, sequence=4)
    assert store.operational_status() == before

    # Operational activity may progress even though journal projection is behind.
    sink = SyntheticNotificationSink()
    assert store.deliver_next(sink, at=moment(5))
    assert next(iter(sink.delivered.values())).event.severity == Severity.WARNING
    assert store.acknowledge(original[0].incident_id, at=moment(5)).acknowledged_at_utc
    store = AlertStore(path)
    for sequence, report in enumerate((warning, critical, recovered), 1):
        project(store, sequence, report)
    store.record_execution_boundary(binding=BINDING, sequence=4)

    (active,) = store.active()
    assert active.incident_id == original[0].incident_id
    assert active.severity == Severity.CRITICAL
    assert active.last_fault_at_utc == moment(1)
    assert active.acknowledged_at_utc is None
    history = store.history()
    assert history[0].action == AlertAction.ESCALATED
    assert history[0].at_utc == moment(1)
    status = store.operational_status()
    assert status["last_projected_journal_sequence"] == 4
    assert status["latest_admission"]["fingerprint_sha256"] == recovered.fingerprint_sha256
    reopened = AlertStore(path)
    for sequence, report in enumerate((warning, critical, recovered), 1):
        project(reopened, sequence, report)
    reopened.record_execution_boundary(binding=BINDING, sequence=4)
    assert reopened.history() == history
    assert reopened.operational_status() == status
    assert reopened.deliver_next(sink, at=moment(6))
    assert len(sink.delivered) == 2
    assert not reopened.deliver_next(sink, at=moment(6))


def test_legacy_high_watermark_cannot_attest_a_complete_prefix(tmp_path):
    report = evaluate_health(inspection(fixture(tmp_path), 0))
    path = tmp_path / "legacy.sqlite"
    store = AlertStore.initialize(path)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.executemany(
            "INSERT INTO settings VALUES (?, ?)",
            (
                ("execution_binding", BINDING),
                ("execution_sequence", "3"),
                ("execution_admission", report.model_dump_json()),
            ),
        )
    status = store.operational_status()
    assert status["projection_rebuild_required"]
    assert status["last_projected_journal_sequence"] == 0
    assert status["latest_admission"] is None
    with pytest.raises(AlertStoreError, match="Legacy projection cursor is unverified"):
        project(store, 2, report)
    with pytest.raises(AlertStoreError, match="Legacy projection cursor is unverified"):
        project(store, 4, report)
    assert store.operational_status() == status
