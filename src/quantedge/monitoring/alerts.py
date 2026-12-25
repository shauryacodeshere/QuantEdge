"""Persistent, synthetic-only operational incidents and notification attempts."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from stat import S_ISREG
from typing import Annotated, Literal, Protocol

from pydantic import Field

from quantedge.backtesting.fingerprints import digest
from quantedge.monitoring.health import (
    HealthCheck,
    HealthEvaluation,
    HealthInspection,
    HealthReason,
    HealthState,
    SessionState,
    evaluate_health,
)
from quantedge.risk.contracts import RiskContract, Sha256, UtcTime

_APP_ID = 0x5145414C  # QEAL


class AlertStoreError(ValueError):
    """Invalid alert evidence or lifecycle operation."""


class AlertProjectionGapError(AlertStoreError):
    """The previous committed journal event is missing from the alert projection."""


class Severity(StrEnum):
    WARNING = "warning"
    CRITICAL = "critical"


class AlertAction(StrEnum):
    OPENED = "opened"
    ESCALATED = "escalated"
    REASON_CHANGED = "reason_changed"
    REMINDER = "reminder"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"
    DELIVERY_STARTED = "delivery_started"
    DELIVERY_FAILED = "delivery_failed"
    DELIVERED = "delivered"


type AlertCheck = HealthCheck | Literal["calendar"]
type Cooldown = Annotated[int, Field(strict=True, ge=1, le=86_400)]


class AlertPolicy(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    warning_cooldown_seconds: Cooldown = 300
    critical_cooldown_seconds: Cooldown = 60
    delivery_retry_seconds: Cooldown = 30

    def cooldown(self, severity: Severity) -> timedelta:
        return timedelta(
            seconds=(
                self.critical_cooldown_seconds
                if severity == Severity.CRITICAL
                else self.warning_cooldown_seconds
            )
        )


class Incident(RiskContract):
    incident_id: Sha256
    check: AlertCheck
    severity: Severity
    reason: HealthReason
    opened_at_utc: UtcTime
    last_fault_at_utc: UtcTime
    last_notified_at_utc: UtcTime
    latest_evidence_sha256: Sha256
    acknowledged_at_utc: UtcTime | None = None
    resolved_at_utc: UtcTime | None = None


class AlertEvent(RiskContract):
    incident_id: Sha256
    check: AlertCheck
    severity: Severity
    reason: HealthReason
    action: AlertAction
    at_utc: UtcTime
    evidence_sha256: Sha256 | None = None
    notification_id: Sha256 | None = None


class AlertNotification(RiskContract):
    notification_id: Sha256
    event: AlertEvent
    scope: Literal["synthetic"] = "synthetic"


class NotificationSink(Protocol):
    """Receives only a sanitized, synthetic envelope. Stable IDs support idempotency."""

    def deliver(self, notification: AlertNotification) -> None: ...


class SyntheticNotificationSink:
    def __init__(self) -> None:
        self.delivered: dict[str, AlertNotification] = {}

    def deliver(self, notification: AlertNotification) -> None:
        self.delivered.setdefault(notification.notification_id, notification)


def _utc(at: datetime) -> datetime:
    if at.utcoffset() is None:
        raise AlertStoreError("Alert operation requires an aware timestamp.")
    return at.astimezone(UTC)


def _stamp(at: datetime) -> str:
    return _utc(at).isoformat(timespec="microseconds")


class AlertProjection(RiskContract):
    last_projected_journal_sequence: int
    projection_rebuild_required: bool
    latest_matching: HealthEvaluation | None
    latest_admission: HealthEvaluation | None
    execution_fault_pending: bool


class AlertStoreReader:
    """Read-only SQLite capability with no initialization or migration path."""

    def __init__(self, path: Path) -> None:
        self.path = path.resolve()

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection]:
        if not S_ISREG(self.path.stat().st_mode):
            raise OSError("Alert store path must refer to a regular file.")
        with closing(
            sqlite3.connect(f"{self.path.as_uri()}?mode=ro", uri=True, timeout=1.0)
        ) as conn:
            conn.execute("PRAGMA query_only = ON")
            conn.execute("PRAGMA trusted_schema = OFF")
            if (
                conn.execute("PRAGMA application_id").fetchone()[0],
                conn.execute("PRAGMA user_version").fetchone()[0],
            ) != (_APP_ID, 1):
                raise AlertStoreError("Unsupported alert database.")
            yield conn

    @staticmethod
    def _get(conn: sqlite3.Connection, key: str) -> str | None:
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return None if row is None else str(row[0])

    def _execution_sequence(self, conn: sqlite3.Connection) -> int:
        try:
            sequence = int(self._get(conn, "execution_sequence") or 0)
        except ValueError as exc:
            raise AlertStoreError("Invalid persisted alert projection cursor.") from exc
        if sequence < 0:
            raise AlertStoreError("Invalid persisted alert projection cursor.")
        return sequence

    def _projection(self, conn: sqlite3.Connection) -> AlertProjection:
        def read(key: str) -> HealthEvaluation | None:
            payload = self._get(conn, key)
            return None if payload is None else HealthEvaluation.model_validate_json(payload)

        sequence = self._execution_sequence(conn)
        rebuild = sequence > 0 and self._get(conn, "execution_projection_version") != "2"
        return AlertProjection(
            last_projected_journal_sequence=0 if rebuild else sequence,
            projection_rebuild_required=rebuild,
            latest_matching=None if rebuild else read("execution_matching"),
            latest_admission=None if rebuild else read("execution_admission"),
            execution_fault_pending=bool(self._get(conn, "execution_fault")),
        )

    def projection(self) -> AlertProjection:
        with self._read() as conn:
            conn.execute("BEGIN")
            return self._projection(conn)

    @staticmethod
    def _active(conn: sqlite3.Connection, *, limit: int, offset: int = 0) -> tuple[Incident, ...]:
        return tuple(
            Incident.model_validate_json(row[0])
            for row in conn.execute(
                """SELECT payload FROM incidents WHERE resolved IS NULL
                   ORDER BY check_name LIMIT ? OFFSET ?""",
                (limit, offset),
            )
        )

    def operational_status(self) -> dict[str, object]:
        """Retain the existing CLI view with a single SQLite read snapshot."""
        with self._read() as conn:
            conn.execute("BEGIN")
            projection = self._projection(conn)
            result = projection.model_dump(mode="json")
            for key, report in (
                ("latest_matching", projection.latest_matching),
                ("latest_admission", projection.latest_admission),
            ):
                if report is not None:
                    result[key]["fingerprint_sha256"] = report.fingerprint_sha256
            result["scope"] = "synthetic"
            result["active_incidents"] = [
                row.model_dump(mode="json") for row in self._active(conn, limit=1000)
            ]
            return result

    def active(self, *, limit: int = 100, offset: int = 0) -> tuple[Incident, ...]:
        self._validate_page(limit, offset)
        with self._read() as conn:
            return self._active(conn, limit=limit, offset=offset)

    def history(self, *, limit: int = 100, offset: int = 0) -> tuple[AlertEvent, ...]:
        self._validate_page(limit, offset)
        with self._read() as conn:
            return tuple(
                AlertEvent.model_validate_json(row[0])
                for row in conn.execute(
                    "SELECT payload FROM events ORDER BY seq DESC LIMIT ? OFFSET ?",
                    (limit, offset),
                )
            )

    @staticmethod
    def _validate_page(limit: int, offset: int) -> None:
        if not 1 <= limit <= 1000 or not 0 <= offset <= 10_000:
            raise AlertStoreError("Invalid alert inspection page.")


class AlertStore(AlertStoreReader):
    """SQLite lifecycle and outbox for one synthetic operating scope."""

    @classmethod
    def initialize(cls, path: Path, policy: AlertPolicy | None = None) -> "AlertStore":
        store = cls(path)
        with store._write(create=True) as conn:
            conn.execute(f"PRAGMA application_id = {_APP_ID}")
            conn.execute("PRAGMA user_version = 1")
            conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            conn.execute(
                """CREATE TABLE incidents (
                    id TEXT PRIMARY KEY, check_name TEXT NOT NULL,
                    resolved TEXT, payload TEXT NOT NULL
                )"""
            )
            conn.execute(
                "CREATE UNIQUE INDEX active_check ON incidents(check_name) WHERE resolved IS NULL"
            )
            conn.execute("CREATE TABLE events (seq INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
            conn.execute(
                """CREATE TABLE outbox (
                    id TEXT PRIMARY KEY, incident TEXT NOT NULL REFERENCES incidents(id),
                    next_at TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    finished INTEGER NOT NULL DEFAULT 0, payload TEXT NOT NULL
                )"""
            )
            conn.execute("CREATE INDEX outbox_due ON outbox(next_at, id) WHERE finished = 0")
            store._set(conn, "policy", (policy or AlertPolicy()).model_dump_json())
        return store

    @contextmanager
    def _connect(self, *, create: bool = False) -> Iterator[sqlite3.Connection]:
        mode = "rwc" if create else "rw"
        with closing(sqlite3.connect(f"{self.path.as_uri()}?mode={mode}", uri=True)) as conn:
            identity = conn.execute("PRAGMA application_id").fetchone()[0]
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if create:
                if (
                    identity
                    or version
                    or conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is not None
                ):
                    raise AlertStoreError("Alert database already initialized or incompatible.")
                if conn.execute("PRAGMA journal_mode = WAL").fetchone() != ("wal",):
                    raise AlertStoreError("Alert database requires WAL.")
            elif (identity, version) != (_APP_ID, 1):
                raise AlertStoreError("Unsupported alert database.")
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute("PRAGMA foreign_keys = ON")
            yield conn

    @contextmanager
    def _write(self, *, create: bool = False) -> Iterator[sqlite3.Connection]:
        with self._connect(create=create) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            yield conn

    @staticmethod
    def _set(conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute(
            "INSERT INTO settings VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def _clock(self, conn: sqlite3.Connection, at: datetime) -> str:
        stamp = _stamp(at)
        if stamp < (self._get(conn, "watermark") or ""):
            raise AlertStoreError("Alert operation predates the persisted clock.")
        self._set(conn, "watermark", stamp)
        return stamp

    def _policy(self, conn: sqlite3.Connection) -> AlertPolicy:
        return AlertPolicy.model_validate_json(self._get(conn, "policy") or "")

    @staticmethod
    def _incident(conn: sqlite3.Connection, incident_id: str) -> Incident:
        row = conn.execute("SELECT payload FROM incidents WHERE id=?", (incident_id,)).fetchone()
        if row is None:
            raise AlertStoreError("Unknown incident.")
        return Incident.model_validate_json(row[0])

    @staticmethod
    def _save(conn: sqlite3.Connection, incident: Incident) -> None:
        resolved = incident.resolved_at_utc
        conn.execute(
            """INSERT INTO incidents VALUES (?, ?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
                   resolved=excluded.resolved, payload=excluded.payload""",
            (
                incident.incident_id,
                incident.check,
                None if resolved is None else _stamp(resolved),
                incident.model_dump_json(),
            ),
        )

    @staticmethod
    def _append(
        conn: sqlite3.Connection,
        incident: Incident,
        action: AlertAction,
        at: datetime,
        *,
        evidence: str | None = None,
        notification_id: str | None = None,
    ) -> AlertEvent:
        event = AlertEvent(
            incident_id=incident.incident_id,
            check=incident.check,
            severity=incident.severity,
            reason=incident.reason,
            action=action,
            at_utc=at,
            evidence_sha256=evidence,
            notification_id=notification_id,
        )
        conn.execute("INSERT INTO events(payload) VALUES (?)", (event.model_dump_json(),))
        return event

    def _enqueue(
        self,
        conn: sqlite3.Connection,
        incident: Incident,
        event: AlertEvent,
    ) -> None:
        # Supersede an undelivered older notification without erasing lifecycle evidence.
        self._retire(conn, incident.incident_id)
        notification = AlertNotification(
            notification_id=digest(event.model_dump(mode="json")), event=event
        )
        conn.execute(
            "INSERT INTO outbox(id,incident,next_at,payload) VALUES (?,?,?,?)",
            (
                notification.notification_id,
                incident.incident_id,
                _stamp(event.at_utc),
                notification.model_dump_json(),
            ),
        )

    @staticmethod
    def _retire(conn: sqlite3.Connection, incident_id: str) -> None:
        conn.execute("UPDATE outbox SET finished=1 WHERE incident=? AND finished=0", (incident_id,))

    def _fault(
        self,
        conn: sqlite3.Connection,
        check: AlertCheck,
        state: HealthState,
        reason: HealthReason,
        at: datetime,
        evidence: str,
        policy: AlertPolicy,
    ) -> None:
        severity = Severity.CRITICAL if state == HealthState.CRITICAL else Severity.WARNING
        row = conn.execute(
            "SELECT payload FROM incidents WHERE check_name=? AND resolved IS NULL", (check,)
        ).fetchone()
        notify = True
        action: AlertAction | None
        if row is None:
            incident = Incident(
                incident_id=digest(["synthetic-alert-v1", check, _stamp(at)]),
                check=check,
                severity=severity,
                reason=reason,
                opened_at_utc=at,
                last_fault_at_utc=at,
                last_notified_at_utc=at,
                latest_evidence_sha256=evidence,
            )
            action = AlertAction.OPENED
        else:
            previous = Incident.model_validate_json(row[0])
            escalated = severity == Severity.CRITICAL and previous.severity != Severity.CRITICAL
            peak = Severity.CRITICAL if escalated else previous.severity
            # A pending attempt owns retries. Repeated fault reports must not starve that attempt.
            pending = conn.execute(
                "SELECT 1 FROM outbox WHERE incident=? AND finished=0 LIMIT 1",
                (previous.incident_id,),
            ).fetchone()
            notify = escalated or (
                pending is None and at - previous.last_notified_at_utc >= policy.cooldown(peak)
            )
            action = (
                AlertAction.ESCALATED
                if escalated
                else AlertAction.REMINDER
                if notify
                else AlertAction.REASON_CHANGED
                if previous.reason != reason
                else None
            )
            incident = previous.model_copy(
                update={
                    "severity": peak,
                    "reason": reason if at >= previous.last_fault_at_utc else previous.reason,
                    "latest_evidence_sha256": evidence
                    if at >= previous.last_fault_at_utc
                    else previous.latest_evidence_sha256,
                    "last_fault_at_utc": max(at, previous.last_fault_at_utc),
                    "last_notified_at_utc": max(at, previous.last_notified_at_utc)
                    if notify
                    else previous.last_notified_at_utc,
                    "acknowledged_at_utc": None if escalated else previous.acknowledged_at_utc,
                }
            )
        self._save(conn, incident)
        if action is not None:
            event = self._append(conn, incident, action, at, evidence=evidence)
            if notify:
                self._enqueue(conn, incident, event)

    def _record(
        self,
        conn: sqlite3.Connection,
        report: HealthEvaluation,
        matching: HealthEvaluation | None = None,
    ) -> None:
        at = report.as_of_utc
        stamp = _stamp(at)
        evidence = report.fingerprint_sha256
        if matching is None:
            if self._get(conn, "last_evaluation") == stamp:
                if evidence != self._get(conn, "last_evidence"):
                    raise AlertStoreError("Conflicting health evaluations at one cutoff.")
                return
            self._clock(conn, at)
            self._set(conn, "last_evaluation", stamp)
            self._set(conn, "last_evidence", evidence)
        else:
            previous = self._get(conn, "execution_evaluation_at")
            if matching.as_of_utc != at or (previous is not None and stamp <= previous):
                raise AlertStoreError("Projected decisions require a strictly advancing cutoff.")
            # Delivery and acknowledgment can advance the operator clock during a gap.
            # Replay still processes observations at their original journal cutoffs.
            if stamp > (self._get(conn, "watermark") or ""):
                self._clock(conn, at)
            self._set(conn, "execution_evaluation_at", stamp)
        policy = self._policy(conn)
        earlier = {} if matching is None else {row.check: row for row in matching.checks}
        for result in report.checks:
            prior = earlier.get(result.check)
            if (
                prior is not None
                and prior.state != HealthState.HEALTHY
                and (result.state == HealthState.HEALTHY or prior.state == HealthState.CRITICAL)
            ):
                self._fault(
                    conn,
                    prior.check,
                    prior.state,
                    prior.reason,
                    at,
                    matching.fingerprint_sha256 if matching is not None else evidence,
                    policy,
                )
            elif result.state != HealthState.HEALTHY:
                self._fault(conn, result.check, result.state, result.reason, at, evidence, policy)
        if report.session == SessionState.UNKNOWN:
            severity = (
                HealthState.CRITICAL
                if report.session_reason == HealthReason.CONTRADICTORY_EVIDENCE
                else HealthState.UNKNOWN
            )
            self._fault(conn, "calendar", severity, report.session_reason, at, evidence, policy)

    def record(self, inspection: HealthInspection) -> None:
        with self._write() as conn:
            if self._get(conn, "execution_binding") is not None:
                raise AlertStoreError(
                    "Record operational observations through the execution journal."
                )
            self._record(conn, evaluate_health(inspection))

    def _bind_execution(self, conn: sqlite3.Connection, binding: str) -> None:
        owner = self._get(conn, "execution_binding")
        if owner is None:
            if self._get(conn, "last_evaluation") is not None:
                raise AlertStoreError("Operational projection requires its own alert store.")
            self._set(conn, "execution_binding", binding)
        elif owner != binding:
            raise AlertStoreError("Alert store is bound to a different execution journal.")

    def _start_projection(self, conn: sqlite3.Connection, binding: str, sequence: int) -> bool:
        self._bind_execution(conn, binding)
        previous = self._execution_sequence(conn)
        if previous and self._get(conn, "execution_projection_version") != "2":
            raise AlertStoreError(
                "Legacy projection cursor is unverified. Use a fresh alert store."
            )
        if sequence < 1:
            raise AlertStoreError("Invalid journal sequence.")
        if sequence <= previous:
            return False
        if sequence != previous + 1:
            raise AlertProjectionGapError(
                f"Alert projection expected journal sequence {previous + 1}, received {sequence}."
            )
        if previous == 0:
            self._set(conn, "execution_projection_version", "2")
        return True

    def record_execution(
        self,
        *,
        binding: str,
        sequence: int,
        matching: HealthEvaluation,
        admission: HealthEvaluation,
    ) -> None:
        """Project an already committed governed journal decision idempotently."""
        with self._write() as conn:
            if not self._start_projection(conn, binding, sequence):
                return
            self._record(conn, admission, matching)
            self._set(conn, "execution_sequence", str(sequence))
            self._set(conn, "execution_matching", matching.model_dump_json())
            self._set(conn, "execution_admission", admission.model_dump_json())
            self._set(conn, "execution_fault", "")

    def record_execution_boundary(self, *, binding: str, sequence: int) -> None:
        """Advance over a verified resume or completion record with no health reports."""
        with self._write() as conn:
            if self._start_projection(conn, binding, sequence):
                self._set(conn, "execution_sequence", str(sequence))

    def record_execution_fault(
        self, *, binding: str, at: datetime, check: HealthCheck, reason: HealthReason
    ) -> None:
        with self._write() as conn:
            self._bind_execution(conn, binding)
            evidence = digest(["governed_fault", str(check), str(reason), _stamp(at)])
            if evidence == self._get(conn, "execution_fault"):
                return
            # A failed recovery can be discovered while scanning an earlier committed prefix.
            latest = datetime.fromisoformat(self._get(conn, "watermark") or _stamp(at))
            when = max(latest, at)
            self._fault(
                conn, check, HealthState.CRITICAL, reason, when, evidence, self._policy(conn)
            )
            self._set(conn, "execution_fault", evidence)

    def acknowledge(self, incident_id: str, *, at: datetime) -> Incident:
        with self._write() as conn:
            incident = self._incident(conn, incident_id)
            if incident.resolved_at_utc is not None:
                raise AlertStoreError("Cannot acknowledge a resolved incident.")
            if incident.acknowledged_at_utc is not None:
                return incident
            self._clock(conn, at)
            incident = incident.model_copy(update={"acknowledged_at_utc": _utc(at)})
            self._save(conn, incident)
            self._append(conn, incident, AlertAction.ACKNOWLEDGED, at)
            return incident

    def resolve(self, incident_id: str, inspection: HealthInspection) -> Incident:
        report = evaluate_health(inspection)
        with self._write() as conn:
            incident = self._incident(conn, incident_id)
            if incident.resolved_at_utc is not None:
                return incident
            if self._get(conn, "execution_binding") is None:
                self._record(conn, report)
            self._clock(conn, report.as_of_utc)
            if incident.check == "calendar":
                verified = (
                    report.calendar_sha256 is not None and report.session != SessionState.UNKNOWN
                )
            else:
                check = next(row for row in report.checks if row.check == incident.check)
                verified = (
                    check.reason == HealthReason.VERIFIED
                    and check.state == HealthState.HEALTHY
                    and check.event_at_utc is not None
                    and check.event_at_utc > incident.last_fault_at_utc
                )
            if not verified or report.as_of_utc <= incident.last_fault_at_utc:
                raise AlertStoreError("Resolution requires newer verified recovery evidence.")
            resolved = incident.model_copy(update={"resolved_at_utc": report.as_of_utc})
            self._save(conn, resolved)
            self._retire(conn, incident_id)
            self._append(
                conn,
                resolved,
                AlertAction.RESOLVED,
                report.as_of_utc,
                evidence=report.fingerprint_sha256,
            )
            return resolved

    def deliver_next(self, sink: NotificationSink, *, at: datetime) -> bool:
        """Attempt one due delivery. Uncertain attempts retry with the same notification ID."""
        with self._write() as conn:
            stamp = self._clock(conn, at)
            row = conn.execute(
                """SELECT id, attempts, payload FROM outbox
                   WHERE finished=0 AND next_at<=? ORDER BY next_at,id LIMIT 1""",
                (stamp,),
            ).fetchone()
            if row is None:
                return False
            identity, attempts, payload = row
            message = AlertNotification.model_validate_json(payload)
            retry = at + timedelta(seconds=self._policy(conn).delivery_retry_seconds)
            conn.execute(
                "UPDATE outbox SET attempts=?, next_at=? WHERE id=?",
                (attempts + 1, _stamp(retry), identity),
            )
            incident = self._incident(conn, message.event.incident_id)
            self._append(conn, incident, AlertAction.DELIVERY_STARTED, at, notification_id=identity)
        succeeded = False
        try:
            sink.deliver(message)
            succeeded = True
        except Exception:
            # Sink errors may contain credentials, account IDs or raw responses.
            succeeded = False
        with self._write() as conn:
            # A slow attempt can finish after escalation, resolution or another retry.
            finished_at = datetime.fromisoformat(self._get(conn, "watermark") or _stamp(at))
            if succeeded:
                settled = conn.execute(
                    "UPDATE outbox SET finished=1 WHERE id=? AND attempts=? AND finished=0",
                    (identity, attempts + 1),
                )
                if settled.rowcount:
                    current = self._incident(conn, incident.incident_id)
                    self._save(
                        conn, current.model_copy(update={"last_notified_at_utc": finished_at})
                    )
            self._append(
                conn,
                incident,
                AlertAction.DELIVERED if succeeded else AlertAction.DELIVERY_FAILED,
                finished_at,
                notification_id=identity,
            )
        return True
