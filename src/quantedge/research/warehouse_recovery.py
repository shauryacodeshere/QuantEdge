"""Durable decision boundaries for verified synthetic warehouse replay."""

import inspect
import os
import sqlite3
from collections.abc import Callable, Generator, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from stat import S_ISREG
from typing import Literal

from pydantic import TypeAdapter, model_validator

from quantedge.backtesting.broker_reconciliation import (
    BrokerBinding,
    BrokerComparison,
    BrokerSnapshot,
    BrokerTimeline,
    LocalBrokerEvidence,
    ReconciliationFinding,
    ReconciliationReport,
    ReconciliationStatus,
    compare_broker_snapshot,
)
from quantedge.backtesting.checkpoint_state import EconomicCheckpoint
from quantedge.backtesting.exceptions import BacktestGovernanceError
from quantedge.backtesting.execution_event_log import (
    ExecutionEvent,
    JournalCheckpoint,
    SQLiteExecutionLog,
)
from quantedge.backtesting.execution_recovery import (
    ExecutionEvidence,
    ExecutionJournalError,
    RecoveredExecution,
)
from quantedge.backtesting.fingerprints import canonical_bytes, digest
from quantedge.monitoring.alerts import AlertStore
from quantedge.monitoring.health import HealthCheck, HealthEvaluation, HealthReason
from quantedge.monitoring.operational import (
    OperationalCollector,
    OperationalDecision,
    WarehouseOperational,
)
from quantedge.risk import RiskDecision
from quantedge.risk.contracts import RiskContract, UtcTime
from quantedge.strategies import ObservationBatch, Strategy

_BATCH = TypeAdapter(ObservationBatch)


@dataclass(frozen=True, slots=True)
class WarehouseDurability:
    """Opt in with a fixed synthetic broker scope and explicit resume evidence."""

    path: Path
    broker: BrokerBinding
    resume_snapshot: BrokerSnapshot | None = None
    # Diagnostic consumer sees committed state only, with no capability to mutate execution.
    on_checkpoint: Callable[[RecoveredExecution], None] | None = None
    checkpoint_every: int | None = None
    use_checkpoint: bool = True
    operational: WarehouseOperational | None = None

    def __post_init__(self) -> None:
        if self.checkpoint_every is not None and (
            type(self.checkpoint_every) is not int or self.checkpoint_every <= 0
        ):
            raise ValueError("Warehouse checkpoint interval must be a positive decision count.")


class WarehouseCheckpointState(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    economy: EconomicCheckpoint
    strategy_evidence: dict[str, object]


def durable_strategy_identity(strategy: Strategy) -> tuple[str, str, str]:
    cls = type(strategy)
    try:
        implementation = inspect.getsource(cls)
        source = inspect.getsourcefile(cls)
        if source is None:
            raise OSError("Defining source module is unavailable.")
        module_sha = sha256(Path(source).read_bytes()).hexdigest()
    except (OSError, TypeError) as exc:
        raise BacktestGovernanceError(
            "Durable strategy requires inspectable Python implementation."
        ) from exc
    # Bind the package implementation separately in the run header.
    return (
        cls.__module__,
        cls.__qualname__,
        digest([implementation, module_sha, strategy.config_digest]),
    )


class WarehouseEventInput(RiskContract):
    kind: Literal["decision", "resume", "complete"]
    at_utc: UtcTime
    observation_sha256: str | None = None
    snapshot: BrokerSnapshot | None = None

    @model_validator(mode="after")
    def _validate_kind(self) -> "WarehouseEventInput":
        if (self.observation_sha256 is not None) != (self.kind == "decision") or (
            self.snapshot is not None
        ) != (self.kind == "resume"):
            raise ValueError("Warehouse event payload does not match its kind.")
        return self

    @property
    def identity(self) -> str:
        return digest(
            [
                self.kind,
                self.at_utc.isoformat(),
                None if self.snapshot is None else self.snapshot.snapshot_sha256,
            ]
        )


@contextmanager
def warehouse_execution_lease(path: Path) -> Iterator[Callable[[], None]]:
    """Hold one process-wide owner for the full run. The OS releases it after a crash."""
    try:
        import fcntl
    except ImportError as exc:
        raise BacktestGovernanceError(
            "Durable warehouse execution requires local POSIX locking."
        ) from exc

    target = path.parent.resolve() / path.name
    lease_path = target.with_name(target.name + ".lease")
    try:
        descriptor = os.open(lease_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    except OSError as exc:
        raise BacktestGovernanceError("Cannot safely open the warehouse journal lease.") from exc
    try:
        locked = os.fstat(descriptor)
        if not S_ISREG(locked.st_mode) or locked.st_nlink != 1:
            raise BacktestGovernanceError("Warehouse journal lease must have one regular path.")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise BacktestGovernanceError(
                "Warehouse execution journal already has an active owner."
            ) from exc

        def verify() -> None:
            try:
                named = lease_path.lstat()
            except OSError as exc:
                raise BacktestGovernanceError("Warehouse journal lease disappeared.") from exc
            if (named.st_dev, named.st_ino, named.st_nlink) != (locked.st_dev, locked.st_ino, 1):
                raise BacktestGovernanceError("Warehouse journal lease ownership changed.")

        verify()
        yield verify
    finally:
        os.close(descriptor)


def _verify_alert_storage(journal_path: Path, alert_path: Path) -> Path:
    """Keep the secondary database and its SQLite files outside primary custody."""
    suffixes = ("-wal", "-shm", "-journal")
    primary = journal_path.resolve()
    alert = alert_path.resolve()
    owned = {primary.with_name(primary.name + suffix) for suffix in ("", ".lease", *suffixes)}
    for suffix in ("", *suffixes):
        path = alert.with_name(alert.name + suffix)
        if path in owned:
            raise OSError("Operational alerts require a separate database.")
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if not S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise OSError(
                "Operational alert database and sidecars require single-link regular files."
            )
    return alert


class WarehouseExecutionRecovery:
    """Verify a committed prefix and append only new execution decisions."""

    def __init__(
        self,
        options: WarehouseDurability,
        binding: dict[str, object],
        evidence: ExecutionEvidence,
        opened_at: datetime,
        *,
        verify_lease: Callable[[], None],
        operational: OperationalCollector | None = None,
        fault_hook: Callable[[str, datetime], None] | None = None,
    ) -> None:
        self._verify_lease = verify_lease
        self._verify_lease()
        self._options = options
        self._operational = operational
        self._matching: HealthEvaluation | None = None
        self._operation: OperationalDecision | None = None
        self._operational_broker = BrokerTimeline()
        if operational is not None:
            binding = {**binding, "operational_sha256": operational.options.binding_sha256}
            try:
                _verify_alert_storage(options.path, operational.options.alert_path)
            except OSError as exc:
                raise BacktestGovernanceError(str(exc)) from exc
        settings = canonical_bytes(
            {"schema_version": "1.0.0", **binding, "broker": options.broker.model_dump(mode="json")}
        ).decode()
        self._log = SQLiteExecutionLog(
            options.path, settings, domain="synthetic-warehouse-execution"
        )
        self._evidence = evidence
        self._opened_at = self._at = opened_at
        self._fault_hook = fault_hook
        self._broker_orders: dict[str, str] = {}
        self._broker_fills: dict[str, str] = {}
        self._timeline = BrokerTimeline()
        self._resume_snapshot_used = False
        self._must_reconcile = False
        self._history: Generator[ExecutionEvent, None, None] | None = None
        self._pending: ExecutionEvent | None = None
        self._active: WarehouseEventInput | None = None
        self._checkpoint: JournalCheckpoint | None = None
        self._decisions = 0
        try:
            if self._log.path.exists():
                if self._log.path.stat().st_nlink != 1:
                    raise BacktestGovernanceError("Warehouse execution journal must have one path.")
                stored = self._log.latest_checkpoint() if options.use_checkpoint else None
                if stored is not None:
                    self._checkpoint, anchor = stored
                    if WarehouseEventInput.model_validate_json(anchor.command).kind != "decision":
                        raise BacktestGovernanceError(
                            "Warehouse checkpoint must anchor a committed decision."
                        )
                self._history = self._log.history()
                self._advance()
                self._must_reconcile = self._pending is not None
                if not self._must_reconcile and options.resume_snapshot is not None:
                    raise BacktestGovernanceError("Warehouse journal has no committed checkpoint.")
            elif options.resume_snapshot is not None:
                raise BacktestGovernanceError(
                    "Warehouse execution journal is missing for recovery."
                )
            else:
                self._log.initialize()
        except (ExecutionJournalError, sqlite3.Error, OSError):
            self._project_fault(opened_at, HealthCheck.PERSISTENCE, HealthReason.PROBE_FAILED)
            self.close()
            raise
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        if self._history is not None:
            self._history.close()
            self._history = None

    def _advance(self) -> None:
        try:
            self._pending = next(self._history, None) if self._history is not None else None
        except sqlite3.Error as exc:
            raise BacktestGovernanceError("Cannot verify the durable warehouse journal.") from exc

    def _expect(self, command: WarehouseEventInput) -> None:
        pending = self._pending
        if pending is not None and (
            pending.identity != command.identity
            or pending.command != canonical_bytes(command.model_dump(mode="json")).decode()
        ):
            raise BacktestGovernanceError("Warehouse recovery input or decision cutoff changed.")

    def _record(
        self,
        command: WarehouseEventInput,
        evidence: object,
        operation: OperationalDecision | None = None,
    ) -> None:
        self._verify_lease()
        self._expect(command)
        payload = canonical_bytes(evidence).decode()
        pending = self._pending
        if pending is not None:
            if pending.evidence != payload:
                raise BacktestGovernanceError(
                    "Rebuilt warehouse execution contradicts committed evidence."
                )
            self._advance()
            self._project_committed_event(pending.sequence, operation)
            return
        raw = canonical_bytes(command.model_dump(mode="json")).decode()
        try:
            with closing(self._log.connect()) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                self._log.verify_current(conn)
                event = self._log.write(conn, command.identity, raw, payload)
                if self._fault_hook is not None:
                    self._fault_hook("before_commit", command.at_utc)
            self._log.accept(event)
        except sqlite3.Error as exc:
            raise BacktestGovernanceError("Cannot commit the warehouse decision.") from exc
        if self._fault_hook is not None:
            self._fault_hook("after_commit", command.at_utc)
        self._project_committed_event(event.sequence, operation)

    def _reconcile(self, snapshot: BrokerSnapshot, next_at: datetime) -> ReconciliationReport:
        if snapshot.as_of_utc != self._at or not self._at <= snapshot.observed_at_utc <= next_at:
            raise BacktestGovernanceError("Broker snapshot must align with the recovered cutoff.")
        if self._timeline.conflicts(snapshot):
            raise BacktestGovernanceError(
                "Warehouse recovery broker snapshot regressed or conflicted."
            )
        comparison = self._compare_snapshot(snapshot, checked_at=snapshot.observed_at_utc)
        if comparison.report.status != ReconciliationStatus.VERIFIED:
            codes = sorted({row.code for row in comparison.report.findings})
            raise BacktestGovernanceError(
                f"Warehouse recovery requires verified broker reconciliation ({', '.join(codes)})."
            )
        self._timeline.record(snapshot)
        self._broker_orders.update(comparison.order_links)
        self._broker_fills.update(comparison.fill_links)
        return comparison.report

    def _compare_snapshot(
        self, snapshot: BrokerSnapshot, *, checked_at: datetime
    ) -> BrokerComparison:
        state = self._evidence.state(self._at)
        return compare_broker_snapshot(
            self._options.broker,
            snapshot,
            LocalBrokerEvidence(
                state.execution,
                state.equity,
                state.positions,
                self._opened_at,
                self._at,
                {},
                self._broker_orders,
                self._broker_fills,
            ),
            checked_at=checked_at,
        )

    def _alert_store(self) -> AlertStore:
        if self._operational is None:
            raise BacktestGovernanceError("Operational monitoring is disabled.")
        path = _verify_alert_storage(self._log.path, self._operational.options.alert_path)
        return AlertStore(path) if path.exists() else AlertStore.initialize(path)

    @property
    def _alert_binding(self) -> str:
        return digest([str(self._log.path), self._log.settings_sha])

    def _project_fault(self, at: datetime, check: HealthCheck, reason: HealthReason) -> None:
        if self._operational is not None:
            try:
                self._alert_store().record_execution_fault(
                    binding=self._alert_binding, at=at, check=check, reason=reason
                )
            except (OSError, ValueError, sqlite3.Error):
                # A secondary alert database has no authority over primary execution custody.
                return

    def _project_committed_event(
        self,
        sequence: int,
        operation: OperationalDecision | None,
    ) -> None:
        if self._operational is None:
            return
        try:
            store = self._alert_store()
            if operation is None:
                store.record_execution_boundary(binding=self._alert_binding, sequence=sequence)
            else:
                store.record_execution(
                    binding=self._alert_binding,
                    sequence=sequence,
                    matching=operation.matching,
                    admission=operation.admission,
                )
        except (OSError, ValueError, sqlite3.Error):
            # Continue primary execution. The secondary cursor remains at the gap
            # until the committed prefix is replayed in order.
            return

    def allow_entry_matching(self, batch: ObservationBatch) -> bool:
        collector = self._operational
        if collector is None:
            return True
        at = batch.decision_time_utc
        try:
            self._verify_lease()
            if self._pending is None:
                with closing(self._log.connect()) as conn, conn:
                    conn.execute("BEGIN")
                    self._log.verify_current(conn)
        except (BacktestGovernanceError, ExecutionJournalError, OSError, sqlite3.Error):
            self._project_fault(at, HealthCheck.PERSISTENCE, HealthReason.PROBE_FAILED)
            raise
        for snapshot in collector.due_snapshots(at, committed_at=self._at):
            comparison = self._compare_snapshot(snapshot, checked_at=snapshot.observed_at_utc)
            report = comparison.report
            monotonic = not self._operational_broker.conflicts(snapshot)
            if not monotonic:
                report = report.model_copy(
                    update={
                        "status": ReconciliationStatus.UNRESOLVED,
                        "findings": (
                            *report.findings,
                            ReconciliationFinding(
                                status=ReconciliationStatus.UNRESOLVED,
                                code="snapshot_clock_or_sequence_conflict",
                                identity="snapshot",
                            ),
                        ),
                    }
                )
            elif comparison.usable:
                self._operational_broker.record(snapshot)
                if report.status == ReconciliationStatus.VERIFIED:
                    self._broker_orders.update(comparison.order_links)
                    self._broker_fills.update(comparison.fill_links)
            collector.observe_broker(snapshot, report, usable=comparison.usable and monotonic)
        self._matching = collector.evaluate(at, persisted_at=at)
        return not self._matching.recommend_block_new_exposure

    def allow_entry_admission(self, batch: ObservationBatch) -> bool:
        if self._operational is None:
            return True
        if self._matching is None:
            raise BacktestGovernanceError("Operational decision lacks a matching evaluation.")
        self._operational.accept_batch(batch)
        at = batch.decision_time_utc
        admission = self._operational.evaluate(at, persisted_at=at)
        self._operation = OperationalDecision(matching=self._matching, admission=admission)
        return not admission.recommend_block_new_exposure

    def _before(self, command: WarehouseEventInput) -> None:
        self._verify_lease()
        next_at = command.at_utc
        # Historical reconciliations are replayed against the reconstructed state.
        while self._pending is not None:
            prior = WarehouseEventInput.model_validate_json(self._pending.command)
            if prior.kind != "resume":
                break
            if prior.snapshot is None or prior.at_utc != next_at:
                raise BacktestGovernanceError(
                    "Missing or misplaced warehouse reconciliation evidence."
                )
            report = self._reconcile(prior.snapshot, next_at)
            self._record(prior, report.model_dump(mode="json"))
        self._expect(command)
        if (
            command.kind == "complete"
            and self._pending is not None
            and self._options.resume_snapshot is not None
            and not self._resume_snapshot_used
        ):
            raise BacktestGovernanceError(
                "A completed warehouse journal cannot accept a resume snapshot."
            )
        if self._pending is None and self._must_reconcile:
            if self._checkpoint is not None:
                raise BacktestGovernanceError("Warehouse checkpoint anchor was not reproduced.")
            snapshot = self._options.resume_snapshot
            if snapshot is None:
                self._project_fault(
                    next_at, HealthCheck.RECONCILIATION, HealthReason.MISSING_EVIDENCE
                )
                raise BacktestGovernanceError(
                    "A verified broker snapshot is required to resume warehouse execution."
                )
            snapshot = BrokerSnapshot.model_validate_json(snapshot.model_dump_json())
            # An earlier durable gate may exist if a crash happened before the next decision commit.
            already_recorded = snapshot == self._timeline.latest
            try:
                report = self._reconcile(snapshot, next_at)
            except BacktestGovernanceError:
                self._project_fault(
                    next_at, HealthCheck.RECONCILIATION, HealthReason.RECONCILIATION_UNRESOLVED
                )
                raise
            if not already_recorded:
                self._record(
                    WarehouseEventInput(kind="resume", at_utc=next_at, snapshot=snapshot),
                    report.model_dump(mode="json"),
                )
            self._must_reconcile = False
            self._resume_snapshot_used = True

    def before_decision(self, batch: ObservationBatch) -> None:
        command = WarehouseEventInput(
            kind="decision",
            at_utc=batch.decision_time_utc,
            observation_sha256=digest(_BATCH.dump_python(batch, mode="json")),
        )
        try:
            self._before(command)
        except (ExecutionJournalError, OSError, sqlite3.Error):
            self._project_fault(command.at_utc, HealthCheck.PERSISTENCE, HealthReason.PROBE_FAILED)
            raise
        self._active = command
        self._matching = None
        self._operation = None

    def commit_decision(
        self, decisions: tuple[RiskDecision, ...], strategy_evidence: dict[str, object]
    ) -> None:
        command = self._active
        if command is None:
            raise BacktestGovernanceError("Warehouse decision lacks a journal boundary.")
        receipt = self._evidence.capture(
            self._log.sequence + 1, command.identity, command.at_utc, decisions
        )
        new = self._pending is None
        sequence = receipt.sequence
        self._decisions += 1
        interval = self._options.checkpoint_every
        verify = self._checkpoint is not None and sequence == self._checkpoint.sequence
        save = new and interval is not None and self._decisions % interval == 0
        payload = None
        if verify or save:
            payload = canonical_bytes(
                WarehouseCheckpointState(
                    economy=EconomicCheckpoint.capture(self._evidence),
                    strategy_evidence=strategy_evidence,
                ).model_dump(mode="json")
            ).decode()
        if self._checkpoint is not None and verify:
            if payload != self._checkpoint.payload:
                raise BacktestGovernanceError(
                    "Rebuilt warehouse state contradicts its committed checkpoint."
                )
            self._checkpoint = None
        data = {"execution": receipt.model_dump(mode="json"), "strategy": strategy_evidence}
        operation = self._operation
        if self._operational is not None:
            if operation is None:
                if self._matching is None:
                    raise BacktestGovernanceError("Missing operational decision evidence.")
                # The simulator may terminate a session before the admission stage.
                operation = OperationalDecision(matching=self._matching, admission=self._matching)
            data["operational"] = operation.model_dump(mode="json")
        try:
            self._record(command, data, operation)
        except (BacktestGovernanceError, ExecutionJournalError, OSError, sqlite3.Error):
            self._project_fault(command.at_utc, HealthCheck.PERSISTENCE, HealthReason.PROBE_FAILED)
            raise
        if save and payload is not None:
            try:
                self._save_checkpoint(payload, command.at_utc)
            except (BacktestGovernanceError, ExecutionJournalError, OSError, sqlite3.Error):
                self._project_fault(
                    command.at_utc, HealthCheck.PERSISTENCE, HealthReason.PROBE_FAILED
                )
                raise
        self._at = command.at_utc
        self._active = None
        if new and self._options.on_checkpoint is not None:
            self._options.on_checkpoint(self._evidence.state(self._at))

    def _save_checkpoint(self, payload: str, at: datetime) -> None:
        self._verify_lease()
        try:
            with closing(self._log.connect()) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                self._log.save_checkpoint(conn, payload)
                if self._fault_hook is not None:
                    self._fault_hook("before_checkpoint_commit", at)
        except sqlite3.Error as exc:
            raise BacktestGovernanceError("Cannot commit the warehouse checkpoint.") from exc
        if self._fault_hook is not None:
            self._fault_hook("after_checkpoint_commit", at)

    def before_finish(self, at: datetime) -> None:
        self._before(WarehouseEventInput(kind="complete", at_utc=at))

    def complete(self, result_sha256: str, physical_sha256: str) -> None:
        command = WarehouseEventInput(kind="complete", at_utc=self._at)
        receipt = self._evidence.capture(self._log.sequence + 1, command.identity, self._at, ())
        self._record(
            command,
            {
                "result_sha256": result_sha256,
                "physical_sha256": physical_sha256,
                "execution": receipt.model_dump(mode="json"),
            },
        )
        if self._pending is not None or self._checkpoint is not None:
            raise BacktestGovernanceError("Unexpected evidence after warehouse replay completion.")
