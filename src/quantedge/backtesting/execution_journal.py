"""Transactional command and evidence log for offline governed synthetic execution."""

import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import RLock

from quantedge.backtesting.broker_reconciliation import ReconciliationStatus
from quantedge.backtesting.checkpoint_state import (
    CheckpointPrefixEvidence,
    LocalExecutionCheckpoint,
)
from quantedge.backtesting.execution_event_log import JournalCheckpoint, SQLiteExecutionLog
from quantedge.backtesting.execution_recovery import (
    COMMAND,
    AdmitExecution,
    ExecutionCommand,
    ExecutionJournalError,
    ExecutionJournalReceipt,
    ExecutionJournalSettings,
    ExecutionProjection,
    HaltExecution,
    ReconcileBrokerSnapshot,
    RecoverBrokerExecution,
    RecoveredExecution,
    command_id,
    legacy_halt_id,
)
from quantedge.backtesting.fingerprints import canonical_bytes
from quantedge.portfolio import OrderSide


class ExecutionJournal:
    """One local synthetic journal. Recover a fresh handle after a failed transaction."""

    def __init__(
        self,
        path: Path,
        settings: ExecutionJournalSettings,
        *,
        create: bool,
        use_checkpoint: bool,
        verify_full_chain: bool,
        fault_hook: Callable[[str], None] | None,
    ) -> None:
        self._lock = RLock()
        self._fault_hook = fault_hook
        self._closed = False
        self._resume_reconciliation_required = False
        self._fresh_reconciliation_sha: str | None = None
        self._resume_snapshot_sequence = 0
        self._scratch = TemporaryDirectory(prefix="quantedge-execution-projection-")
        try:
            settings_json = canonical_bytes(settings.model_dump(mode="json")).decode()
            settings = ExecutionJournalSettings.model_validate_json(settings_json)
            self._log = SQLiteExecutionLog(path, settings_json)
            self._projection = ExecutionProjection(
                settings, Path(self._scratch.name) / "loss.sqlite"
            )
            try:
                if create:
                    self._log.initialize()
                else:
                    self._recover(
                        use_checkpoint=use_checkpoint, verify_full_chain=verify_full_chain
                    )
            except BaseException:
                self._projection.close()
                raise
        except BaseException as exc:
            self._scratch.cleanup()
            if isinstance(exc, (sqlite3.Error, OSError, ValueError)):
                raise ExecutionJournalError("Cannot open or verify the execution journal.") from exc
            raise

    @classmethod
    def initialize(
        cls,
        path: Path,
        settings: ExecutionJournalSettings,
        *,
        _fault_hook: Callable[[str], None] | None = None,
    ) -> "ExecutionJournal":
        return cls(
            path,
            settings,
            create=True,
            use_checkpoint=False,
            verify_full_chain=False,
            fault_hook=_fault_hook,
        )

    @classmethod
    def recover(
        cls,
        path: Path,
        settings: ExecutionJournalSettings,
        *,
        use_checkpoint: bool = True,
        verify_full_chain: bool = False,
        _fault_hook: Callable[[str], None] | None = None,
    ) -> "ExecutionJournal":
        return cls(
            path,
            settings,
            create=False,
            use_checkpoint=use_checkpoint,
            verify_full_chain=verify_full_chain,
            fault_hook=_fault_hook,
        )

    def _recover(self, *, use_checkpoint: bool, verify_full_chain: bool) -> None:
        stored = None
        restored = None
        if use_checkpoint and not verify_full_chain:
            latest = self._log.latest_checkpoint()
            if latest is not None:
                stored, anchor = latest
                receipt = ExecutionJournalReceipt.model_validate_json(anchor.evidence)
                if (receipt.sequence, receipt.event_id) != (anchor.sequence, anchor.identity):
                    raise ExecutionJournalError("Checkpoint anchor receipt identity mismatch.")
                LocalExecutionCheckpoint.model_validate_json(stored.payload).restore(
                    self._projection, receipt
                )
                restored = CheckpointPrefixEvidence(self._projection)
        with (
            closing(self._log.checkpoints()) as checkpoints,
            closing(self._log.history(checkpoint=stored, include_prefix=True)) as history,
        ):
            expected = next(checkpoints, None) if verify_full_chain else None
            for event in history:
                command = COMMAND.validate_json(event.command)
                if (
                    event.identity != command_id(command)
                    and (
                        not isinstance(command, HaltExecution)
                        or event.identity != legacy_halt_id(command)
                    )
                ) or self._encode_command(command) != event.command:
                    raise ExecutionJournalError("Execution journal command identity mismatch.")
                if (
                    stored is not None
                    and restored is not None
                    and event.sequence <= stored.sequence
                ):
                    receipt = ExecutionJournalReceipt.model_validate_json(event.evidence)
                    if (receipt.sequence, receipt.event_id) != (
                        event.sequence,
                        event.identity,
                    ) or self._encode_receipt(receipt) != event.evidence:
                        raise ExecutionJournalError("Invalid historical checkpoint receipt.")
                    restored.observe(receipt)
                    if isinstance(command, ReconcileBrokerSnapshot):
                        self._restore_broker_clock(command, receipt)
                    if event.sequence == stored.sequence:
                        restored.finish()
                    continue
                receipt = self._projection.apply(event.sequence, event.identity, command)
                if self._encode_receipt(receipt) != event.evidence:
                    raise ExecutionJournalError(
                        "Replayed execution contradicts committed evidence."
                    )
                if expected is not None and expected[0].sequence == event.sequence:
                    if expected[1] != event or self._checkpoint_payload() != expected[0].payload:
                        raise ExecutionJournalError(
                            "Full-chain replay contradicts committed checkpoint state."
                        )
                    expected = next(checkpoints, None)
            if expected is not None:
                raise ExecutionJournalError("Full-chain replay did not reach a checkpoint.")
        self._projection.recovered_state()
        self._resume_reconciliation_required = self._projection._broker is not None and (
            stored is not None or self._log.has_checkpoints()
        )
        latest_snapshot = self._projection._broker_timeline.latest
        self._resume_snapshot_sequence = max(
            self._projection._broker_sequence,
            0 if latest_snapshot is None else latest_snapshot.sequence,
        )

    def _restore_broker_clock(
        self, command: ReconcileBrokerSnapshot, receipt: ExecutionJournalReceipt
    ) -> None:
        snapshot = command.snapshot
        broker = self._projection._broker
        if broker is None or receipt.reconciliation is None:
            raise ExecutionJournalError("Checkpoint is missing broker reconciliation evidence.")
        if receipt.reconciliation.snapshot_sha256 != snapshot.snapshot_sha256:
            raise ExecutionJournalError("Checkpoint broker snapshot identity mismatch.")
        if (snapshot.account_id, snapshot.stream_id) != (broker.account_id, broker.stream_id):
            return
        timeline = self._projection._broker_timeline
        conflict_recorded = any(
            row.code == "snapshot_clock_or_sequence_conflict"
            for row in receipt.reconciliation.findings
        )
        if timeline.conflicts(snapshot) and not conflict_recorded:
            raise ExecutionJournalError("Checkpoint broker history contains a regressing snapshot.")
        if not conflict_recorded and (
            snapshot.as_of_utc <= snapshot.observed_at_utc <= command.checked_at_utc
        ):
            timeline.record(snapshot)

    def _checkpoint_payload(self) -> str:
        return canonical_bytes(
            LocalExecutionCheckpoint.capture(self._projection).model_dump(mode="json")
        ).decode()

    @staticmethod
    def _encode_command(command: ExecutionCommand) -> str:
        return canonical_bytes(COMMAND.dump_python(command, mode="json")).decode()

    @staticmethod
    def _encode_receipt(receipt: ExecutionJournalReceipt) -> str:
        return canonical_bytes(receipt.model_dump(mode="json")).decode()

    def append(self, command: ExecutionCommand) -> ExecutionJournalReceipt:
        """Commit input and resulting evidence together, or discard the private projection."""
        with self._lock:
            if self._closed:
                raise ExecutionJournalError("Execution journal is closed. Recover a fresh handle.")
            try:
                command = COMMAND.validate_json(self._encode_command(command))
                if isinstance(command, HaltExecution):
                    command = command.canonicalized()
                raw = self._encode_command(command)
                identity = command_id(command)
                with closing(self._log.connect()) as conn, conn:
                    conn.execute("BEGIN IMMEDIATE")
                    self._log.verify_current(conn)
                    prior = self._log.find(conn, identity)
                    if prior is None and isinstance(command, HaltExecution):
                        legacy = self._log.find(conn, legacy_halt_id(command))
                        if legacy is not None:
                            earlier = HaltExecution.model_validate_json(legacy.command)
                            if command_id(earlier) == identity:
                                prior = legacy
                    if prior is not None:
                        prior.verify()
                        prior_raw = prior.command
                        if isinstance(command, HaltExecution):
                            prior_raw = self._encode_command(
                                HaltExecution.model_validate_json(prior_raw).canonicalized()
                            )
                        if raw != prior_raw:
                            raise ExecutionJournalError(
                                "Conflicting execution event identity or evidence."
                            )
                        receipt = ExecutionJournalReceipt.model_validate_json(prior.evidence)
                        if receipt.event_id != prior.identity or receipt.sequence != prior.sequence:
                            raise ExecutionJournalError("Execution receipt identity mismatch.")
                        return receipt
                    if self._resume_reconciliation_required and (
                        (
                            isinstance(command, RecoverBrokerExecution)
                            and command.snapshot.snapshot_sha256 != self._fresh_reconciliation_sha
                        )
                        or (
                            isinstance(command, AdmitExecution)
                            and any(
                                leg.side == OrderSide.BUY
                                for row in command.proposals
                                for leg in row.intent.legs
                            )
                        )
                    ):
                        raise ExecutionJournalError(
                            "Checkpoint recovery requires fresh broker reconciliation."
                        )
                    receipt = self._projection.apply(self._log.sequence + 1, identity, command)
                    event = self._log.write(conn, identity, raw, self._encode_receipt(receipt))
                    if self._fault_hook is not None:
                        self._fault_hook("before_commit")
                self._log.accept(event)
                if isinstance(command, ReconcileBrokerSnapshot):
                    self._fresh_reconciliation_sha = (
                        command.snapshot.snapshot_sha256
                        if command.snapshot.sequence > self._resume_snapshot_sequence
                        else None
                    )
                if (
                    isinstance(command, (ReconcileBrokerSnapshot, RecoverBrokerExecution))
                    and command.snapshot.snapshot_sha256 == self._fresh_reconciliation_sha
                    and receipt.reconciliation is not None
                    and receipt.reconciliation.status == ReconciliationStatus.VERIFIED
                    and self._projection._exposure_reconciled()
                ):
                    self._resume_reconciliation_required = False
                if self._fault_hook is not None:
                    self._fault_hook("after_commit")
                return receipt
            except BaseException as exc:
                self.close()
                if isinstance(exc, (sqlite3.Error, OSError, ValueError)):
                    raise ExecutionJournalError(
                        "Execution journal rejected the operation."
                    ) from exc
                raise

    def checkpoint(self) -> JournalCheckpoint:
        """Save recoverable state without modifying or pruning the command history."""
        with self._lock:
            if self._closed:
                raise ExecutionJournalError("Execution journal is closed. Recover a fresh handle.")
            try:
                with closing(self._log.connect()) as conn, conn:
                    conn.execute("BEGIN IMMEDIATE")
                    self._log.verify_current(conn)
                    payload = self._checkpoint_payload()
                    checkpoint = self._log.save_checkpoint(conn, payload)
                    if self._fault_hook is not None:
                        self._fault_hook("before_checkpoint_commit")
                if self._fault_hook is not None:
                    self._fault_hook("after_checkpoint_commit")
                return checkpoint
            except BaseException:
                self.close()
                raise

    def state(self) -> RecoveredExecution:
        """Expose only a verified committed projection, without mutable simulator handles."""
        with self._lock:
            if self._closed:
                raise ExecutionJournalError("Execution journal is closed. Recover a fresh handle.")
            try:
                with closing(self._log.connect()) as conn:
                    self._log.verify_current(conn)
                state = self._projection.recovered_state()
                if self._resume_reconciliation_required:
                    return replace(state, exposure_reconciled=False)
                return state
            except BaseException as exc:
                self.close()
                if isinstance(exc, (sqlite3.Error, OSError, ValueError)):
                    raise ExecutionJournalError("Cannot verify committed execution state.") from exc
                raise

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                try:
                    self._projection.close()
                finally:
                    self._scratch.cleanup()
