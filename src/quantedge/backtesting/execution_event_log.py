"""Shared SQLite transaction and chain verification for synthetic execution journals."""

import sqlite3
from collections.abc import Generator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from stat import S_ISREG

from quantedge.backtesting.execution_recovery import ExecutionJournalError
from quantedge.backtesting.fingerprints import digest

_SCHEMA = 1
_CHECKPOINT_SCHEMA = 1


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    sequence: int
    identity: str
    previous_sha: str
    command: str
    evidence: str
    checksum: str

    @classmethod
    def seal(
        cls, sequence: int, identity: str, previous: str, command: str, evidence: str
    ) -> "ExecutionEvent":
        return cls(
            sequence,
            identity,
            previous,
            command,
            evidence,
            digest([sequence, identity, previous, command, evidence]),
        )

    def verify(self) -> None:
        if self != self.seal(
            self.sequence, self.identity, self.previous_sha, self.command, self.evidence
        ):
            raise ExecutionJournalError("Execution journal event checksum mismatch.")


@dataclass(frozen=True, slots=True)
class JournalCheckpoint:
    sequence: int
    journal_sha256: str
    settings_sha256: str
    payload: str
    checksum: str

    @property
    def size_bytes(self) -> int:
        return len(self.payload.encode("utf-8"))


class SQLiteExecutionLog:
    """The existing schema, with a binding domain for independent journal uses."""

    def __init__(
        self, path: Path, settings: str, *, domain: str = "synthetic-execution-journal"
    ) -> None:
        self.path = path.parent.resolve() / path.name
        self._file_identity: tuple[int, int] | None = None
        self.settings = settings
        self.settings_sha = digest([domain, _SCHEMA, settings])
        self.sequence, self.head = 0, self.settings_sha

    def _verify_file(self) -> None:
        stat = self.path.lstat()
        if not S_ISREG(stat.st_mode) or stat.st_nlink != 1:
            raise ExecutionJournalError("Execution journal must be a single-link regular file.")
        identity = (stat.st_dev, stat.st_ino)
        if self._file_identity is not None and identity != self._file_identity:
            raise ExecutionJournalError("Execution journal file ownership changed.")
        self._file_identity = identity
        for suffix in ("-wal", "-shm", "-journal"):
            try:
                sidecar = self.path.with_name(self.path.name + suffix).lstat()
            except FileNotFoundError:
                continue
            if not S_ISREG(sidecar.st_mode) or sidecar.st_nlink != 1:
                raise ExecutionJournalError("Execution journal sidecar is not a private file.")

    def connect(self, *, initializing: bool = False) -> sqlite3.Connection:
        self._verify_file()
        conn = sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True)
        try:
            self._verify_file()
            mode = "PRAGMA journal_mode = WAL" if initializing else "PRAGMA journal_mode"
            if conn.execute(mode).fetchone() != ("wal",):
                raise ExecutionJournalError("Execution journal requires SQLite WAL.")
            conn.execute("PRAGMA synchronous = FULL")
        except BaseException:
            conn.close()
            raise
        return conn

    def initialize(self) -> None:
        with self.path.open("xb"):
            pass
        with closing(self.connect(initializing=True)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """CREATE TABLE journal (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    schema_version INTEGER NOT NULL,
                    settings TEXT NOT NULL, settings_sha TEXT NOT NULL,
                    head_seq INTEGER NOT NULL, head_sha TEXT NOT NULL
                )"""
            )
            conn.execute(
                """CREATE TABLE execution_events (
                    seq INTEGER PRIMARY KEY,
                    event_id TEXT NOT NULL UNIQUE, previous_sha TEXT NOT NULL,
                    command TEXT NOT NULL, evidence TEXT NOT NULL, event_sha TEXT NOT NULL
                )"""
            )
            conn.execute(
                "INSERT INTO journal VALUES (1, ?, ?, ?, 0, ?)",
                (_SCHEMA, self.settings, self.settings_sha, self.head),
            )

    def _header(self, conn: sqlite3.Connection) -> tuple[int, str]:
        rows = conn.execute(
            "SELECT schema_version, settings, settings_sha, head_seq, head_sha FROM journal"
        ).fetchall()
        if len(rows) != 1 or rows[0][:3] != (_SCHEMA, self.settings, self.settings_sha):
            raise ExecutionJournalError("Execution journal version or bound settings mismatch.")
        seq, sha = rows[0][3:]
        if not isinstance(seq, int) or not isinstance(sha, str):
            raise ExecutionJournalError("Execution journal head is invalid.")
        return seq, sha

    def history(
        self, *, checkpoint: JournalCheckpoint | None = None, include_prefix: bool = False
    ) -> Generator[ExecutionEvent, None, None]:
        """Verify the stored chain under a consistent read transaction."""
        after_sequence = 0 if checkpoint is None else checkpoint.sequence
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN")
            if conn.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise ExecutionJournalError("SQLite execution journal integrity check failed.")
            header = self._header(conn)
            if not 0 <= after_sequence <= header[0]:
                raise ExecutionJournalError("Checkpoint is outside the committed history.")
            for row in conn.execute(
                "SELECT seq, event_id, previous_sha, command, evidence, event_sha "
                "FROM execution_events ORDER BY seq"
            ):
                event = ExecutionEvent(*row)
                self.verify_next(event)
                if (
                    checkpoint is not None
                    and event.sequence == after_sequence
                    and event.checksum != checkpoint.journal_sha256
                ):
                    raise ExecutionJournalError("Checkpoint anchor changed during recovery.")
                if include_prefix or event.sequence > after_sequence:
                    yield event
                self.accept(event)
            if header != (self.sequence, self.head):
                raise ExecutionJournalError("Execution journal is missing committed events.")

    def verify_next(self, event: ExecutionEvent) -> None:
        if event.sequence != self.sequence + 1 or event.previous_sha != self.head:
            raise ExecutionJournalError("Execution journal sequence or checksum mismatch.")
        event.verify()

    def verify_current(self, conn: sqlite3.Connection) -> None:
        if self._header(conn) != (self.sequence, self.head):
            raise ExecutionJournalError("Execution journal changed. Recover a fresh handle.")
        last = conn.execute(
            "SELECT seq, event_id, previous_sha, command, evidence, event_sha "
            "FROM execution_events ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        if last is None and self.sequence == 0:
            return
        if last is None or (last[0], last[5]) != (self.sequence, self.head):
            raise ExecutionJournalError("Execution journal tail differs from the committed head.")
        ExecutionEvent(*last).verify()

    def find(self, conn: sqlite3.Connection, identity: str) -> ExecutionEvent | None:
        row = conn.execute(
            "SELECT seq, event_id, previous_sha, command, evidence, event_sha "
            "FROM execution_events WHERE event_id = ?",
            (identity,),
        ).fetchone()
        return None if row is None else ExecutionEvent(*row)

    def write(
        self, conn: sqlite3.Connection, identity: str, command: str, evidence: str
    ) -> ExecutionEvent:
        event = ExecutionEvent.seal(self.sequence + 1, identity, self.head, command, evidence)
        conn.execute(
            "INSERT INTO execution_events VALUES (?, ?, ?, ?, ?, ?)",
            (event.sequence, identity, self.head, command, evidence, event.checksum),
        )
        conn.execute(
            "UPDATE journal SET head_seq = ?, head_sha = ? WHERE singleton = 1",
            (event.sequence, event.checksum),
        )
        return event

    def accept(self, event: ExecutionEvent) -> None:
        self.sequence, self.head = event.sequence, event.checksum

    def save_checkpoint(self, conn: sqlite3.Connection, payload: str) -> JournalCheckpoint:
        """Write the checkpoint in the caller's immediate transaction."""
        self.verify_current(conn)
        if self.sequence < 1:
            raise ExecutionJournalError("A checkpoint requires a committed execution event.")
        conn.execute(
            """CREATE TABLE IF NOT EXISTS execution_checkpoints (
                seq INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL,
                journal_sha TEXT NOT NULL, settings_sha TEXT NOT NULL,
                payload TEXT NOT NULL, sha TEXT NOT NULL
            )"""
        )
        values = (self.sequence, _CHECKPOINT_SCHEMA, self.head, self.settings_sha, payload)
        checksum = digest(values)
        conn.execute(
            "INSERT INTO execution_checkpoints VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(seq) DO NOTHING",
            (*values, checksum),
        )
        row = conn.execute(
            "SELECT seq, schema_version, journal_sha, settings_sha, payload, sha "
            "FROM execution_checkpoints WHERE seq = ?",
            (self.sequence,),
        ).fetchone()
        if row != (*values, checksum):
            raise ExecutionJournalError("Existing checkpoint contradicts the current state.")
        return JournalCheckpoint(self.sequence, self.head, self.settings_sha, payload, checksum)

    @staticmethod
    def _checkpoint_table_exists(conn: sqlite3.Connection) -> bool:
        return (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' "
                "AND name = 'execution_checkpoints'"
            ).fetchone()
            is not None
        )

    def has_checkpoints(self) -> bool:
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN")
            self._header(conn)
            return (
                self._checkpoint_table_exists(conn)
                and conn.execute("SELECT 1 FROM execution_checkpoints LIMIT 1").fetchone()
                is not None
            )

    def _read_checkpoint(
        self, conn: sqlite3.Connection, row: tuple[object, ...], head_sequence: int
    ) -> tuple[JournalCheckpoint, ExecutionEvent]:
        seq, schema, journal_sha, settings_sha, payload, sha = row
        if (
            schema != _CHECKPOINT_SCHEMA
            or not isinstance(seq, int)
            or not 1 <= seq <= head_sequence
            or not isinstance(journal_sha, str)
            or not isinstance(settings_sha, str)
            or settings_sha != self.settings_sha
            or not isinstance(payload, str)
            or not isinstance(sha, str)
            or sha != digest(row[:-1])
        ):
            raise ExecutionJournalError("Checkpoint schema, binding or checksum is invalid.")
        anchor = conn.execute(
            "SELECT seq, event_id, previous_sha, command, evidence, event_sha "
            "FROM execution_events WHERE seq = ?",
            (seq,),
        ).fetchone()
        if anchor is None or anchor[5] != journal_sha:
            raise ExecutionJournalError("Checkpoint is missing its journal anchor.")
        event = ExecutionEvent(*anchor)
        event.verify()
        return JournalCheckpoint(seq, journal_sha, settings_sha, payload, sha), event

    def checkpoints(
        self, *, latest_only: bool = False
    ) -> Generator[tuple[JournalCheckpoint, ExecutionEvent], None, None]:
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN")
            head_sequence, _ = self._header(conn)
            if self._checkpoint_table_exists(conn):
                ordering = " ORDER BY seq DESC LIMIT 1" if latest_only else " ORDER BY seq"
                rows = conn.execute(
                    "SELECT seq, schema_version, journal_sha, settings_sha, payload, sha "
                    "FROM execution_checkpoints" + ordering
                )
                for row in rows:
                    yield self._read_checkpoint(conn, row, head_sequence)

    def latest_checkpoint(self) -> tuple[JournalCheckpoint, ExecutionEvent] | None:
        with closing(self.checkpoints(latest_only=True)) as checkpoints:
            return next(checkpoints, None)
