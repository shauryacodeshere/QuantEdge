"""Transactional operational SQLite database for ingestion plans, jobs, and quota state.

Architectural Note (Phase 1C.2):
- Stored separately from the warehouse's analytical `catalog.sqlite` so high-frequency
  rate-limit slot reservations, worker leases, and retry scheduling never contend with
  multi-partition Parquet staging/commit locks, and so `storage` stays 100% independent of
  ingestion/provider abstractions.
- Assumes local POSIX filesystem (WAL + `BEGIN IMMEDIATE` + optional advisory lock).
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path

from quantedge.core.readonly_sqlite import read_sqlite
from quantedge.ingestion.exceptions import IngestionError

SUPPORTED_OPS_SCHEMA_VERSIONS = frozenset({"1.0.0", "1.1.0"})


class OperationalStoreError(IngestionError):
    """Raised on operational ingestion SQLite schema, transaction, or lease failure."""


_OPS_DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS ops_schema_meta (
        schema_version TEXT PRIMARY KEY,
        applied_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ingestion_plans (
        plan_id TEXT PRIMARY KEY,
        dataset_id TEXT NOT NULL,
        dataset_version TEXT NOT NULL,
        provider TEXT NOT NULL,
        timeframe TEXT NOT NULL,
        start_time_utc TEXT NOT NULL,
        end_time_utc TEXT NOT NULL,
        effective_end_time_utc TEXT NOT NULL,
        max_window_days INTEGER NOT NULL CHECK(max_window_days >= 1),
        job_count INTEGER NOT NULL CHECK(job_count >= 1),
        spec_json TEXT NOT NULL,
        created_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ingestion_jobs (
        job_id TEXT PRIMARY KEY,
        plan_id TEXT NOT NULL,
        dedupe_key TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        dataset_version TEXT NOT NULL,
        provider TEXT NOT NULL,
        instrument_id TEXT NOT NULL,
        provider_symbol TEXT NOT NULL,
        timeframe TEXT NOT NULL,
        start_time_utc TEXT NOT NULL,
        end_time_utc TEXT NOT NULL,
        provider_range_from_epoch INTEGER NOT NULL,
        provider_range_to_epoch INTEGER NOT NULL,
        status TEXT NOT NULL CHECK(status IN (
            'PENDING',
            'RUNNING',
            'RETRY_SCHEDULED',
            'COMPLETED',
            'PARTIAL_OR_QUALITY_BLOCKED',
            'NO_DATA',
            'PERMANENTLY_FAILED',
            'AUTH_BLOCKED',
            'CANCELLED'
        )),
        attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count >= 0),
        max_attempts INTEGER NOT NULL CHECK(max_attempts >= 1),
        created_at_utc TEXT NOT NULL,
        started_at_utc TEXT,
        completed_at_utc TEXT,
        updated_at_utc TEXT NOT NULL,
        next_retry_at_utc TEXT,
        lease_owner TEXT,
        lease_expires_at_utc TEXT,
        lease_token INTEGER NOT NULL DEFAULT 0 CHECK(lease_token >= 0),
        failure_category TEXT,
        failure_detail TEXT,
        provenance_json TEXT,
        returned_rows INTEGER NOT NULL DEFAULT 0 CHECK(returned_rows >= 0),
        published_rows INTEGER NOT NULL DEFAULT 0 CHECK(published_rows >= 0),
        rejected_rows INTEGER NOT NULL DEFAULT 0 CHECK(rejected_rows >= 0),
        quarantined_rows INTEGER NOT NULL DEFAULT 0 CHECK(quarantined_rows >= 0),
        returned_min_open_utc TEXT,
        returned_max_close_utc TEXT,
        published_min_open_utc TEXT,
        published_max_close_utc TEXT,
        bronze_artifact_id TEXT,
        warehouse_batch_id TEXT,
        quarantine_id TEXT,
        validation_summary_json TEXT,
        FOREIGN KEY (plan_id) REFERENCES ingestion_plans(plan_id)
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_active_dedupe
    ON ingestion_jobs (dedupe_key)
    WHERE status != 'CANCELLED'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_jobs_claimable
    ON ingestion_jobs (status, next_retry_at_utc, created_at_utc, job_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_jobs_plan
    ON ingestion_jobs (plan_id, status)
    """,
    """
    CREATE TABLE IF NOT EXISTS ingestion_job_attempts (
        attempt_id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL,
        attempt_number INTEGER NOT NULL CHECK(attempt_number >= 1),
        worker_id TEXT NOT NULL,
        started_at_utc TEXT NOT NULL,
        finished_at_utc TEXT,
        lease_token INTEGER NOT NULL DEFAULT 0 CHECK(lease_token >= 0),
        outcome TEXT NOT NULL,
        http_attempts_used INTEGER NOT NULL DEFAULT 0 CHECK(http_attempts_used >= 0),
        failure_category TEXT,
        failure_detail TEXT,
        FOREIGN KEY (job_id) REFERENCES ingestion_jobs(job_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS rate_limit_reservations (
        reservation_id TEXT PRIMARY KEY,
        provider TEXT NOT NULL,
        plan TEXT NOT NULL,
        reserved_effective_us INTEGER NOT NULL,
        wall_clock_us INTEGER NOT NULL,
        outcome TEXT NOT NULL CHECK(outcome IN (
            'RESERVED_INFLIGHT',
            'CONFIRMED_RESPONSE',
            'AMBIGUOUS_NETWORK_ERROR',
            'CANCELLED_BEFORE_SEND'
        )),
        http_status INTEGER,
        note TEXT NOT NULL DEFAULT '',
        created_at_utc TEXT NOT NULL,
        finalized_at_utc TEXT
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rl_provider_window
    ON rate_limit_reservations (provider, reserved_effective_us, outcome)
    """,
    """
    CREATE TABLE IF NOT EXISTS rate_limit_blocks (
        provider TEXT PRIMARY KEY,
        blocked_until_us INTEGER NOT NULL,
        reason TEXT NOT NULL DEFAULT '',
        updated_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS clock_watermark (
        provider TEXT PRIMARY KEY,
        max_observed_wall_us INTEGER NOT NULL,
        rollback_count INTEGER NOT NULL DEFAULT 0,
        last_rollback_at_utc TEXT
    )
    """,
)


class IngestionOpsReader:
    """Read plans and jobs without creating or migrating the operational store."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path

    @contextmanager
    def read_conn(self) -> Iterator[sqlite3.Connection]:
        with read_sqlite(
            self._db_path,
            version_query="SELECT schema_version FROM ops_schema_meta "
            "ORDER BY applied_at_utc DESC, schema_version DESC LIMIT 1",
            versions=SUPPORTED_OPS_SCHEMA_VERSIONS,
        ) as conn:
            yield conn

    @property
    def db_path(self) -> Path:
        """Return operational SQLite database path."""
        return self._db_path


class IngestionOpsDatabase(IngestionOpsReader):
    """Shared connection, WAL, transaction, and schema-version manager for `ingestion_ops`."""

    def __init__(
        self,
        db_path: Path,
        *,
        expected_schema_version: str = "1.1.0",
        wal_mode: bool = True,
        busy_timeout_ms: int = 5_000,
    ) -> None:
        self._db_path = db_path
        self._expected_schema_version = expected_schema_version
        self._wal_mode = wal_mode
        self._busy_timeout_ms = busy_timeout_ms
        self._initialized = False

    def connect(self) -> sqlite3.Connection:
        """Open a configured SQLite connection with foreign keys and busy timeout enabled."""
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            self._db_path,
            timeout=self._busy_timeout_ms / 1000.0,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute(f"PRAGMA busy_timeout = {int(self._busy_timeout_ms)}")
            if self._wal_mode:
                conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = FULL")
        except sqlite3.Error as exc:
            conn.close()
            raise OperationalStoreError(f"Failed configuring ops SQLite pragmas: {exc}") from exc
        return conn

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        """Execute an atomic `BEGIN IMMEDIATE` SQLite write transaction."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception as exc:
            with suppress(sqlite3.Error):
                conn.execute("ROLLBACK")
            if isinstance(exc, IngestionError):
                raise
            raise OperationalStoreError(f"Operational SQLite transaction failed: {exc}") from exc
        finally:
            conn.close()

    @contextmanager
    def read_conn(self) -> Iterator[sqlite3.Connection]:
        """Open a short-lived read-only query connection."""
        conn = self.connect()
        try:
            yield conn
        finally:
            conn.close()

    def initialize(self) -> str:
        """Create schema tables if absent and validate compatibility without losing data."""
        with self.write_tx() as conn:
            for ddl in _OPS_DDL_STATEMENTS:
                conn.execute(ddl)
            rows = conn.execute(
                "SELECT schema_version FROM ops_schema_meta ORDER BY applied_at_utc, schema_version"
            ).fetchall()
            if not rows:
                conn.execute(
                    "INSERT INTO ops_schema_meta (schema_version, applied_at_utc) VALUES (?, ?)",
                    (self._expected_schema_version, datetime.now(UTC).isoformat()),
                )
                active = self._expected_schema_version
            else:
                active = str(rows[-1]["schema_version"])
                if active not in SUPPORTED_OPS_SCHEMA_VERSIONS:
                    raise OperationalStoreError(
                        f"Unsupported ingestion ops schema version {active!r} in {self._db_path}."
                    )
                if active == "1.0.0" and self._expected_schema_version == "1.1.0":
                    job_cols = {
                        str(r["name"])
                        for r in conn.execute("PRAGMA table_info(ingestion_jobs)").fetchall()
                    }
                    if "lease_token" not in job_cols:
                        conn.execute(
                            "ALTER TABLE ingestion_jobs "
                            "ADD COLUMN lease_token INTEGER NOT NULL DEFAULT 0"
                        )
                    att_cols = {
                        str(r["name"])
                        for r in conn.execute(
                            "PRAGMA table_info(ingestion_job_attempts)"
                        ).fetchall()
                    }
                    if "lease_token" not in att_cols:
                        conn.execute(
                            "ALTER TABLE ingestion_job_attempts "
                            "ADD COLUMN lease_token INTEGER NOT NULL DEFAULT 0"
                        )
                    conn.execute(
                        "INSERT INTO ops_schema_meta (schema_version, applied_at_utc) "
                        "VALUES (?, ?)",
                        ("1.1.0", datetime.now(UTC).isoformat()),
                    )
                    active = "1.1.0"
                elif active != self._expected_schema_version:
                    raise OperationalStoreError(
                        f"Ops schema mismatch: DB has {active!r}, expected "
                        f"{self._expected_schema_version!r}."
                    )
        self._initialized = True
        return active

    def ensure_initialized(self) -> None:
        """Initialize the schema lazily on first use."""
        if not self._initialized:
            self.initialize()

    def schema_version(self) -> str:
        """Return active operational SQLite schema version."""
        self.ensure_initialized()
        with self.read_conn() as conn:
            row = conn.execute(
                "SELECT schema_version FROM ops_schema_meta ORDER BY applied_at_utc DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise OperationalStoreError("ops_schema_meta is missing schema_version.")
            return str(row["schema_version"])
