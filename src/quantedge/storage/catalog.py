"""Transactional SQLite operational metadata catalog for the QuantEdge warehouse.

Concurrency & Durability Notes:
- Uses stdlib `sqlite3` with `PRAGMA foreign_keys = ON`, configurable `WAL` journal mode,
  `PRAGMA synchronous = FULL`, and `BEGIN IMMEDIATE` write transactions.
- Enforces a single-writer policy across local processes via an advisory POSIX `flock`
  lock file (`<catalog_path>.catalog.lock`) for mutating publication, sealing, quarantine,
  and recovery operations.
- Local-host POSIX assumption: `fcntl.flock` and WAL shared memory require local disks
  (not NFS/CIFS network mounts).
- Stores ONLY dataset lifecycle, batch, partition, file-manifest, instrument-index, and
  quarantine metadata; individual OHLCV candle rows are never stored in SQLite.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantedge.core.readonly_sqlite import read_sqlite
from quantedge.market_data import AdjustmentStatus, Timeframe
from quantedge.storage.contracts import (
    SUPPORTED_CATALOG_SCHEMA_VERSIONS,
    BronzeArtifactRecord,
    DatasetHealthState,
    DatasetIdentity,
    DatasetLifecycleState,
    DatasetSnapshot,
    FileManifest,
    GovernanceStatus,
    PartitionKey,
    PublicationBatchRecord,
    PublicationState,
    QuarantineRecord,
    WarehouseConfig,
    WarehouseLayer,
)
from quantedge.storage.exceptions import CatalogError, WarehouseConflictError

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]


_DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS catalog_schema_meta (
        schema_version TEXT PRIMARY KEY,
        applied_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS datasets (
        dataset_id TEXT NOT NULL,
        dataset_version TEXT NOT NULL,
        layer TEXT NOT NULL,
        source TEXT NOT NULL,
        adjustment_status TEXT NOT NULL,
        candle_schema_version TEXT NOT NULL,
        parent_version TEXT,
        inherits_parent_records INTEGER NOT NULL DEFAULT 0 CHECK(inherits_parent_records = 0),
        instrument_buckets INTEGER NOT NULL CHECK(instrument_buckets >= 1),
        daily_buckets INTEGER NOT NULL CHECK(daily_buckets >= 1),
        lifecycle_state TEXT NOT NULL DEFAULT 'BUILDING'
            CHECK(lifecycle_state IN ('BUILDING', 'SEALED')),
        health_state TEXT NOT NULL DEFAULT 'HEALTHY'
            CHECK(health_state IN ('HEALTHY', 'CORRUPTED')),
        manifest_count INTEGER NOT NULL DEFAULT 0 CHECK(manifest_count >= 0),
        snapshot_digest TEXT,
        governance_json TEXT NOT NULL,
        created_at_utc TEXT NOT NULL,
        sealed_at_utc TEXT,
        PRIMARY KEY (dataset_id, dataset_version)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS partitions (
        partition_key TEXT PRIMARY KEY,
        dataset_id TEXT NOT NULL,
        dataset_version TEXT NOT NULL,
        layer TEXT NOT NULL,
        timeframe TEXT NOT NULL,
        adjustment_status TEXT NOT NULL,
        period TEXT NOT NULL,
        bucket_id INTEGER NOT NULL,
        FOREIGN KEY (dataset_id, dataset_version)
            REFERENCES datasets(dataset_id, dataset_version)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bronze_artifacts (
        artifact_id TEXT PRIMARY KEY,
        request_key TEXT NOT NULL,
        provider TEXT NOT NULL,
        source_endpoint TEXT NOT NULL,
        request_id TEXT NOT NULL,
        provider_symbol TEXT NOT NULL,
        timeframe TEXT NOT NULL,
        period TEXT NOT NULL,
        range_from_utc TEXT NOT NULL,
        range_to_utc TEXT NOT NULL,
        raw_row_count INTEGER NOT NULL CHECK(raw_row_count >= 0),
        http_status INTEGER NOT NULL CHECK(http_status >= 100 AND http_status <= 599),
        received_at_utc TEXT NOT NULL,
        retrieved_at_utc TEXT NOT NULL,
        schema_version TEXT NOT NULL,
        adapter_version TEXT NOT NULL,
        relative_path TEXT NOT NULL UNIQUE,
        payload_sha256 TEXT NOT NULL,
        byte_size INTEGER NOT NULL CHECK(byte_size >= 1),
        is_synthetic_or_mocked INTEGER NOT NULL CHECK(is_synthetic_or_mocked IN (0, 1)),
        created_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_bronze_key_hash
    ON bronze_artifacts (request_key, payload_sha256)
    """,
    """
    CREATE TABLE IF NOT EXISTS publication_batches (
        batch_id TEXT PRIMARY KEY,
        dataset_id TEXT NOT NULL,
        dataset_version TEXT NOT NULL,
        write_idempotency_key TEXT,
        batch_content_digest TEXT NOT NULL,
        expected_file_count INTEGER NOT NULL CHECK(expected_file_count >= 1),
        bronze_artifact_id TEXT,
        status TEXT NOT NULL CHECK(status IN ('STAGING', 'COMMITTED', 'ABANDONED')),
        created_at_utc TEXT NOT NULL,
        committed_at_utc TEXT,
        FOREIGN KEY (dataset_id, dataset_version)
            REFERENCES datasets(dataset_id, dataset_version),
        FOREIGN KEY (bronze_artifact_id) REFERENCES bronze_artifacts(artifact_id)
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_batches_idempotency
    ON publication_batches (dataset_id, dataset_version, write_idempotency_key)
    WHERE write_idempotency_key IS NOT NULL AND status = 'COMMITTED'
    """,
    """
    CREATE TABLE IF NOT EXISTS file_manifests (
        file_id TEXT PRIMARY KEY,
        batch_id TEXT,
        dataset_id TEXT NOT NULL,
        dataset_version TEXT NOT NULL,
        partition_key TEXT NOT NULL,
        layer TEXT NOT NULL,
        relative_path TEXT NOT NULL UNIQUE,
        staging_relative_path TEXT,
        timeframe TEXT NOT NULL,
        source TEXT NOT NULL,
        adjustment_status TEXT NOT NULL,
        candle_schema_version TEXT NOT NULL,
        row_count INTEGER NOT NULL CHECK(row_count >= 1),
        min_bar_open_utc TEXT NOT NULL,
        max_bar_open_utc TEXT NOT NULL,
        min_bar_close_utc TEXT NOT NULL,
        max_bar_close_utc TEXT NOT NULL,
        file_size_bytes INTEGER NOT NULL CHECK(file_size_bytes >= 1),
        sha256_checksum TEXT NOT NULL,
        content_digest TEXT NOT NULL,
        write_idempotency_key TEXT,
        validation_provenance TEXT NOT NULL,
        transformation_provenance TEXT NOT NULL,
        publication_state TEXT NOT NULL
            CHECK(publication_state IN ('STAGING', 'COMMITTED', 'ABANDONED', 'QUARANTINED')),
        created_at_utc TEXT NOT NULL,
        published_at_utc TEXT,
        FOREIGN KEY (partition_key) REFERENCES partitions(partition_key),
        FOREIGN KEY (batch_id) REFERENCES publication_batches(batch_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_manifests_query
    ON file_manifests (dataset_id, dataset_version, publication_state, timeframe, adjustment_status)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_manifests_partition
    ON file_manifests (partition_key, publication_state)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_manifests_batch
    ON file_manifests (batch_id, publication_state)
    """,
    """
    CREATE TABLE IF NOT EXISTS file_instruments (
        file_id TEXT NOT NULL,
        instrument_id TEXT NOT NULL,
        row_count INTEGER NOT NULL CHECK(row_count >= 1),
        min_bar_open_utc TEXT NOT NULL,
        max_bar_open_utc TEXT NOT NULL,
        PRIMARY KEY (file_id, instrument_id),
        FOREIGN KEY (file_id) REFERENCES file_manifests(file_id) ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_file_instruments_inst
    ON file_instruments (instrument_id, file_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS quarantine_events (
        quarantine_id TEXT PRIMARY KEY,
        dataset_id TEXT NOT NULL,
        dataset_version TEXT NOT NULL,
        source TEXT NOT NULL,
        timeframe TEXT,
        relative_path TEXT NOT NULL UNIQUE,
        row_count INTEGER NOT NULL CHECK(row_count >= 1),
        rejected_rows INTEGER NOT NULL CHECK(rejected_rows >= 0),
        quarantined_rows INTEGER NOT NULL CHECK(quarantined_rows >= 0),
        issue_counts_json TEXT NOT NULL,
        sha256_checksum TEXT NOT NULL,
        write_idempotency_key TEXT,
        created_at_utc TEXT NOT NULL
    )
    """,
)


def _row_to_manifest(row: sqlite3.Row) -> FileManifest:
    return FileManifest(
        file_id=str(row["file_id"]),
        batch_id=str(row["batch_id"]) if row["batch_id"] is not None else None,
        dataset_id=str(row["dataset_id"]),
        dataset_version=str(row["dataset_version"]),
        partition_key=str(row["partition_key"]),
        layer=WarehouseLayer(str(row["layer"])),
        relative_path=str(row["relative_path"]),
        staging_relative_path=(
            str(row["staging_relative_path"]) if row["staging_relative_path"] is not None else None
        ),
        timeframe=Timeframe(str(row["timeframe"])),
        source=str(row["source"]),
        adjustment_status=AdjustmentStatus(str(row["adjustment_status"])),
        candle_schema_version=str(row["candle_schema_version"]),
        row_count=int(row["row_count"]),
        min_bar_open_utc=datetime.fromisoformat(str(row["min_bar_open_utc"])),
        max_bar_open_utc=datetime.fromisoformat(str(row["max_bar_open_utc"])),
        min_bar_close_utc=datetime.fromisoformat(str(row["min_bar_close_utc"])),
        max_bar_close_utc=datetime.fromisoformat(str(row["max_bar_close_utc"])),
        file_size_bytes=int(row["file_size_bytes"]),
        sha256_checksum=str(row["sha256_checksum"]),
        content_digest=str(row["content_digest"]),
        write_idempotency_key=(
            str(row["write_idempotency_key"]) if row["write_idempotency_key"] is not None else None
        ),
        validation_provenance=str(row["validation_provenance"]),
        transformation_provenance=str(row["transformation_provenance"]),
        publication_state=PublicationState(str(row["publication_state"])),
        created_at_utc=datetime.fromisoformat(str(row["created_at_utc"])),
        published_at_utc=(
            datetime.fromisoformat(str(row["published_at_utc"]))
            if row["published_at_utc"] is not None
            else None
        ),
    )


def _row_to_bronze_artifact(row: sqlite3.Row) -> BronzeArtifactRecord:
    return BronzeArtifactRecord(
        artifact_id=str(row["artifact_id"]),
        request_key=str(row["request_key"]),
        provider=str(row["provider"]),
        source_endpoint=str(row["source_endpoint"]),
        request_id=str(row["request_id"]),
        provider_symbol=str(row["provider_symbol"]),
        timeframe=Timeframe(str(row["timeframe"])),
        period=str(row["period"]),
        range_from_utc=datetime.fromisoformat(str(row["range_from_utc"])),
        range_to_utc=datetime.fromisoformat(str(row["range_to_utc"])),
        raw_row_count=int(row["raw_row_count"]),
        http_status=int(row["http_status"]),
        received_at_utc=datetime.fromisoformat(str(row["received_at_utc"])),
        retrieved_at_utc=datetime.fromisoformat(str(row["retrieved_at_utc"])),
        schema_version=str(row["schema_version"]),
        adapter_version=str(row["adapter_version"]),
        relative_path=str(row["relative_path"]),
        payload_sha256=str(row["payload_sha256"]),
        byte_size=int(row["byte_size"]),
        is_synthetic_or_mocked=bool(row["is_synthetic_or_mocked"]),
        created_at_utc=datetime.fromisoformat(str(row["created_at_utc"])),
    )


def _row_to_batch(row: sqlite3.Row) -> PublicationBatchRecord:
    keys = row.keys()
    bronze_id = (
        str(row["bronze_artifact_id"])
        if "bronze_artifact_id" in keys and row["bronze_artifact_id"] is not None
        else None
    )
    return PublicationBatchRecord(
        batch_id=str(row["batch_id"]),
        dataset_id=str(row["dataset_id"]),
        dataset_version=str(row["dataset_version"]),
        write_idempotency_key=(
            str(row["write_idempotency_key"]) if row["write_idempotency_key"] is not None else None
        ),
        batch_content_digest=str(row["batch_content_digest"]),
        expected_file_count=int(row["expected_file_count"]),
        bronze_artifact_id=bronze_id,
        status=PublicationState(str(row["status"])),
        created_at_utc=datetime.fromisoformat(str(row["created_at_utc"])),
        committed_at_utc=(
            datetime.fromisoformat(str(row["committed_at_utc"]))
            if row["committed_at_utc"] is not None
            else None
        ),
    )


def _row_to_dataset_snapshot(row: sqlite3.Row) -> DatasetSnapshot:
    return DatasetSnapshot(
        dataset_id=str(row["dataset_id"]),
        dataset_version=str(row["dataset_version"]),
        layer=WarehouseLayer(str(row["layer"])),
        source=str(row["source"]),
        adjustment_status=AdjustmentStatus(str(row["adjustment_status"])),
        candle_schema_version=str(row["candle_schema_version"]),
        parent_version=(str(row["parent_version"]) if row["parent_version"] is not None else None),
        inherits_parent_records=bool(row["inherits_parent_records"]),
        instrument_buckets=int(row["instrument_buckets"]),
        daily_buckets=int(row["daily_buckets"]),
        lifecycle_state=DatasetLifecycleState(str(row["lifecycle_state"])),
        health_state=DatasetHealthState(str(row["health_state"])),
        manifest_count=int(row["manifest_count"]),
        snapshot_digest=(
            str(row["snapshot_digest"]) if row["snapshot_digest"] is not None else None
        ),
        created_at_utc=datetime.fromisoformat(str(row["created_at_utc"])),
        sealed_at_utc=(
            datetime.fromisoformat(str(row["sealed_at_utc"]))
            if row["sealed_at_utc"] is not None
            else None
        ),
    )


class WarehouseCatalogReader:
    """Read existing catalog records without acquiring a writer lock."""

    def __init__(self, config: WarehouseConfig) -> None:
        self._config = config
        self._db_path = config.catalog_path

    def _ensure_initialized(self) -> None:
        """Readers validate the existing schema on connection."""

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        with read_sqlite(
            self._db_path,
            version_query="SELECT schema_version FROM catalog_schema_meta "
            "ORDER BY applied_at_utc DESC LIMIT 1",
            versions={self._config.catalog_schema_version},
        ) as conn:
            yield conn

    @property
    def db_path(self) -> Path:
        """Return SQLite catalog path."""
        return self._db_path

    def schema_version(self) -> str:
        """Return active catalog schema version stored in SQLite."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT schema_version FROM catalog_schema_meta "
                "ORDER BY applied_at_utc DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise CatalogError("Catalog metadata table is missing schema_version.")
            return str(row["schema_version"])

    def get_dataset_snapshot(self, dataset_id: str, dataset_version: str) -> DatasetSnapshot | None:
        """Return `DatasetSnapshot` metadata for `(dataset_id, dataset_version)` or `None`."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM datasets WHERE dataset_id = ? AND dataset_version = ?",
                (dataset_id, dataset_version),
            ).fetchone()
            return _row_to_dataset_snapshot(row) if row is not None else None

    def list_dataset_snapshots(self, *, limit: int = -1, offset: int = 0) -> list[DatasetSnapshot]:
        """List all registered dataset versions."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM datasets ORDER BY dataset_id, created_at_utc, dataset_version "
                "LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
            return [_row_to_dataset_snapshot(row) for row in rows]

    def get_dataset_governance(
        self, dataset_id: str, dataset_version: str
    ) -> GovernanceStatus | None:
        """Load persisted `GovernanceStatus` for `(dataset_id, dataset_version)` if present."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT governance_json FROM datasets WHERE dataset_id = ? AND dataset_version = ?",
                (dataset_id, dataset_version),
            ).fetchone()
        if row is None:
            return None
        return GovernanceStatus.model_validate_json(str(row["governance_json"]))

    def list_staging_batches(
        self,
        *,
        dataset_id: str | None = None,
        dataset_version: str | None = None,
    ) -> list[PublicationBatchRecord]:
        """Return unfinished `STAGING` batches (optionally filtered by dataset/version)."""
        self._ensure_initialized()
        sql = (
            "SELECT * FROM publication_batches "
            "WHERE status = 'STAGING' "
            "AND (? IS NULL OR dataset_id = ?) "
            "AND (? IS NULL OR dataset_version = ?) "
            "ORDER BY created_at_utc, batch_id"
        )
        params: list[Any] = [dataset_id, dataset_id, dataset_version, dataset_version]
        with self._read_conn() as conn:
            rows = conn.execute(sql, params).fetchall()
            return [_row_to_batch(row) for row in rows]

    def list_manifests(
        self,
        *,
        dataset_id: str | None = None,
        dataset_version: str | None = None,
        publication_states: Sequence[PublicationState] | None = None,
        partition_key: str | None = None,
        batch_id: str | None = None,
        limit: int = -1,
        offset: int = 0,
    ) -> list[FileManifest]:
        """List file manifests matching optional exact metadata filters."""
        self._ensure_initialized()
        states_json = (
            json.dumps([state.value for state in publication_states])
            if publication_states
            else None
        )
        sql = (
            "SELECT * FROM file_manifests "
            "WHERE (? IS NULL OR dataset_id = ?) "
            "AND (? IS NULL OR dataset_version = ?) "
            "AND (? IS NULL OR partition_key = ?) "
            "AND (? IS NULL OR batch_id = ?) "
            "AND (? IS NULL OR publication_state IN (SELECT value FROM json_each(?))) "
            "ORDER BY created_at_utc, relative_path LIMIT ? OFFSET ?"
        )
        params: list[Any] = [
            dataset_id,
            dataset_id,
            dataset_version,
            dataset_version,
            partition_key,
            partition_key,
            batch_id,
            batch_id,
            states_json,
            states_json,
            limit,
            offset,
        ]
        with self._read_conn() as conn:
            rows = conn.execute(sql, params).fetchall()
            return [_row_to_manifest(row) for row in rows]

    def list_committed_for_query(
        self,
        *,
        dataset_id: str,
        dataset_version: str,
        timeframe: Timeframe,
        adjustment_status: AdjustmentStatus | None = None,
        source: str | None = None,
        instrument_ids: Sequence[str] | None = None,
        start_time_utc: datetime | None = None,
        end_time_utc: datetime | None = None,
        time_bound_column: str = "bar_close_time",
        limit: int = -1,
    ) -> list[FileManifest]:
        """Select committed Parquet manifests pruned by dataset, timeframe, range, and symbols."""
        self._ensure_initialized()
        adj_val = adjustment_status.value if adjustment_status is not None else None
        inst_json = json.dumps(list(instrument_ids)) if instrument_ids is not None else None
        start_iso = start_time_utc.astimezone(UTC).isoformat() if start_time_utc else None
        end_iso = end_time_utc.astimezone(UTC).isoformat() if end_time_utc else None
        use_open = 1 if time_bound_column == "bar_open_time" else 0

        sql = (
            "SELECT DISTINCT fm.* FROM file_manifests fm "
            "LEFT JOIN file_instruments fi ON fi.file_id = fm.file_id "
            "WHERE fm.dataset_id = ? "
            "AND fm.dataset_version = ? "
            "AND fm.publication_state = 'COMMITTED' "
            "AND fm.timeframe = ? "
            "AND (? IS NULL OR fm.adjustment_status = ?) "
            "AND (? IS NULL OR fm.source = ?) "
            "AND (? IS NULL OR ("
            "  CASE WHEN ? = 1 THEN fm.max_bar_open_utc ELSE fm.max_bar_close_utc END >= ?"
            ")) "
            "AND (? IS NULL OR ("
            "  CASE WHEN ? = 1 THEN fm.min_bar_open_utc ELSE fm.min_bar_close_utc END <= ?"
            ")) "
            "AND (? IS NULL OR fi.instrument_id IN (SELECT value FROM json_each(?))) "
            "ORDER BY fm.min_bar_open_utc, fm.relative_path LIMIT ?"
        )
        params: list[Any] = [
            dataset_id,
            dataset_version,
            timeframe.value,
            adj_val,
            adj_val,
            source,
            source,
            start_iso,
            use_open,
            start_iso,
            end_iso,
            use_open,
            end_iso,
            inst_json,
            inst_json,
            limit,
        ]
        with self._read_conn() as conn:
            rows = conn.execute(sql, params).fetchall()
            return [_row_to_manifest(row) for row in rows]

    def list_quarantine_events(
        self,
        *,
        dataset_id: str | None = None,
        dataset_version: str | None = None,
        limit: int = -1,
        offset: int = 0,
    ) -> list[QuarantineRecord]:
        """List recorded quarantine events."""
        self._ensure_initialized()
        sql = (
            "SELECT * FROM quarantine_events "
            "WHERE (? IS NULL OR dataset_id = ?) "
            "AND (? IS NULL OR dataset_version = ?) "
            "ORDER BY created_at_utc, quarantine_id LIMIT ? OFFSET ?"
        )
        params: list[Any] = [
            dataset_id,
            dataset_id,
            dataset_version,
            dataset_version,
            limit,
            offset,
        ]
        with self._read_conn() as conn:
            rows = conn.execute(sql, params).fetchall()
            return [
                QuarantineRecord(
                    quarantine_id=str(r["quarantine_id"]),
                    dataset_id=str(r["dataset_id"]),
                    dataset_version=str(r["dataset_version"]),
                    source=str(r["source"]),
                    timeframe=str(r["timeframe"]) if r["timeframe"] is not None else None,
                    relative_path=str(r["relative_path"]),
                    row_count=int(r["row_count"]),
                    rejected_rows=int(r["rejected_rows"]),
                    quarantined_rows=int(r["quarantined_rows"]),
                    issue_counts=json.loads(str(r["issue_counts_json"])),
                    sha256_checksum=str(r["sha256_checksum"]),
                    write_idempotency_key=(
                        str(r["write_idempotency_key"])
                        if "write_idempotency_key" in set(r.keys())
                        and r["write_idempotency_key"] is not None
                        else None
                    ),
                    created_at_utc=datetime.fromisoformat(str(r["created_at_utc"])),
                )
                for r in rows
            ]


class WarehouseCatalog(WarehouseCatalogReader):
    """SQLite transactional catalog enforcing single-writer safety and schema versioning."""

    def __init__(self, config: WarehouseConfig) -> None:
        self._config = config
        self._db_path = config.catalog_path
        self._lock_path = self._db_path.with_name(f"{self._db_path.name}.catalog.lock")
        self._initialized = False

    def _connect(self) -> sqlite3.Connection:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            self._db_path,
            timeout=self._config.sqlite_busy_timeout_ms / 1000.0,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute(f"PRAGMA busy_timeout = {int(self._config.sqlite_busy_timeout_ms)}")
            if self._config.sqlite_wal_mode:
                conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = FULL")
        except sqlite3.Error as exc:
            conn.close()
            raise CatalogError(f"Failed configuring SQLite catalog pragmas: {exc}") from exc
        return conn

    @contextmanager
    def writer_lock(self, *, non_blocking: bool = False) -> Iterator[None]:
        """Acquire exclusive process-level single-writer lock around mutating flows."""
        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = self._lock_path.open("a+", encoding="utf-8")
        try:
            if fcntl is not None:
                flags = fcntl.LOCK_EX | (fcntl.LOCK_NB if non_blocking else 0)
                try:
                    fcntl.flock(handle.fileno(), flags)
                except BlockingIOError as exc:
                    raise CatalogError(
                        "Warehouse catalog single-writer lock is currently held by another writer."
                    ) from exc
            yield
        finally:
            try:
                if fcntl is not None:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                handle.close()

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception as exc:
            with suppress(sqlite3.Error):
                conn.execute("ROLLBACK")
            if isinstance(exc, CatalogError | WarehouseConflictError):
                raise
            raise CatalogError(f"Catalog transaction failed: {exc}") from exc
        finally:
            conn.close()

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def initialize(self) -> str:
        """Create schema tables if absent and migrate/verify compatible catalog schema version."""
        with self._write_tx() as conn:
            for ddl in _DDL_STATEMENTS:
                conn.execute(ddl)
            rows = conn.execute(
                "SELECT schema_version FROM catalog_schema_meta "
                "ORDER BY applied_at_utc, schema_version"
            ).fetchall()
            if not rows:
                now_iso = datetime.now(UTC).isoformat()
                conn.execute(
                    "INSERT INTO catalog_schema_meta "
                    "(schema_version, applied_at_utc) VALUES (?, ?)",
                    (self._config.catalog_schema_version, now_iso),
                )
                active_version = self._config.catalog_schema_version
            else:
                versions = [str(r["schema_version"]) for r in rows]
                active_version = versions[-1]
                if active_version not in SUPPORTED_CATALOG_SCHEMA_VERSIONS:
                    raise CatalogError(
                        f"Unsupported catalog schema version {active_version!r} in {self._db_path}."
                    )
                if active_version == "1.1.0" and self._config.catalog_schema_version == "1.2.0":
                    cols = {
                        str(info["name"])
                        for info in conn.execute(
                            "PRAGMA table_info(publication_batches)"
                        ).fetchall()
                    }
                    if "bronze_artifact_id" not in cols:
                        conn.execute(
                            "ALTER TABLE publication_batches "
                            "ADD COLUMN bronze_artifact_id TEXT "
                            "REFERENCES bronze_artifacts(artifact_id)"
                        )
                    conn.execute(
                        "INSERT INTO catalog_schema_meta "
                        "(schema_version, applied_at_utc) VALUES (?, ?)",
                        ("1.2.0", datetime.now(UTC).isoformat()),
                    )
                    active_version = "1.2.0"
                elif active_version != self._config.catalog_schema_version:
                    raise CatalogError(
                        f"Catalog version mismatch: DB has {active_version!r}, config expects "
                        f"{self._config.catalog_schema_version!r}."
                    )
            q_cols = {
                str(info["name"])
                for info in conn.execute("PRAGMA table_info(quarantine_events)").fetchall()
            }
            if "write_idempotency_key" not in q_cols:
                conn.execute("ALTER TABLE quarantine_events ADD COLUMN write_idempotency_key TEXT")
        self._initialized = True
        return active_version

    def _ensure_initialized(self) -> None:
        if not self._initialized:
            self.initialize()

    def ensure_dataset_registered(
        self,
        *,
        dataset: DatasetIdentity,
        now_utc: datetime,
    ) -> DatasetSnapshot:
        """Register or verify a writable `BUILDING` dataset with matching config invariants."""
        self._ensure_initialized()
        gov_json = dataset.governance.model_dump_json()
        with self._write_tx() as conn:
            existing = conn.execute(
                "SELECT * FROM datasets WHERE dataset_id = ? AND dataset_version = ?",
                (dataset.dataset_id, dataset.dataset_version),
            ).fetchone()
            if existing is None:
                conn.execute(
                    """
                    INSERT INTO datasets (
                        dataset_id, dataset_version, layer, source, adjustment_status,
                        candle_schema_version, parent_version, inherits_parent_records,
                        instrument_buckets, daily_buckets, lifecycle_state, health_state,
                        manifest_count, snapshot_digest, governance_json, created_at_utc,
                        sealed_at_utc
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 'BUILDING', 'HEALTHY', 0, NULL, ?, ?, NULL
                    )
                    """,
                    (
                        dataset.dataset_id,
                        dataset.dataset_version,
                        dataset.layer.value,
                        dataset.source,
                        dataset.adjustment_status.value,
                        dataset.candle_schema_version,
                        dataset.parent_version,
                        self._config.instrument_buckets,
                        self._config.daily_buckets,
                        gov_json,
                        now_utc.astimezone(UTC).isoformat(),
                    ),
                )
            else:
                snap = _row_to_dataset_snapshot(existing)
                if snap.lifecycle_state == DatasetLifecycleState.SEALED:
                    raise WarehouseConflictError(
                        f"Dataset {dataset.dataset_id!r} version {dataset.dataset_version!r} is "
                        "SEALED and immutable. Create a new dataset_version for revisions."
                    )
                if snap.health_state == DatasetHealthState.CORRUPTED:
                    raise WarehouseConflictError(
                        f"Dataset {dataset.dataset_id!r} version {dataset.dataset_version!r} is "
                        "flagged CORRUPTED; resolve integrity anomalies before appending writes."
                    )
                if (
                    snap.layer != dataset.layer
                    or snap.source != dataset.source
                    or snap.adjustment_status != dataset.adjustment_status
                    or snap.candle_schema_version != dataset.candle_schema_version
                    or snap.parent_version != dataset.parent_version
                    or snap.instrument_buckets != self._config.instrument_buckets
                    or snap.daily_buckets != self._config.daily_buckets
                ):
                    raise WarehouseConflictError(
                        f"Dataset {dataset.dataset_id!r} version {dataset.dataset_version!r} "
                        "already exists with differing layer, source, adjustment, schema, "
                        "lineage, or bucket configuration. Publish a new dataset_version instead."
                    )
            row = conn.execute(
                "SELECT * FROM datasets WHERE dataset_id = ? AND dataset_version = ?",
                (dataset.dataset_id, dataset.dataset_version),
            ).fetchone()
            if row is None:
                raise CatalogError("Failed reading back registered dataset row.")
            return _row_to_dataset_snapshot(row)

    def ensure_partition(self, *, partition: PartitionKey) -> None:
        """Idempotently register a partition coordinate for an existing dataset."""
        self._ensure_initialized()
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO partitions (
                    partition_key, dataset_id, dataset_version, layer, timeframe,
                    adjustment_status, period, bucket_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    partition.canonical_key,
                    partition.dataset_id,
                    partition.dataset_version,
                    partition.layer.value,
                    partition.timeframe.value,
                    partition.adjustment_status.value,
                    partition.period,
                    partition.bucket_id,
                ),
            )

    def ensure_dataset_and_partition(
        self,
        *,
        dataset: DatasetIdentity,
        partition: PartitionKey,
        now_utc: datetime,
    ) -> DatasetSnapshot:
        """Register/verify dataset invariants and register partition key."""
        snap = self.ensure_dataset_registered(dataset=dataset, now_utc=now_utc)
        self.ensure_partition(partition=partition)
        return snap

    def set_dataset_health_state(
        self, dataset_id: str, dataset_version: str, health_state: DatasetHealthState
    ) -> None:
        """Update dataset integrity health flag."""
        self._ensure_initialized()
        with self._write_tx() as conn:
            conn.execute(
                """
                UPDATE datasets
                SET health_state = ?
                WHERE dataset_id = ? AND dataset_version = ?
                """,
                (health_state.value, dataset_id, dataset_version),
            )

    def seal_dataset_record(
        self,
        *,
        dataset_id: str,
        dataset_version: str,
        manifest_count: int,
        snapshot_digest: str,
        sealed_at_utc: datetime,
    ) -> DatasetSnapshot:
        """Transition a `BUILDING` dataset version to immutable `SEALED` state."""
        self._ensure_initialized()
        sealed_iso = sealed_at_utc.astimezone(UTC).isoformat()
        with self._write_tx() as conn:
            cursor = conn.execute(
                """
                UPDATE datasets
                SET lifecycle_state = 'SEALED',
                    health_state = 'HEALTHY',
                    manifest_count = ?,
                    snapshot_digest = ?,
                    sealed_at_utc = ?
                WHERE dataset_id = ?
                  AND dataset_version = ?
                  AND lifecycle_state = 'BUILDING'
                """,
                (manifest_count, snapshot_digest, sealed_iso, dataset_id, dataset_version),
            )
            if cursor.rowcount != 1:
                raise CatalogError(
                    f"Cannot seal {dataset_id!r} version {dataset_version!r}: "
                    "not in BUILDING state."
                )
            row = conn.execute(
                "SELECT * FROM datasets WHERE dataset_id = ? AND dataset_version = ?",
                (dataset_id, dataset_version),
            ).fetchone()
            if row is None:
                raise CatalogError("Sealed dataset missing after update.")
            return _row_to_dataset_snapshot(row)

    def find_committed_batch_by_idempotency_key(
        self,
        *,
        dataset_id: str,
        dataset_version: str,
        write_idempotency_key: str,
    ) -> PublicationBatchRecord | None:
        """Look up a committed batch matching `write_idempotency_key`."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            row = conn.execute(
                """
                SELECT * FROM publication_batches
                WHERE dataset_id = ?
                  AND dataset_version = ?
                  AND write_idempotency_key = ?
                  AND status = 'COMMITTED'
                LIMIT 1
                """,
                (dataset_id, dataset_version, write_idempotency_key),
            ).fetchone()
            return _row_to_batch(row) if row is not None else None

    def register_staging_batch(self, batch: PublicationBatchRecord) -> None:
        """Insert a `STAGING` multi-partition publication batch header."""
        if batch.status != PublicationState.STAGING:
            raise CatalogError("register_staging_batch requires PublicationState.STAGING.")
        self._ensure_initialized()
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO publication_batches (
                    batch_id, dataset_id, dataset_version, write_idempotency_key,
                    batch_content_digest, expected_file_count, bronze_artifact_id,
                    status, created_at_utc, committed_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'STAGING', ?, NULL)
                """,
                (
                    batch.batch_id,
                    batch.dataset_id,
                    batch.dataset_version,
                    batch.write_idempotency_key,
                    batch.batch_content_digest,
                    batch.expected_file_count,
                    batch.bronze_artifact_id,
                    batch.created_at_utc.isoformat(),
                ),
            )

    def register_staging_manifest(self, manifest: FileManifest) -> None:
        """Insert a `STAGING` manifest record prior to final file move/commit."""
        if manifest.publication_state != PublicationState.STAGING:
            raise CatalogError("register_staging_manifest requires PublicationState.STAGING.")
        self._ensure_initialized()
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO file_manifests (
                    file_id, batch_id, dataset_id, dataset_version, partition_key, layer,
                    relative_path, staging_relative_path, timeframe, source,
                    adjustment_status, candle_schema_version, row_count,
                    min_bar_open_utc, max_bar_open_utc, min_bar_close_utc, max_bar_close_utc,
                    file_size_bytes, sha256_checksum, content_digest, write_idempotency_key,
                    validation_provenance, transformation_provenance,
                    publication_state, created_at_utc, published_at_utc
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    manifest.file_id,
                    manifest.batch_id,
                    manifest.dataset_id,
                    manifest.dataset_version,
                    manifest.partition_key,
                    manifest.layer.value,
                    manifest.relative_path,
                    manifest.staging_relative_path,
                    manifest.timeframe.value,
                    manifest.source,
                    manifest.adjustment_status.value,
                    manifest.candle_schema_version,
                    manifest.row_count,
                    manifest.min_bar_open_utc.isoformat(),
                    manifest.max_bar_open_utc.isoformat(),
                    manifest.min_bar_close_utc.isoformat(),
                    manifest.max_bar_close_utc.isoformat(),
                    manifest.file_size_bytes,
                    manifest.sha256_checksum,
                    manifest.content_digest,
                    manifest.write_idempotency_key,
                    manifest.validation_provenance,
                    manifest.transformation_provenance,
                    manifest.publication_state.value,
                    manifest.created_at_utc.isoformat(),
                    None,
                ),
            )

    def commit_batch(
        self,
        *,
        batch_id: str,
        published_at_utc: datetime,
        per_file_instrument_stats: Sequence[
            tuple[str, Sequence[tuple[str, int, datetime, datetime]]]
        ],
    ) -> list[FileManifest]:
        """Atomically commit an entire `STAGING` batch + all manifests + instrument indexes."""
        self._ensure_initialized()
        pub_iso = published_at_utc.astimezone(UTC).isoformat()
        with self._write_tx() as conn:
            batch_row = conn.execute(
                "SELECT * FROM publication_batches WHERE batch_id = ? AND status = 'STAGING'",
                (batch_id,),
            ).fetchone()
            if batch_row is None:
                raise CatalogError(f"Batch {batch_id!r} not found in STAGING state.")
            expected_count = int(batch_row["expected_file_count"])

            manifest_cursor = conn.execute(
                """
                UPDATE file_manifests
                SET publication_state = 'COMMITTED',
                    published_at_utc = ?
                WHERE batch_id = ? AND publication_state = 'STAGING'
                """,
                (pub_iso, batch_id),
            )
            if manifest_cursor.rowcount != expected_count:
                raise CatalogError(
                    f"Batch {batch_id!r} manifest count mismatch "
                    f"(expected {expected_count}, updated {manifest_cursor.rowcount})."
                )

            for file_id, stats in per_file_instrument_stats:
                for inst_id, count, min_open, max_open in stats:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO file_instruments (
                            file_id, instrument_id, row_count, min_bar_open_utc, max_bar_open_utc
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            file_id,
                            inst_id,
                            count,
                            min_open.astimezone(UTC).isoformat(),
                            max_open.astimezone(UTC).isoformat(),
                        ),
                    )

            conn.execute(
                """
                UPDATE publication_batches
                SET status = 'COMMITTED', committed_at_utc = ?
                WHERE batch_id = ?
                """,
                (pub_iso, batch_id),
            )
            conn.execute(
                """
                UPDATE datasets
                SET manifest_count = (
                    SELECT COUNT(*) FROM file_manifests fm
                    WHERE fm.dataset_id = datasets.dataset_id
                      AND fm.dataset_version = datasets.dataset_version
                      AND fm.publication_state = 'COMMITTED'
                )
                WHERE dataset_id = ? AND dataset_version = ?
                """,
                (str(batch_row["dataset_id"]), str(batch_row["dataset_version"])),
            )

            rows = conn.execute(
                "SELECT * FROM file_manifests WHERE batch_id = ? ORDER BY relative_path",
                (batch_id,),
            ).fetchall()
            return [_row_to_manifest(row) for row in rows]

    def abandon_batch(self, batch_id: str) -> None:
        """Mark an incomplete `STAGING` batch and all its staged manifests as `ABANDONED`."""
        self._ensure_initialized()
        with self._write_tx() as conn:
            conn.execute(
                """
                UPDATE file_manifests
                SET publication_state = 'ABANDONED'
                WHERE batch_id = ? AND publication_state = 'STAGING'
                """,
                (batch_id,),
            )
            conn.execute(
                """
                UPDATE publication_batches
                SET status = 'ABANDONED'
                WHERE batch_id = ? AND status = 'STAGING'
                """,
                (batch_id,),
            )

    def update_publication_state(self, *, file_id: str, state: PublicationState) -> None:
        """Update single unbatched manifest state during recovery."""
        if state not in (PublicationState.ABANDONED, PublicationState.QUARANTINED):
            raise CatalogError(f"Unsupported recovery transition state: {state.value}")
        self._ensure_initialized()
        with self._write_tx() as conn:
            cursor = conn.execute(
                "UPDATE file_manifests SET publication_state = ? WHERE file_id = ?",
                (state.value, file_id),
            )
            if cursor.rowcount != 1:
                raise CatalogError(f"Manifest {file_id!r} not found for state update.")

    def record_quarantine_event(self, record: QuarantineRecord) -> None:
        """Persist metadata for a written quarantine Parquet artifact."""
        self._ensure_initialized()
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO quarantine_events (
                    quarantine_id, dataset_id, dataset_version, source, timeframe,
                    relative_path, row_count, rejected_rows, quarantined_rows,
                    issue_counts_json, sha256_checksum, write_idempotency_key, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.quarantine_id,
                    record.dataset_id,
                    record.dataset_version,
                    record.source,
                    record.timeframe,
                    record.relative_path,
                    record.row_count,
                    record.rejected_rows,
                    record.quarantined_rows,
                    json.dumps(record.issue_counts, sort_keys=True),
                    record.sha256_checksum,
                    record.write_idempotency_key,
                    record.created_at_utc.isoformat(),
                ),
            )

    def find_quarantine_by_idempotency_key(
        self,
        *,
        dataset_id: str,
        dataset_version: str,
        write_idempotency_key: str,
    ) -> QuarantineRecord | None:
        """Return latest `QuarantineRecord` linked to `write_idempotency_key`, if any."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            r = conn.execute(
                """
                SELECT * FROM quarantine_events
                WHERE dataset_id = ?
                  AND dataset_version = ?
                  AND write_idempotency_key = ?
                ORDER BY created_at_utc DESC
                LIMIT 1
                """,
                (dataset_id, dataset_version, write_idempotency_key),
            ).fetchone()
            if r is None:
                return None
            keys = r.keys()
            return QuarantineRecord(
                quarantine_id=str(r["quarantine_id"]),
                dataset_id=str(r["dataset_id"]),
                dataset_version=str(r["dataset_version"]),
                source=str(r["source"]),
                timeframe=str(r["timeframe"]) if r["timeframe"] is not None else None,
                relative_path=str(r["relative_path"]),
                row_count=int(r["row_count"]),
                rejected_rows=int(r["rejected_rows"]),
                quarantined_rows=int(r["quarantined_rows"]),
                issue_counts=json.loads(str(r["issue_counts_json"])),
                sha256_checksum=str(r["sha256_checksum"]),
                write_idempotency_key=(
                    str(r["write_idempotency_key"])
                    if "write_idempotency_key" in keys and r["write_idempotency_key"] is not None
                    else None
                ),
                created_at_utc=datetime.fromisoformat(str(r["created_at_utc"])),
            )

    def list_manifests_for_batch(self, batch_id: str) -> list[FileManifest]:
        """Return all manifests belonging to `batch_id` ordered by path."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM file_manifests WHERE batch_id = ? ORDER BY relative_path",
                (batch_id,),
            ).fetchall()
            return [_row_to_manifest(row) for row in rows]

    def find_bronze_artifact(
        self, *, request_key: str, payload_sha256: str
    ) -> BronzeArtifactRecord | None:
        """Look up an existing Bronze artifact matching identical request key + payload hash."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            row = conn.execute(
                """
                SELECT * FROM bronze_artifacts
                WHERE request_key = ? AND payload_sha256 = ?
                LIMIT 1
                """,
                (request_key, payload_sha256),
            ).fetchone()
            return _row_to_bronze_artifact(row) if row is not None else None

    def get_bronze_artifact(self, artifact_id: str) -> BronzeArtifactRecord | None:
        """Return `BronzeArtifactRecord` by `artifact_id` or `None`."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM bronze_artifacts WHERE artifact_id = ?",
                (artifact_id,),
            ).fetchone()
            return _row_to_bronze_artifact(row) if row is not None else None

    def list_bronze_artifacts(self) -> list[BronzeArtifactRecord]:
        """List all registered Bronze archival artifacts ordered by creation time."""
        self._ensure_initialized()
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM bronze_artifacts ORDER BY created_at_utc, artifact_id"
            ).fetchall()
            return [_row_to_bronze_artifact(row) for row in rows]

    def register_bronze_artifact(self, record: BronzeArtifactRecord) -> None:
        """Insert an immutable Bronze artifact catalog entry."""
        self._ensure_initialized()
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO bronze_artifacts (
                    artifact_id, request_key, provider, source_endpoint, request_id,
                    provider_symbol, timeframe, period, range_from_utc, range_to_utc,
                    raw_row_count, http_status, received_at_utc, retrieved_at_utc,
                    schema_version, adapter_version, relative_path, payload_sha256,
                    byte_size, is_synthetic_or_mocked, created_at_utc
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    record.artifact_id,
                    record.request_key,
                    record.provider,
                    record.source_endpoint,
                    record.request_id,
                    record.provider_symbol,
                    record.timeframe.value,
                    record.period,
                    record.range_from_utc.isoformat(),
                    record.range_to_utc.isoformat(),
                    record.raw_row_count,
                    record.http_status,
                    record.received_at_utc.isoformat(),
                    record.retrieved_at_utc.isoformat(),
                    record.schema_version,
                    record.adapter_version,
                    record.relative_path,
                    record.payload_sha256,
                    record.byte_size,
                    int(record.is_synthetic_or_mocked),
                    record.created_at_utc.isoformat(),
                ),
            )
