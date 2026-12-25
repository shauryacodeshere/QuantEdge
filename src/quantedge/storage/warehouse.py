"""Provider-independent historical warehouse (Bronze/Silver/Gold/Quarantine/Staging).

Implements:
- Dataset lifecycle distinction (`BUILDING` mutable working sets vs `SEALED` snapshots).
- Atomic multi-partition publication batches (`publication_batches`) across two-phase staging.
- Quarantine preservation for schema-broken or domain-invalid records.
- Logical candle conflict detection and idempotent repeated writes.
- Non-destructive integrity verification & crash recovery.
- Integrity-aware, catalog-pruned DuckDB queries (`CHECKSUM` and `FAST_STAT` policies).
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import tempfile
import uuid
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.ipc as pa_ipc

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    AdjustmentStatus,
    ExchangeCalendar,
    InstrumentRegistry,
    MarketDataValidationError,
    Timeframe,
    empty_candles_df,
    partition_candles,
)
from quantedge.storage.catalog import WarehouseCatalog, WarehouseCatalogReader
from quantedge.storage.contracts import (
    BronzeArchiveRequest,
    BronzeArchiveResult,
    BronzeArchiveStatus,
    BronzeArtifactRecord,
    BronzePayloadSpec,
    BronzeStore,
    CandleQuery,
    CandleQueryResult,
    CommittedBatchSummary,
    DatasetHealthState,
    DatasetIdentity,
    DatasetLifecycleState,
    DatasetSnapshot,
    FileManifest,
    GoldDatasetSpec,
    GoldStore,
    IntegrityCheckMode,
    IntegrityIssue,
    IntegrityIssueType,
    IntegrityReport,
    PartitionKey,
    PublicationBatchRecord,
    PublicationState,
    QuarantineRecord,
    QueryResultMetadata,
    RecoveryAction,
    RecoveryReport,
    WarehouseConfig,
    WarehouseLayer,
    WarehouseWriteResult,
    WriteOutcome,
    partition_bucket_id,
    period_for_timestamp,
    resolve_safe_path,
    validate_safe_token,
)
from quantedge.storage.exceptions import (
    CatalogError,
    WarehouseConflictError,
    WarehouseCorruptionError,
    WarehouseQueryError,
    WarehouseQueryLimitError,
)

_LOGICAL_CANDLE_KEYS = (
    "instrument_id",
    "timeframe",
    "bar_open_time",
    "bar_close_time",
    "adjustment_status",
)

# Excludes ingestion_time so identical re-ingests match deterministically across runs.
_CANONICAL_CONTENT_COLS = (
    "instrument_id",
    "timeframe",
    "bar_open_time",
    "bar_close_time",
    "event_time",
    "availability_time",
    "availability_source",
    "timestamp_provenance",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "source",
    "adjustment_status",
    "is_complete",
    "schema_version",
    "quality_flags",
)


def _sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1_048_576):
            hasher.update(chunk)
    return hasher.hexdigest()


def _fsync_file(path: Path) -> None:
    with path.open("r+b") as handle:
        handle.flush()
        os.fsync(handle.fileno())


def _fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _canonical_signature_frame(df: pl.DataFrame) -> pl.DataFrame:
    return (
        df.select([c for c in _CANONICAL_CONTENT_COLS if c in df.columns])
        .with_columns(pl.col("quality_flags").list.sort().alias("quality_flags"))
        .sort(["instrument_id", "timeframe", "bar_open_time", "bar_close_time"])
    )


def _content_digest_sha256(df: pl.DataFrame) -> str:
    sig_df = _canonical_signature_frame(df)
    table = sig_df.to_arrow()
    sink = io.BytesIO()
    with pa_ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return hashlib.sha256(sink.getvalue()).hexdigest()


def _compute_snapshot_digest(manifests: list[FileManifest]) -> str:
    entries = [
        {
            "file_id": m.file_id,
            "relative_path": m.relative_path,
            "sha256_checksum": m.sha256_checksum,
            "content_digest": m.content_digest,
            "row_count": m.row_count,
            "min_bar_open_utc": m.min_bar_open_utc.isoformat(),
            "max_bar_close_utc": m.max_bar_close_utc.isoformat(),
        }
        for m in sorted(manifests, key=lambda x: (x.relative_path, x.file_id))
    ]
    payload = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _instrument_stats_from_df(df: pl.DataFrame) -> list[tuple[str, int, datetime, datetime]]:
    agg = (
        df.group_by("instrument_id")
        .agg(
            pl.len().cast(pl.Int64).alias("row_count"),
            pl.col("bar_open_time").min().alias("min_open"),
            pl.col("bar_open_time").max().alias("max_open"),
        )
        .sort("instrument_id")
    )
    return [
        (str(r["instrument_id"]), int(r["row_count"]), r["min_open"], r["max_open"])
        for r in agg.to_dicts()
    ]


def _canonical_json_bytes(obj: Any) -> bytes:
    """Serialize sanitized JSON deterministically without NaN/Infinity."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _bronze_request_key(request: BronzeArchiveRequest) -> str:
    payload = {
        "provider": request.spec.provider,
        "source_endpoint": request.spec.source_endpoint,
        "provider_symbol": request.spec.provider_symbol,
        "timeframe": request.spec.timeframe.value,
        "range_from_utc": request.range_from_utc.isoformat(),
        "range_to_utc": request.range_to_utc.isoformat(),
        "schema_version": request.schema_version,
        "adapter_version": request.adapter_version,
    }
    return hashlib.sha256(_canonical_json_bytes(payload)).hexdigest()


class DefaultBronzeStore(BronzeStore):
    """Secret-free, checksum-verified, revision-preserving Bronze archival store."""

    def __init__(self, config: WarehouseConfig, *, catalog: WarehouseCatalog | None = None) -> None:
        self._config = config
        self._bronze_catalog = catalog or WarehouseCatalog(config)

    def resolve_payload_path(self, spec: BronzePayloadSpec, *, period: str) -> Path:
        """Return safe Bronze payload path under `warehouse_root/bronze`."""
        safe_period = validate_safe_token(period, field_name="period")
        safe_req = validate_safe_token(spec.request_id, field_name="request_id")
        return resolve_safe_path(
            self._config.warehouse_root,
            WarehouseLayer.BRONZE.value,
            f"provider={spec.provider}",
            f"tf={spec.timeframe.value}",
            f"period={safe_period}",
            f"{safe_req}.json",
        )

    def archive_bronze_payload(self, request: BronzeArchiveRequest) -> BronzeArchiveResult:
        """Atomically archive a sanitized Bronze payload or reuse an identical verified artifact."""
        self._bronze_catalog.initialize()
        root = self._config.warehouse_root.resolve()
        period = period_for_timestamp(request.range_from_utc, request.spec.timeframe)
        request_key = _bronze_request_key(request)

        envelope: dict[str, Any] = {
            "schema_version": request.schema_version,
            "adapter_version": request.adapter_version,
            "payload_fidelity": request.payload_fidelity,
            "provider": request.spec.provider,
            "source_endpoint": request.spec.source_endpoint,
            "request_id": request.spec.request_id,
            "provider_symbol": request.spec.provider_symbol,
            "timeframe": request.spec.timeframe.value,
            "range_from_utc": request.range_from_utc.isoformat(),
            "range_to_utc": request.range_to_utc.isoformat(),
            "received_at_utc": request.spec.received_at_utc.isoformat(),
            "retrieved_at_utc": request.retrieved_at_utc.isoformat(),
            "http_status": request.spec.http_status,
            "raw_row_count": request.spec.raw_row_count,
            "is_synthetic_or_mocked": request.is_synthetic_or_mocked,
            "sanitized_query_params": dict(request.spec.sanitized_query_params),
            "sanitized_response_meta": dict(request.sanitized_response_meta),
            "raw_payload": request.raw_payload,
        }
        canonical_bytes = _canonical_json_bytes(envelope)
        payload_sha256 = hashlib.sha256(canonical_bytes).hexdigest()

        with self._bronze_catalog.writer_lock():
            existing = self._bronze_catalog.find_bronze_artifact(
                request_key=request_key, payload_sha256=payload_sha256
            )
            if existing is not None:
                target = resolve_safe_path(root, *existing.relative_path.split("/"))
                if not target.is_file() or target.stat().st_size != existing.byte_size:
                    raise WarehouseCorruptionError(
                        f"Existing Bronze artifact {existing.artifact_id!r} failed size/file check."
                    )
                if _sha256_file(target) != existing.payload_sha256:
                    raise WarehouseCorruptionError(
                        f"Existing Bronze artifact {existing.artifact_id!r} failed SHA-256 check."
                    )
                return BronzeArchiveResult(
                    status=BronzeArchiveStatus.IDEMPOTENT_REUSED,
                    record=existing,
                    verified=True,
                )

            # Separate artifact identity per (request_key, payload_sha256) preserves revisions.
            artifact_id = f"{request_key[:16]}_{payload_sha256[:16]}"
            safe_period = validate_safe_token(period, field_name="period")
            target_path = resolve_safe_path(
                root,
                WarehouseLayer.BRONZE.value,
                f"provider={request.spec.provider}",
                f"tf={request.spec.timeframe.value}",
                f"period={safe_period}",
                f"{artifact_id}.json",
            )
            staging_path = resolve_safe_path(
                root, WarehouseLayer.STAGING.value, f"{artifact_id}.bronze.tmp"
            )
            staging_path.parent.mkdir(parents=True, exist_ok=True)
            target_path.parent.mkdir(parents=True, exist_ok=True)

            staging_path.write_bytes(canonical_bytes)
            _fsync_file(staging_path)
            _fsync_dir(staging_path.parent)
            os.replace(staging_path, target_path)
            _fsync_dir(target_path.parent)

            if _sha256_file(target_path) != payload_sha256:
                raise WarehouseCorruptionError(
                    f"Bronze archival verification failed immediately after move: {artifact_id!r}."
                )

            rel_path = target_path.relative_to(root).as_posix()
            record = BronzeArtifactRecord(
                artifact_id=artifact_id,
                request_key=request_key,
                provider=request.spec.provider,
                source_endpoint=request.spec.source_endpoint,
                request_id=request.spec.request_id,
                provider_symbol=request.spec.provider_symbol,
                timeframe=request.spec.timeframe,
                period=period,
                range_from_utc=request.range_from_utc,
                range_to_utc=request.range_to_utc,
                raw_row_count=request.spec.raw_row_count,
                http_status=request.spec.http_status,
                received_at_utc=request.spec.received_at_utc,
                retrieved_at_utc=request.retrieved_at_utc,
                schema_version=request.schema_version,
                adapter_version=request.adapter_version,
                payload_fidelity=request.payload_fidelity,
                relative_path=rel_path,
                payload_sha256=payload_sha256,
                byte_size=len(canonical_bytes),
                is_synthetic_or_mocked=request.is_synthetic_or_mocked,
                created_at_utc=datetime.now(UTC),
            )
            self._bronze_catalog.register_bronze_artifact(record)
            return BronzeArchiveResult(
                status=BronzeArchiveStatus.ARCHIVED,
                record=record,
                verified=True,
            )

    def verify_bronze_artifact(self, artifact_id: str) -> bool:
        """Verify cataloged Bronze artifact existence, byte size, and SHA-256 checksum."""
        self._bronze_catalog.initialize()
        rec = self._bronze_catalog.get_bronze_artifact(artifact_id)
        if rec is None:
            raise WarehouseCorruptionError(f"Unknown Bronze artifact {artifact_id!r}.")
        target = resolve_safe_path(
            self._config.warehouse_root.resolve(), *rec.relative_path.split("/")
        )
        if not target.is_file():
            raise WarehouseCorruptionError(
                f"Bronze artifact file missing on disk: {rec.relative_path!r}."
            )
        if target.stat().st_size != rec.byte_size:
            raise WarehouseCorruptionError(
                f"Bronze artifact size mismatch for {rec.relative_path!r}."
            )
        if _sha256_file(target) != rec.payload_sha256:
            raise WarehouseCorruptionError(
                f"Bronze artifact SHA-256 checksum mismatch for {rec.relative_path!r}."
            )
        return True

    def read_bronze_payload(self, artifact_id: str) -> dict[str, Any]:
        """Verify SHA-256 checksum and return archived Bronze JSON payload envelope."""
        self.verify_bronze_artifact(artifact_id)
        rec = self._bronze_catalog.get_bronze_artifact(artifact_id)
        if rec is None:  # pragma: no cover - already verified above
            raise WarehouseCorruptionError(f"Unknown Bronze artifact {artifact_id!r}.")
        target = resolve_safe_path(
            self._config.warehouse_root.resolve(), *rec.relative_path.split("/")
        )
        parsed = json.loads(target.read_text(encoding="utf-8"))
        if not isinstance(parsed, dict):
            raise WarehouseCorruptionError(
                f"Archived Bronze JSON {rec.relative_path!r} must decode to an object."
            )
        return parsed


class DefaultGoldStore(GoldStore):
    """Minimal Gold path layout helper separating derived research sets from Silver."""

    def __init__(self, config: WarehouseConfig) -> None:
        self._config = config

    def resolve_dataset_dir(self, spec: GoldDatasetSpec) -> Path:
        """Return safe Gold dataset directory under `warehouse_root/gold`."""
        return resolve_safe_path(
            self._config.warehouse_root,
            WarehouseLayer.GOLD.value,
            f"dataset={spec.dataset.dataset_id}",
            f"version={spec.dataset.dataset_version}",
            f"tf={spec.timeframe.value}",
        )


class WarehouseReader:
    """Catalog-backed reads with a bounded local inspection profile."""

    def __init__(self, config: WarehouseConfig) -> None:
        self._config = config
        self._catalog = WarehouseCatalogReader(config)

    _manifest_limit: int | None = 64

    def _query_connection(self) -> duckdb.DuckDBPyConnection:
        if self._manifest_limit is None:
            return duckdb.connect()
        return duckdb.connect(
            config={
                "memory_limit": "256MB",
                "threads": "1",
                "max_temp_directory_size": "0B",
                "autoload_known_extensions": "false",
                "autoinstall_known_extensions": "false",
            }
        )

    @property
    def config(self) -> WarehouseConfig:
        """Return immutable `WarehouseConfig`."""
        return self._config

    @property
    def catalog(self) -> WarehouseCatalogReader:
        """Return backing transactional SQLite `WarehouseCatalog`."""
        return self._catalog

    def verify_sealed_manifests(
        self, *, dataset_id: str, dataset_version: str
    ) -> tuple[FileManifest, ...]:
        """Read and checksum the complete committed manifest set without resealing."""
        snap = self._catalog.get_dataset_snapshot(dataset_id, dataset_version)
        if (
            snap is None
            or snap.lifecycle_state != DatasetLifecycleState.SEALED
            or snap.health_state != DatasetHealthState.HEALTHY
        ):
            raise WarehouseQueryError("Expected a SEALED and HEALTHY dataset snapshot.")
        if self._catalog.list_staging_batches(
            dataset_id=dataset_id, dataset_version=dataset_version
        ) or self._catalog.list_manifests(
            dataset_id=dataset_id,
            dataset_version=dataset_version,
            publication_states=(PublicationState.STAGING,),
        ):
            raise WarehouseQueryError("The sealed snapshot has unresolved STAGING writes.")
        if self._manifest_limit is not None and snap.manifest_count > self._manifest_limit:
            raise WarehouseQueryLimitError("Snapshot verification exceeds the inspection budget.")
        manifests = self._catalog.list_manifests(
            dataset_id=dataset_id,
            dataset_version=dataset_version,
            publication_states=(PublicationState.COMMITTED,),
            limit=-1 if self._manifest_limit is None else self._manifest_limit + 1,
        )
        if (
            not manifests
            or snap.manifest_count != len(manifests)
            or snap.snapshot_digest != _compute_snapshot_digest(manifests)
        ):
            raise WarehouseCorruptionError("Sealed snapshot manifest identity drift.")
        self._verify_query_target_files(manifests, integrity_mode=IntegrityCheckMode.CHECKSUM)
        return tuple(sorted(manifests, key=lambda row: row.relative_path))

    def _verify_query_target_files(
        self, manifests: Sequence[FileManifest], *, integrity_mode: IntegrityCheckMode
    ) -> list[str]:
        root = self._config.warehouse_root.resolve()
        if self._manifest_limit is not None and (
            len(manifests) > self._manifest_limit
            or sum(manifest.file_size_bytes for manifest in manifests) > 256_000_000
        ):
            raise WarehouseQueryLimitError("Selected manifests exceed the inspection budget.")
        paths: list[str] = []
        for m in manifests:
            parts = m.relative_path.split("/")
            target = resolve_safe_path(root, *parts)
            if self._manifest_limit is not None and (
                m.layer not in (WarehouseLayer.SILVER, WarehouseLayer.GOLD)
                or len(parts) != 8
                or parts[:5]
                != [
                    m.layer.value,
                    f"dataset={m.dataset_id}",
                    f"version={m.dataset_version}",
                    f"tf={m.timeframe.value}",
                    f"adj={m.adjustment_status.value}",
                ]
                or parts[-1] != f"{m.file_id}.parquet"
                or target != root.joinpath(*parts)
                or any(character in str(target) for character in "*?[]")
            ):
                raise WarehouseCorruptionError("Invalid catalog Parquet path.")
            if not target.is_file():
                raise WarehouseCorruptionError(
                    f"Committed file missing on disk: {m.relative_path!r} (file_id={m.file_id})."
                )
            stat = target.stat()
            if self._manifest_limit is not None and stat.st_nlink != 1:
                raise WarehouseCorruptionError("Invalid catalog Parquet file identity.")
            actual_size = stat.st_size
            if actual_size != m.file_size_bytes:
                raise WarehouseCorruptionError(
                    f"Committed file size mismatch for {m.relative_path!r}: "
                    f"expected {m.file_size_bytes}, got {actual_size}."
                )
            if (
                integrity_mode == IntegrityCheckMode.CHECKSUM
                and _sha256_file(target) != m.sha256_checksum
            ):
                raise WarehouseCorruptionError(
                    f"SHA-256 checksum mismatch for {m.relative_path!r} (file_id={m.file_id})."
                )
            paths.append(str(target))
        return paths

    def _resolve_query_context(
        self, query: CandleQuery
    ) -> tuple[
        list[FileManifest],
        list[str],
        AdjustmentStatus,
        str,
        DatasetLifecycleState,
        str | None,
    ]:
        if self._manifest_limit is not None and (
            query.limit is None
            or query.limit > 2_001
            or query.offset > 10_000
            or query.instrument_ids is None
            or len(query.instrument_ids) != 1
            or not query.require_sealed
            or query.start_time_utc is None
            or query.end_time_utc is None
            or (query.end_time_utc - query.start_time_utc).days > 366
            or query.integrity_mode != IntegrityCheckMode.CHECKSUM
        ):
            raise WarehouseQueryLimitError("The inspection reader requires a bounded sealed query.")
        snap = self._catalog.get_dataset_snapshot(query.dataset_id, query.dataset_version)
        if snap is None:
            if query.require_sealed:
                raise WarehouseQueryError(
                    f"Dataset {query.dataset_id!r} version {query.dataset_version!r} not found "
                    "(require_sealed=True)."
                )
            adj = query.adjustment_status or AdjustmentStatus.UNVERIFIED
            src = query.source or "unspecified"
            return [], [], adj, src, DatasetLifecycleState.BUILDING, None

        if snap.health_state == DatasetHealthState.CORRUPTED:
            raise WarehouseCorruptionError(
                f"Dataset {query.dataset_id!r} version {query.dataset_version!r} is flagged "
                "CORRUPTED; resolve integrity anomalies before querying."
            )
        if query.require_sealed and snap.lifecycle_state != DatasetLifecycleState.SEALED:
            raise WarehouseQueryError(
                f"Dataset {query.dataset_id!r} version {query.dataset_version!r} is "
                f"{snap.lifecycle_state.value}; sealed snapshot required."
            )
        if self._catalog.list_staging_batches(
            dataset_id=query.dataset_id, dataset_version=query.dataset_version
        ):
            raise WarehouseCorruptionError(
                f"Unrecovered STAGING batch detected for {query.dataset_id!r} "
                f"version {query.dataset_version!r}; run recover_interrupted_writes() first."
            )

        manifests = self._catalog.list_committed_for_query(
            dataset_id=query.dataset_id,
            dataset_version=query.dataset_version,
            timeframe=query.timeframe,
            adjustment_status=query.adjustment_status,
            source=query.source,
            instrument_ids=query.instrument_ids,
            start_time_utc=query.start_time_utc,
            end_time_utc=query.end_time_utc,
            time_bound_column=query.time_bound_column,
            limit=-1 if self._manifest_limit is None else self._manifest_limit + 1,
        )
        if not manifests:
            return (
                [],
                [],
                query.adjustment_status or snap.adjustment_status,
                query.source or snap.source,
                snap.lifecycle_state,
                snap.snapshot_digest,
            )

        distinct_adj = {m.adjustment_status for m in manifests}
        if len(distinct_adj) > 1:
            joined_adj = sorted(a.value for a in distinct_adj)
            raise WarehouseQueryError(
                f"Ambiguous query spans multiple adjustment statuses ({joined_adj}); "
                "specify CandleQuery.adjustment_status explicitly."
            )
        distinct_src = {m.source for m in manifests}
        if len(distinct_src) > 1:
            raise WarehouseQueryError(
                f"Ambiguous query spans multiple sources ({sorted(distinct_src)}); "
                "specify CandleQuery.source explicitly."
            )

        file_paths = self._verify_query_target_files(manifests, integrity_mode=query.integrity_mode)
        return (
            manifests,
            file_paths,
            next(iter(distinct_adj)),
            next(iter(distinct_src)),
            snap.lifecycle_state,
            snap.snapshot_digest,
        )

    def _build_duckdb_query_sql(
        self, query: CandleQuery, file_paths: list[str]
    ) -> tuple[str, list[Any]]:
        inst_list = list(query.instrument_ids) if query.instrument_ids is not None else None
        use_open = query.time_bound_column == "bar_open_time"
        sql = (
            "SELECT instrument_id, timeframe, bar_open_time, bar_close_time, event_time, "
            "availability_time, availability_source, ingestion_time, timestamp_provenance, "
            "open, high, low, close, volume, source, adjustment_status, is_complete, "
            "schema_version, quality_flags "
            "FROM read_parquet(?) "
            "WHERE (? IS NULL OR list_contains(CAST(? AS VARCHAR[]), instrument_id)) "
            "AND (? IS NULL OR (CASE WHEN ? THEN bar_open_time ELSE bar_close_time END >= ?)) "
            "AND (? IS NULL OR (CASE WHEN ? THEN bar_open_time ELSE bar_close_time END <= ?)) "
            "ORDER BY instrument_id, bar_open_time "
            "LIMIT COALESCE(?, 9223372036854775807) OFFSET ?"
        )
        params: list[Any] = [
            file_paths,
            inst_list,
            inst_list,
            query.start_time_utc,
            use_open,
            query.start_time_utc,
            query.end_time_utc,
            use_open,
            query.end_time_utc,
            query.limit,
            query.offset,
        ]
        return sql, params

    def query_candles(self, query: CandleQuery) -> CandleQueryResult:
        """Query committed Parquet candles via catalog pruning and integrity verification."""
        (
            manifests,
            file_paths,
            resolved_adj,
            resolved_src,
            lifecycle,
            snap_digest,
        ) = self._resolve_query_context(query)
        now_utc = datetime.now(UTC)
        if not file_paths:
            empty_df = empty_candles_df()
            return CandleQueryResult(
                candles=empty_df,
                metadata=QueryResultMetadata(
                    dataset_id=query.dataset_id,
                    dataset_version=query.dataset_version,
                    lifecycle_state=lifecycle,
                    snapshot_digest=snap_digest,
                    integrity_mode=query.integrity_mode,
                    timeframe=query.timeframe,
                    adjustment_status=resolved_adj,
                    source=resolved_src,
                    files_scanned=0,
                    row_count=0,
                    executed_at_utc=now_utc,
                ),
            )

        sql, params = self._build_duckdb_query_sql(query, file_paths)
        conn = self._query_connection()
        try:
            df = conn.execute(sql, params).pl().cast(CANDLE_POLARS_SCHEMA)
        except duckdb.Error as exc:
            raise WarehouseCorruptionError(
                f"Corrupted Parquet file encountered during DuckDB query: {exc}"
            ) from exc
        finally:
            conn.close()

        min_open = df["bar_open_time"].min() if df.height > 0 else None
        max_close = df["bar_close_time"].max() if df.height > 0 else None
        return CandleQueryResult(
            candles=df,
            metadata=QueryResultMetadata(
                dataset_id=query.dataset_id,
                dataset_version=query.dataset_version,
                lifecycle_state=lifecycle,
                snapshot_digest=snap_digest,
                integrity_mode=query.integrity_mode,
                timeframe=query.timeframe,
                adjustment_status=resolved_adj,
                source=resolved_src,
                files_scanned=len(manifests),
                row_count=df.height,
                min_bar_open_utc=min_open if isinstance(min_open, datetime) else None,
                max_bar_close_utc=max_close if isinstance(max_close, datetime) else None,
                executed_at_utc=now_utc,
            ),
        )

    def iter_candle_batches(
        self, query: CandleQuery, *, batch_size: int = 50_000
    ) -> Iterator[pl.DataFrame]:
        """Stream committed Parquet query results in bounded Arrow->Polars batches."""
        if batch_size < 1:
            raise WarehouseQueryError("batch_size must be >= 1.")
        _, file_paths, _, _, _, _ = self._resolve_query_context(query)
        if not file_paths:
            return
        sql, params = self._build_duckdb_query_sql(query, file_paths)
        conn = self._query_connection()
        try:
            reader = conn.execute(sql, params).to_arrow_reader(batch_size=batch_size)
            for batch in reader:
                frame = pl.from_arrow(pa.Table.from_batches([batch]))
                if isinstance(frame, pl.DataFrame) and frame.height > 0:
                    yield frame.cast(CANDLE_POLARS_SCHEMA)
        except duckdb.Error as exc:
            raise WarehouseCorruptionError(
                f"Corrupted Parquet file encountered during DuckDB stream: {exc}"
            ) from exc
        finally:
            conn.close()


class HistoricalWarehouse(DefaultBronzeStore, DefaultGoldStore, WarehouseReader):
    """Provider-independent Parquet + DuckDB + SQLite historical market data warehouse."""

    _manifest_limit = None
    _catalog: WarehouseCatalog

    @property
    def catalog(self) -> WarehouseCatalog:
        return self._catalog

    def verify_sealed_manifests(
        self, *, dataset_id: str, dataset_version: str
    ) -> tuple[FileManifest, ...]:
        with self._catalog.writer_lock():
            return super().verify_sealed_manifests(
                dataset_id=dataset_id, dataset_version=dataset_version
            )

    def __init__(self, config: WarehouseConfig) -> None:
        self._catalog = WarehouseCatalog(config)
        self._catalog.initialize()
        super().__init__(config, catalog=self._catalog)
        self._config = config
        for layer in WarehouseLayer:
            resolve_safe_path(config.warehouse_root, layer.value).mkdir(parents=True, exist_ok=True)

    def _quarantine_dirty_batch(
        self,
        *,
        flagged_df: pl.DataFrame,
        dataset: DatasetIdentity,
        rejected_rows: int,
        quarantined_rows: int,
        issue_counts: dict[str, int],
        now_utc: datetime,
        write_idempotency_key: str | None = None,
    ) -> QuarantineRecord:
        q_id = uuid.uuid4().hex
        timeframe_val: str | None = None
        if "timeframe" in flagged_df.columns and flagged_df.height > 0:
            distinct_tf = flagged_df["timeframe"].unique().to_list()
            if len(distinct_tf) == 1 and isinstance(distinct_tf[0], str):
                timeframe_val = distinct_tf[0]

        q_dir = resolve_safe_path(
            self._config.warehouse_root,
            WarehouseLayer.QUARANTINE.value,
            f"dataset={dataset.dataset_id}",
            f"version={dataset.dataset_version}",
        )
        q_dir.mkdir(parents=True, exist_ok=True)
        q_pq = resolve_safe_path(
            self._config.warehouse_root,
            WarehouseLayer.QUARANTINE.value,
            f"dataset={dataset.dataset_id}",
            f"version={dataset.dataset_version}",
            f"{q_id}.parquet",
        )
        q_meta = resolve_safe_path(
            self._config.warehouse_root,
            WarehouseLayer.QUARANTINE.value,
            f"dataset={dataset.dataset_id}",
            f"version={dataset.dataset_version}",
            f"{q_id}.reasons.json",
        )

        fd, tmp_name = tempfile.mkstemp(prefix=f".{q_id}.", suffix=".tmp", dir=q_dir)
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            flagged_df.write_parquet(tmp_path, compression=self._config.compression.value)
            _fsync_file(tmp_path)
            os.replace(tmp_path, q_pq)
            _fsync_dir(q_dir)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise

        checksum = _sha256_file(q_pq)
        rel_path = q_pq.relative_to(self._config.warehouse_root.resolve()).as_posix()
        record = QuarantineRecord(
            quarantine_id=q_id,
            dataset_id=dataset.dataset_id,
            dataset_version=dataset.dataset_version,
            source=dataset.source,
            timeframe=timeframe_val,
            relative_path=rel_path,
            row_count=flagged_df.height,
            rejected_rows=rejected_rows,
            quarantined_rows=quarantined_rows,
            issue_counts=dict(issue_counts),
            sha256_checksum=checksum,
            write_idempotency_key=write_idempotency_key,
            created_at_utc=now_utc,
        )
        q_meta.write_text(record.model_dump_json(indent=2), encoding="utf-8")
        self._catalog.record_quarantine_event(record)
        return record

    def _validate_dataset_consistency(self, df: pl.DataFrame, dataset: DatasetIdentity) -> None:
        if dataset.layer not in (WarehouseLayer.SILVER, WarehouseLayer.GOLD):
            raise WarehouseConflictError(
                "Candle table writes support only SILVER or GOLD layers, "
                f"got {dataset.layer.value}."
            )
        adjs = {str(v) for v in df["adjustment_status"].unique().to_list()}
        if adjs != {dataset.adjustment_status.value}:
            raise WarehouseConflictError(
                f"Batch adjustment_status {sorted(adjs)} does not match dataset "
                f"{dataset.adjustment_status.value!r}. Never mix adjustment conventions."
            )
        sources = {str(v) for v in df["source"].unique().to_list()}
        if sources != {dataset.source}:
            raise WarehouseConflictError(
                f"Batch source {sorted(sources)} does not match dataset {dataset.source!r}."
            )
        schemas = {str(v) for v in df["schema_version"].unique().to_list()}
        if schemas != {dataset.candle_schema_version}:
            raise WarehouseConflictError(
                f"Batch schema_version {sorted(schemas)} does not match dataset "
                f"{dataset.candle_schema_version!r}."
            )

    def _partition_frame(self, df: pl.DataFrame) -> list[tuple[str, str, int, pl.DataFrame]]:
        """Attach deterministic `(timeframe, period, bucket_id)` partition splits."""
        tf_vals = df["timeframe"].unique().to_list()
        if any(tf not in {t.value for t in Timeframe} for tf in tf_vals):
            raise MarketDataValidationError(f"Unsupported timeframe values in batch: {tf_vals}")

        unique_inst = df["instrument_id"].unique().to_list()
        intraday_map = {
            inst: partition_bucket_id(inst, bucket_count=self._config.instrument_buckets)
            for inst in unique_inst
        }
        daily_map = {
            inst: partition_bucket_id(inst, bucket_count=self._config.daily_buckets)
            for inst in unique_inst
        }
        ist_open = pl.col("bar_open_time").dt.convert_time_zone("Asia/Kolkata")
        period_expr = (
            pl.when(pl.col("timeframe") == Timeframe.D1.value)
            .then(ist_open.dt.strftime("%Y"))
            .otherwise(ist_open.dt.strftime("%Y-%m"))
        )
        bucket_expr = (
            pl.when(pl.col("timeframe") == Timeframe.D1.value)
            .then(pl.col("instrument_id").replace_strict(daily_map, return_dtype=pl.Int64))
            .otherwise(pl.col("instrument_id").replace_strict(intraday_map, return_dtype=pl.Int64))
        )
        tagged = df.with_columns(
            period_expr.alias("_wh_period"),
            bucket_expr.alias("_wh_bucket_id"),
        )
        parts: list[tuple[str, str, int, pl.DataFrame]] = []
        for keys, sub_df in tagged.partition_by(
            ["timeframe", "_wh_period", "_wh_bucket_id"], as_dict=True, maintain_order=True
        ).items():
            tf_str, period_str, bucket_int = str(keys[0]), str(keys[1]), int(keys[2])
            cleaned = (
                sub_df.drop(["_wh_period", "_wh_bucket_id"])
                .sort(["instrument_id", "bar_open_time"])
                .cast(CANDLE_POLARS_SCHEMA)
            )
            parts.append((tf_str, period_str, bucket_int, cleaned))
        return parts

    def _deduplicate_or_reject_against_committed(
        self,
        *,
        part_df: pl.DataFrame,
        partition_key: PartitionKey,
        min_open: datetime,
        max_open: datetime,
    ) -> tuple[pl.DataFrame, bool]:
        """Compare incoming rows against committed files in the same dataset partition."""
        committed = self._catalog.list_manifests(
            dataset_id=partition_key.dataset_id,
            dataset_version=partition_key.dataset_version,
            publication_states=(PublicationState.COMMITTED,),
            partition_key=partition_key.canonical_key,
        )
        overlapping = [
            m
            for m in committed
            if m.max_bar_open_utc >= min_open and m.min_bar_open_utc <= max_open
        ]
        if not overlapping:
            return part_df, False

        root = self._config.warehouse_root.resolve()
        existing_paths: list[Path] = []
        for m in overlapping:
            p = resolve_safe_path(root, *m.relative_path.split("/"))
            if not p.is_file():
                raise WarehouseCorruptionError(
                    f"Committed file missing during overlap check: {m.relative_path!r}"
                )
            existing_paths.append(p)

        existing_lf = pl.scan_parquet(existing_paths).filter(
            (pl.col("bar_open_time") >= min_open) & (pl.col("bar_open_time") <= max_open)
        )
        existing_df = existing_lf.collect().cast(CANDLE_POLARS_SCHEMA)
        if existing_df.height == 0:
            return part_df, False

        incoming_sig = _canonical_signature_frame(part_df)
        existing_sig = _canonical_signature_frame(existing_df)

        joined = incoming_sig.join(
            existing_sig,
            on=list(_LOGICAL_CANDLE_KEYS),
            how="inner",
            suffix="_existing",
        )
        if joined.height == 0:
            return part_df, False

        non_key_cols = [c for c in _CANONICAL_CONTENT_COLS if c not in _LOGICAL_CANDLE_KEYS]
        diff_expr = pl.lit(False)
        for col in non_key_cols:
            col_cur = pl.col(col)
            col_old = pl.col(f"{col}_existing")
            mismatch = (col_cur != col_old) | (col_cur.is_null() != col_old.is_null())
            diff_expr = diff_expr | mismatch.fill_null(False)

        conflicts = joined.filter(diff_expr)
        if conflicts.height > 0:
            sample = conflicts.head(3).select(list(_LOGICAL_CANDLE_KEYS)).to_dicts()
            raise WarehouseConflictError(
                f"Conflicting candles detected for {partition_key.dataset_id!r} "
                f"version {partition_key.dataset_version!r} across {conflicts.height} "
                f"logical key(s) (sample={sample}). Publish a new dataset_version for revisions."
            )

        if joined.height == part_df.height:
            return part_df.clear(), True

        existing_keys = existing_df.select(list(_LOGICAL_CANDLE_KEYS))
        net_new = part_df.join(existing_keys, on=list(_LOGICAL_CANDLE_KEYS), how="anti").sort(
            ["instrument_id", "bar_open_time"]
        )
        return net_new, net_new.height == 0

    def write_silver_candles(
        self,
        candles: pl.DataFrame,
        *,
        dataset: DatasetIdentity,
        registry: InstrumentRegistry | None = None,
        calendar: ExchangeCalendar | None = None,
        require_full_validation: bool = False,
        quarantine_dirty_rows: bool = False,
        write_idempotency_key: str | None = None,
        bronze_artifact_id: str | None = None,
        transformation_provenance: str = "canonical_silver_ingest",
        fault_hook: Callable[[str], None] | None = None,
        pre_publish_fence: Callable[[], None] | None = None,
    ) -> WarehouseWriteResult:
        """Validate, quarantine, stage all partitions, move, and commit atomically."""
        if require_full_validation and (registry is None or calendar is None):
            raise MarketDataValidationError(
                "Full market-data validation requires both InstrumentRegistry and ExchangeCalendar."
            )
        if candles.height == 0:
            return WarehouseWriteResult(outcome=WriteOutcome.IDEMPOTENT_NOOP, dataset=dataset)

        now_utc = datetime.now(UTC)

        with self._catalog.writer_lock():
            existing_snap = self._catalog.get_dataset_snapshot(
                dataset.dataset_id, dataset.dataset_version
            )
            if existing_snap is not None:
                if existing_snap.lifecycle_state == DatasetLifecycleState.SEALED:
                    raise WarehouseConflictError(
                        f"Dataset {dataset.dataset_id!r} version {dataset.dataset_version!r} is "
                        "SEALED and immutable. Create a new dataset_version for revisions."
                    )
                if existing_snap.health_state == DatasetHealthState.CORRUPTED:
                    raise WarehouseConflictError(
                        f"Dataset {dataset.dataset_id!r} version {dataset.dataset_version!r} is "
                        "flagged CORRUPTED; resolve integrity issues before writing."
                    )

            pending_batches = self._catalog.list_staging_batches(
                dataset_id=dataset.dataset_id, dataset_version=dataset.dataset_version
            )
            pending_manifests = self._catalog.list_manifests(
                dataset_id=dataset.dataset_id,
                dataset_version=dataset.dataset_version,
                publication_states=(PublicationState.STAGING,),
            )
            if pending_batches or pending_manifests:
                raise WarehouseConflictError(
                    f"Dataset {dataset.dataset_id!r} version {dataset.dataset_version!r} has "
                    "unfinished STAGING writes; run recover_interrupted_writes() first."
                )

            clean_df, flagged_df, report = partition_candles(
                candles, registry=registry, calendar=calendar
            )
            quarantine_record: QuarantineRecord | None = None
            if not report.is_clean:
                quarantine_record = self._quarantine_dirty_batch(
                    flagged_df=flagged_df,
                    dataset=dataset,
                    rejected_rows=report.rejected_rows,
                    quarantined_rows=report.quarantined_rows,
                    issue_counts=report.issue_counts,
                    now_utc=now_utc,
                    write_idempotency_key=write_idempotency_key,
                )
                if not quarantine_dirty_rows:
                    raise MarketDataValidationError(
                        "Refusing Silver publication due to rejected/quarantined rows "
                        f"(rejected={report.rejected_rows}, quarantined={report.quarantined_rows}, "
                        f"quarantine_id={quarantine_record.quarantine_id}): {report.issue_counts}"
                    )

            if clean_df.height == 0:
                return WarehouseWriteResult(
                    outcome=WriteOutcome.QUARANTINED_ONLY,
                    dataset=dataset,
                    quarantine_record=quarantine_record,
                    quarantined_rows_written=flagged_df.height,
                )

            self._validate_dataset_consistency(clean_df, dataset)
            val_prov = (
                "full_registry_and_calendar_clean"
                if (registry is not None and calendar is not None)
                else "schema_and_row_invariant_clean"
            )

            batch_digest = _content_digest_sha256(clean_df)
            if write_idempotency_key is not None:
                committed_batch = self._catalog.find_committed_batch_by_idempotency_key(
                    dataset_id=dataset.dataset_id,
                    dataset_version=dataset.dataset_version,
                    write_idempotency_key=write_idempotency_key,
                )
                if committed_batch is not None:
                    if committed_batch.batch_content_digest != batch_digest:
                        raise WarehouseConflictError(
                            f"Idempotency key {write_idempotency_key!r} already committed with "
                            "different candle payload."
                        )
                    return WarehouseWriteResult(
                        outcome=WriteOutcome.IDEMPOTENT_NOOP,
                        batch_id=committed_batch.batch_id,
                        dataset=dataset,
                        files_skipped_idempotent=committed_batch.expected_file_count,
                        quarantine_record=quarantine_record,
                        quarantined_rows_written=flagged_df.height if quarantine_record else 0,
                    )

            self._catalog.ensure_dataset_registered(dataset=dataset, now_utc=now_utc)
            if bronze_artifact_id is not None and (
                self._catalog.get_bronze_artifact(bronze_artifact_id) is None
            ):
                raise WarehouseConflictError(
                    f"Cannot link Silver batch to unknown Bronze artifact {bronze_artifact_id!r}."
                )

            # Pre-check ALL partitions for conflicts/dedup BEFORE staging any files on disk
            to_stage: list[tuple[PartitionKey, pl.DataFrame, str]] = []
            skipped_count = 0
            for tf_str, period_str, bucket_id, part_df in self._partition_frame(clean_df):
                pkey = PartitionKey(
                    layer=dataset.layer,
                    dataset_id=dataset.dataset_id,
                    dataset_version=dataset.dataset_version,
                    timeframe=Timeframe(tf_str),
                    adjustment_status=dataset.adjustment_status,
                    period=period_str,
                    bucket_id=bucket_id,
                )
                min_open = part_df["bar_open_time"].min()
                max_open = part_df["bar_open_time"].max()
                if not isinstance(min_open, datetime) or not isinstance(max_open, datetime):
                    raise WarehouseCorruptionError("Partition missing bar_open_time bounds.")
                net_df, is_noop = self._deduplicate_or_reject_against_committed(
                    part_df=part_df,
                    partition_key=pkey,
                    min_open=min_open,
                    max_open=max_open,
                )
                if is_noop:
                    skipped_count += 1
                else:
                    part_digest = _content_digest_sha256(net_df)
                    to_stage.append((pkey, net_df, part_digest))

            if not to_stage:
                return WarehouseWriteResult(
                    outcome=WriteOutcome.IDEMPOTENT_NOOP,
                    dataset=dataset,
                    files_skipped_idempotent=skipped_count,
                    quarantine_record=quarantine_record,
                    quarantined_rows_written=flagged_df.height if quarantine_record else 0,
                )

            batch_id = uuid.uuid4().hex
            self._catalog.register_staging_batch(
                PublicationBatchRecord(
                    batch_id=batch_id,
                    dataset_id=dataset.dataset_id,
                    dataset_version=dataset.dataset_version,
                    write_idempotency_key=write_idempotency_key,
                    batch_content_digest=batch_digest,
                    expected_file_count=len(to_stage),
                    bronze_artifact_id=bronze_artifact_id,
                    status=PublicationState.STAGING,
                    created_at_utc=now_utc,
                )
            )

            root = self._config.warehouse_root.resolve()
            staged_items: list[
                tuple[Path, Path, str, list[tuple[str, int, datetime, datetime]], int]
            ] = []

            # Phase A: write and register ALL staging files under batch_id (none visible in Silver)
            for idx, (pkey, net_df, part_digest) in enumerate(to_stage):
                self._catalog.ensure_partition(partition=pkey)
                min_open = net_df["bar_open_time"].min()
                max_open = net_df["bar_open_time"].max()
                min_close = net_df["bar_close_time"].min()
                max_close = net_df["bar_close_time"].max()
                if (
                    not isinstance(min_open, datetime)
                    or not isinstance(max_open, datetime)
                    or not isinstance(min_close, datetime)
                    or not isinstance(max_close, datetime)
                ):
                    raise WarehouseCorruptionError("Partition frame missing valid UTC bounds.")

                file_id = uuid.uuid4().hex
                staging_path = resolve_safe_path(
                    root, WarehouseLayer.STAGING.value, f"{file_id}.parquet.tmp"
                )
                target_path = resolve_safe_path(
                    root, *pkey.relative_dir_segments(), f"{file_id}.parquet"
                )
                staging_rel = staging_path.relative_to(root).as_posix()
                target_rel = target_path.relative_to(root).as_posix()

                staging_path.parent.mkdir(parents=True, exist_ok=True)
                net_df.write_parquet(
                    staging_path,
                    compression=self._config.compression.value,
                    row_group_size=self._config.row_group_size,
                )
                _fsync_file(staging_path)
                _fsync_dir(staging_path.parent)

                staged_schema = pl.read_parquet_schema(staging_path)
                if dict(staged_schema) != dict(CANDLE_POLARS_SCHEMA):
                    raise WarehouseCorruptionError("Staged Parquet schema drifted.")

                checksum = _sha256_file(staging_path)
                size_bytes = staging_path.stat().st_size

                if fault_hook is not None:
                    fault_hook("after_staging_write")
                    fault_hook(f"after_partition_stage:{idx}")

                staged_manifest = FileManifest(
                    file_id=file_id,
                    batch_id=batch_id,
                    dataset_id=dataset.dataset_id,
                    dataset_version=dataset.dataset_version,
                    partition_key=pkey.canonical_key,
                    layer=dataset.layer,
                    relative_path=target_rel,
                    staging_relative_path=staging_rel,
                    timeframe=pkey.timeframe,
                    source=dataset.source,
                    adjustment_status=dataset.adjustment_status,
                    candle_schema_version=dataset.candle_schema_version,
                    row_count=net_df.height,
                    min_bar_open_utc=min_open.astimezone(UTC),
                    max_bar_open_utc=max_open.astimezone(UTC),
                    min_bar_close_utc=min_close.astimezone(UTC),
                    max_bar_close_utc=max_close.astimezone(UTC),
                    file_size_bytes=size_bytes,
                    sha256_checksum=checksum,
                    content_digest=part_digest,
                    write_idempotency_key=write_idempotency_key,
                    validation_provenance=val_prov,
                    transformation_provenance=transformation_provenance,
                    publication_state=PublicationState.STAGING,
                    created_at_utc=now_utc,
                    published_at_utc=None,
                )
                self._catalog.register_staging_manifest(staged_manifest)
                staged_items.append(
                    (
                        staging_path,
                        target_path,
                        file_id,
                        _instrument_stats_from_df(net_df),
                        net_df.height,
                    )
                )

                if fault_hook is not None:
                    fault_hook("after_staging_manifest")
                    fault_hook(f"after_partition_manifest:{idx}")

            # Re-verify caller worker lease inside single-writer lock BEFORE touching Silver paths.
            if pre_publish_fence is not None:
                pre_publish_fence()

            # Phase B: move ALL staging files to final partition paths (still STAGING in SQLite)
            for idx, (staging_path, target_path, _fid, _stats, _rc) in enumerate(staged_items):
                target_path.parent.mkdir(parents=True, exist_ok=True)
                os.replace(staging_path, target_path)
                _fsync_dir(target_path.parent)
                if fault_hook is not None:
                    fault_hook(f"after_partial_publish:{idx}")

            if fault_hook is not None:
                fault_hook("after_file_publish")

            # Re-verify caller worker lease immediately before atomic catalog commit.
            if pre_publish_fence is not None:
                pre_publish_fence()

            # Phase C: single atomic SQLite commit across entire batch
            committed = self._catalog.commit_batch(
                batch_id=batch_id,
                published_at_utc=datetime.now(UTC),
                per_file_instrument_stats=[(fid, stats) for _, _, fid, stats, _ in staged_items],
            )
            clean_rows_written = sum(m.row_count for m in committed)

        return WarehouseWriteResult(
            outcome=WriteOutcome.PUBLISHED,
            batch_id=batch_id,
            dataset=dataset,
            lifecycle_state=DatasetLifecycleState.BUILDING,
            files_published=tuple(committed),
            files_skipped_idempotent=skipped_count,
            quarantine_record=quarantine_record,
            clean_rows_written=clean_rows_written,
            quarantined_rows_written=flagged_df.height if quarantine_record else 0,
        )

    def seal_dataset(self, *, dataset_id: str, dataset_version: str) -> DatasetSnapshot:
        """Verify integrity of all committed manifests and freeze dataset as `SEALED`."""
        safe_id = validate_safe_token(dataset_id, field_name="dataset_id")
        safe_ver = validate_safe_token(dataset_version, field_name="dataset_version")
        root = self._config.warehouse_root.resolve()

        with self._catalog.writer_lock():
            snap = self._catalog.get_dataset_snapshot(safe_id, safe_ver)
            if snap is None:
                raise CatalogError(f"Dataset {safe_id!r} version {safe_ver!r} does not exist.")
            if snap.health_state == DatasetHealthState.CORRUPTED:
                raise WarehouseCorruptionError(
                    f"Cannot seal CORRUPTED dataset {safe_id!r} version {safe_ver!r}."
                )

            pending_batches = self._catalog.list_staging_batches(
                dataset_id=safe_id, dataset_version=safe_ver
            )
            pending_manifests = self._catalog.list_manifests(
                dataset_id=safe_id,
                dataset_version=safe_ver,
                publication_states=(PublicationState.STAGING,),
            )
            if pending_batches or pending_manifests:
                raise WarehouseConflictError(
                    f"Cannot seal {safe_id!r} version {safe_ver!r} while STAGING writes remain."
                )

            committed = self._catalog.list_manifests(
                dataset_id=safe_id,
                dataset_version=safe_ver,
                publication_states=(PublicationState.COMMITTED,),
            )
            if not committed:
                raise WarehouseConflictError(
                    f"Cannot seal empty dataset {safe_id!r} version {safe_ver!r}."
                )

            for m in committed:
                target = resolve_safe_path(root, *m.relative_path.split("/"))
                if not target.is_file():
                    self._catalog.set_dataset_health_state(
                        safe_id, safe_ver, DatasetHealthState.CORRUPTED
                    )
                    raise WarehouseCorruptionError(
                        f"Missing committed file while sealing: {m.relative_path!r}"
                    )
                if target.stat().st_size != m.file_size_bytes:
                    self._catalog.set_dataset_health_state(
                        safe_id, safe_ver, DatasetHealthState.CORRUPTED
                    )
                    raise WarehouseCorruptionError(
                        f"File size mismatch while sealing: {m.relative_path!r}"
                    )
                if _sha256_file(target) != m.sha256_checksum:
                    self._catalog.set_dataset_health_state(
                        safe_id, safe_ver, DatasetHealthState.CORRUPTED
                    )
                    raise WarehouseCorruptionError(
                        f"Checksum mismatch while sealing: {m.relative_path!r}"
                    )
                if dict(pl.read_parquet_schema(target)) != dict(CANDLE_POLARS_SCHEMA):
                    self._catalog.set_dataset_health_state(
                        safe_id, safe_ver, DatasetHealthState.CORRUPTED
                    )
                    raise WarehouseCorruptionError(
                        f"Schema mismatch while sealing: {m.relative_path!r}"
                    )

            digest = _compute_snapshot_digest(committed)
            if snap.lifecycle_state == DatasetLifecycleState.SEALED:
                if snap.snapshot_digest != digest or snap.manifest_count != len(committed):
                    self._catalog.set_dataset_health_state(
                        safe_id, safe_ver, DatasetHealthState.CORRUPTED
                    )
                    raise WarehouseCorruptionError(
                        f"Sealed snapshot fingerprint drift detected for {safe_id!r} {safe_ver!r}."
                    )
                return snap

            return self._catalog.seal_dataset_record(
                dataset_id=safe_id,
                dataset_version=safe_ver,
                manifest_count=len(committed),
                snapshot_digest=digest,
                sealed_at_utc=datetime.now(UTC),
            )

    def get_quarantine_by_idempotency_key(
        self,
        *,
        dataset_id: str,
        dataset_version: str,
        write_idempotency_key: str,
    ) -> QuarantineRecord | None:
        """Return quarantine record linked to `write_idempotency_key`, if present."""
        return self._catalog.find_quarantine_by_idempotency_key(
            dataset_id=dataset_id,
            dataset_version=dataset_version,
            write_idempotency_key=write_idempotency_key,
        )

    def get_committed_batch_summary(
        self,
        *,
        dataset_id: str,
        dataset_version: str,
        write_idempotency_key: str,
    ) -> CommittedBatchSummary | None:
        """Return committed batch + manifest + quarantine summary by idempotency key."""
        batch = self._catalog.find_committed_batch_by_idempotency_key(
            dataset_id=dataset_id,
            dataset_version=dataset_version,
            write_idempotency_key=write_idempotency_key,
        )
        if batch is None:
            return None
        manifests = self._catalog.list_manifests_for_batch(batch.batch_id)
        if not manifests:
            return None
        quar = self._catalog.find_quarantine_by_idempotency_key(
            dataset_id=dataset_id,
            dataset_version=dataset_version,
            write_idempotency_key=write_idempotency_key,
        )
        total_rows = sum(m.row_count for m in manifests)
        min_open = min(m.min_bar_open_utc for m in manifests)
        max_close = max(m.max_bar_close_utc for m in manifests)
        return CommittedBatchSummary(
            batch=batch,
            manifests=tuple(manifests),
            total_published_rows=total_rows,
            min_bar_open_utc=min_open,
            max_bar_close_utc=max_close,
            quarantine_record=quar,
        )

    def _audit_integrity(self, *, persist_health_flags: bool) -> IntegrityReport:
        root = self._config.warehouse_root.resolve()
        now_utc = datetime.now(UTC)
        issues: list[IntegrityIssue] = []
        corrupted_datasets: set[tuple[str, str]] = set()

        committed = self._catalog.list_manifests(publication_states=(PublicationState.COMMITTED,))
        staging_rows = self._catalog.list_manifests(publication_states=(PublicationState.STAGING,))
        staging_batches = self._catalog.list_staging_batches()
        tracked_rel_paths = {m.relative_path for m in (*committed, *staging_rows)}
        tracked_staging_paths = {
            m.staging_relative_path for m in (*committed, *staging_rows) if m.staging_relative_path
        }

        for m in committed:
            target = resolve_safe_path(root, *m.relative_path.split("/"))
            if not target.is_file():
                corrupted_datasets.add((m.dataset_id, m.dataset_version))
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.MISSING_COMMITTED_FILE,
                        relative_path=m.relative_path,
                        file_id=m.file_id,
                        detail="Committed manifest points to missing Parquet file.",
                    )
                )
                continue
            actual_size = target.stat().st_size
            if actual_size != m.file_size_bytes:
                corrupted_datasets.add((m.dataset_id, m.dataset_version))
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.FILE_SIZE_MISMATCH,
                        relative_path=m.relative_path,
                        file_id=m.file_id,
                        detail=f"Expected {m.file_size_bytes} bytes, found {actual_size}.",
                    )
                )
                continue
            if _sha256_file(target) != m.sha256_checksum:
                corrupted_datasets.add((m.dataset_id, m.dataset_version))
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.CHECKSUM_MISMATCH,
                        relative_path=m.relative_path,
                        file_id=m.file_id,
                        detail="SHA-256 checksum mismatch against committed catalog manifest.",
                    )
                )

        # Evaluate STAGING batches holistically + any unbatched STAGING rows
        batched_ids = {b.batch_id for b in staging_batches}
        for batch in staging_batches:
            b_manifests = [m for m in staging_rows if m.batch_id == batch.batch_id]
            all_moved_valid = len(b_manifests) == batch.expected_file_count
            if all_moved_valid:
                for m in b_manifests:
                    target = resolve_safe_path(root, *m.relative_path.split("/"))
                    if not (
                        target.is_file()
                        and target.stat().st_size == m.file_size_bytes
                        and _sha256_file(target) == m.sha256_checksum
                    ):
                        all_moved_valid = False
                        break
            if all_moved_valid:
                for m in b_manifests:
                    issues.append(
                        IntegrityIssue(
                            issue_type=IntegrityIssueType.INTERRUPTED_STAGING_PUBLISHED,
                            relative_path=m.relative_path,
                            file_id=m.file_id,
                            detail=(f"Verified file in unfinalized batch {batch.batch_id}."),
                        )
                    )
            else:
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.INTERRUPTED_BATCH_INCOMPLETE,
                        relative_path=f"batch:{batch.batch_id}",
                        detail=(
                            f"Incomplete STAGING batch {batch.batch_id}: "
                            f"{len(b_manifests)}/{batch.expected_file_count} staged."
                        ),
                    )
                )

        for m in staging_rows:
            if m.batch_id in batched_ids:
                continue
            target = resolve_safe_path(root, *m.relative_path.split("/"))
            if (
                target.is_file()
                and target.stat().st_size == m.file_size_bytes
                and _sha256_file(target) == m.sha256_checksum
            ):
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.INTERRUPTED_STAGING_PUBLISHED,
                        relative_path=m.relative_path,
                        file_id=m.file_id,
                        detail="Published Parquet verified on disk while catalog remained STAGING.",
                    )
                )
            else:
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.INTERRUPTED_STAGING_UNPUBLISHED,
                        relative_path=m.staging_relative_path or m.relative_path,
                        file_id=m.file_id,
                        detail="Interrupted STAGING publication never finalized.",
                    )
                )

        for layer in (WarehouseLayer.SILVER, WarehouseLayer.GOLD):
            layer_dir = resolve_safe_path(root, layer.value)
            if not layer_dir.exists():
                continue
            for file_path in sorted(layer_dir.rglob("*.parquet")):
                rel = file_path.relative_to(root).as_posix()
                if rel not in tracked_rel_paths:
                    issues.append(
                        IntegrityIssue(
                            issue_type=IntegrityIssueType.ORPHAN_PUBLISHED_FILE,
                            relative_path=rel,
                            detail=(
                                "Parquet file exists under published layer without catalog row."
                            ),
                        )
                    )

        staging_dir = resolve_safe_path(root, WarehouseLayer.STAGING.value)
        staging_count = 0
        if staging_dir.exists():
            for file_path in sorted(staging_dir.rglob("*")):
                if not file_path.is_file() or file_path.name.startswith("."):
                    continue
                staging_count += 1
                rel = file_path.relative_to(root).as_posix()
                if rel not in tracked_staging_paths:
                    issues.append(
                        IntegrityIssue(
                            issue_type=IntegrityIssueType.ORPHAN_STAGING_FILE,
                            relative_path=rel,
                            detail="Unreferenced temporary file found in staging/.",
                        )
                    )

        for bronze_rec in self._catalog.list_bronze_artifacts():
            b_target = resolve_safe_path(root, *bronze_rec.relative_path.split("/"))
            if not b_target.is_file():
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.BRONZE_ARTIFACT_MISSING,
                        relative_path=bronze_rec.relative_path,
                        file_id=bronze_rec.artifact_id,
                        detail="Cataloged Bronze archival artifact is missing on disk.",
                    )
                )
            elif (
                b_target.stat().st_size != bronze_rec.byte_size
                or _sha256_file(b_target) != bronze_rec.payload_sha256
            ):
                issues.append(
                    IntegrityIssue(
                        issue_type=IntegrityIssueType.BRONZE_CHECKSUM_MISMATCH,
                        relative_path=bronze_rec.relative_path,
                        file_id=bronze_rec.artifact_id,
                        detail="Bronze archival artifact failed size or SHA-256 verification.",
                    )
                )

        if persist_health_flags and corrupted_datasets:
            for ds_id, ds_ver in sorted(corrupted_datasets):
                self._catalog.set_dataset_health_state(ds_id, ds_ver, DatasetHealthState.CORRUPTED)

        return IntegrityReport(
            checked_at_utc=now_utc,
            committed_files_checked=len(committed),
            staging_files_checked=staging_count,
            issues=tuple(issues),
        )

    def verify_integrity(self) -> IntegrityReport:
        """Audit manifests vs filesystem Parquet files and flag any corrupted datasets."""
        with self._catalog.writer_lock():
            return self._audit_integrity(persist_health_flags=True)

    def recover_interrupted_writes(self) -> RecoveryReport:
        """Non-destructively reconcile interrupted batches/manifests and orphan files."""
        root = self._config.warehouse_root.resolve()
        recovery_dir = resolve_safe_path(root, WarehouseLayer.QUARANTINE.value, "recovery")
        actions: list[RecoveryAction] = []

        with self._catalog.writer_lock():
            # 1. Reconcile STAGING batches atomically (all-or-nothing)
            for batch in self._catalog.list_staging_batches():
                b_manifests = self._catalog.list_manifests(batch_id=batch.batch_id)
                all_ready = len(b_manifests) == batch.expected_file_count
                per_file_stats: list[tuple[str, list[tuple[str, int, datetime, datetime]]]] = []
                if all_ready:
                    for m in b_manifests:
                        target = resolve_safe_path(root, *m.relative_path.split("/"))
                        if not (
                            target.is_file()
                            and target.stat().st_size == m.file_size_bytes
                            and _sha256_file(target) == m.sha256_checksum
                        ):
                            all_ready = False
                            break
                        df = pl.read_parquet(target).cast(CANDLE_POLARS_SCHEMA)
                        per_file_stats.append((m.file_id, _instrument_stats_from_df(df)))

                if all_ready:
                    committed = self._catalog.commit_batch(
                        batch_id=batch.batch_id,
                        published_at_utc=datetime.now(UTC),
                        per_file_instrument_stats=per_file_stats,
                    )
                    for m in committed:
                        actions.append(
                            RecoveryAction(
                                file_id=m.file_id,
                                batch_id=batch.batch_id,
                                action="PROMOTED_VERIFIED_STAGING_PUBLISH",
                                relative_path=m.relative_path,
                                detail="Verified complete batch SHA-256 & finalized COMMITTED.",
                            )
                        )
                else:
                    for m in b_manifests:
                        for candidate_rel in (m.relative_path, m.staging_relative_path):
                            if candidate_rel is None:
                                continue
                            src = resolve_safe_path(root, *candidate_rel.split("/"))
                            if src.is_file():
                                recovery_dir.mkdir(parents=True, exist_ok=True)
                                dest = resolve_safe_path(
                                    root,
                                    WarehouseLayer.QUARANTINE.value,
                                    "recovery",
                                    f"abandoned_batch_{batch.batch_id}_{m.file_id}_{src.name}",
                                )
                                os.replace(src, dest)
                    self._catalog.abandon_batch(batch.batch_id)
                    actions.append(
                        RecoveryAction(
                            batch_id=batch.batch_id,
                            action="MARKED_ABANDONED_STAGING",
                            relative_path=f"batch:{batch.batch_id}",
                            detail=(
                                "Marked incomplete multi-partition STAGING batch ABANDONED; "
                                "isolated partial files to quarantine/recovery/."
                            ),
                        )
                    )

            # 2. Handle remaining orphan / corrupted issues
            post_batch_report = self._audit_integrity(persist_health_flags=True)
            for issue in post_batch_report.issues:
                if (
                    issue.issue_type == IntegrityIssueType.INTERRUPTED_STAGING_UNPUBLISHED
                    and issue.file_id is not None
                ):
                    src = resolve_safe_path(root, *issue.relative_path.split("/"))
                    if src.is_file():
                        recovery_dir.mkdir(parents=True, exist_ok=True)
                        dest = resolve_safe_path(
                            root,
                            WarehouseLayer.QUARANTINE.value,
                            "recovery",
                            f"abandoned_{issue.file_id}_{src.name}",
                        )
                        os.replace(src, dest)
                    self._catalog.update_publication_state(
                        file_id=issue.file_id, state=PublicationState.ABANDONED
                    )
                    actions.append(
                        RecoveryAction(
                            file_id=issue.file_id,
                            action="MARKED_ABANDONED_STAGING",
                            relative_path=issue.relative_path,
                            detail="Marked STAGING manifest ABANDONED; preserved file.",
                        )
                    )
                elif issue.issue_type == IntegrityIssueType.ORPHAN_STAGING_FILE:
                    src = resolve_safe_path(root, *issue.relative_path.split("/"))
                    if src.is_file():
                        recovery_dir.mkdir(parents=True, exist_ok=True)
                        dest = resolve_safe_path(
                            root,
                            WarehouseLayer.QUARANTINE.value,
                            "recovery",
                            f"orphan_staging_{uuid.uuid4().hex[:8]}_{src.name}",
                        )
                        os.replace(src, dest)
                        actions.append(
                            RecoveryAction(
                                action="QUARANTINED_ORPHAN_STAGING_FILE",
                                relative_path=issue.relative_path,
                                detail=(
                                    f"Moved unreferenced staging file non-destructively to "
                                    f"{dest.name}."
                                ),
                            )
                        )
                elif issue.issue_type == IntegrityIssueType.ORPHAN_PUBLISHED_FILE:
                    src = resolve_safe_path(root, *issue.relative_path.split("/"))
                    if src.is_file():
                        recovery_dir.mkdir(parents=True, exist_ok=True)
                        dest = resolve_safe_path(
                            root,
                            WarehouseLayer.QUARANTINE.value,
                            "recovery",
                            f"orphan_pub_{uuid.uuid4().hex[:8]}_{src.name}",
                        )
                        os.replace(src, dest)
                        actions.append(
                            RecoveryAction(
                                action="QUARANTINED_ORPHAN_PUBLISHED_FILE",
                                relative_path=issue.relative_path,
                                detail=(
                                    f"Isolated uncatalogued file to quarantine/recovery/{dest.name}"
                                    " without deletion."
                                ),
                            )
                        )
                else:
                    actions.append(
                        RecoveryAction(
                            file_id=issue.file_id,
                            action="FLAGGED_UNRECOVERABLE_CORRUPTION",
                            relative_path=issue.relative_path,
                            detail=f"Manual inspection required: {issue.issue_type.value}",
                        )
                    )

            post_report = self._audit_integrity(persist_health_flags=True)

        return RecoveryReport(
            executed_at_utc=datetime.now(UTC),
            actions=tuple(actions),
            remaining_issues=post_report.issues,
        )
