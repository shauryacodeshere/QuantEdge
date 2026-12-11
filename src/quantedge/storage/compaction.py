"""Bounded-memory Silver Parquet compaction and logical equivalence verification.

This module implements Phase 1C.5A dataset compaction:
- Deterministic compaction planning grouped by existing compatible partitions
  (`layer / dataset_id / timeframe / adjustment_status / period / bucket_id`).
- Bounded-memory per-group merging into a **new** destination dataset version
  with explicit `parent_version` lineage (`inherits_parent_records=False`).
- Preservation of all canonical columns, availability semantics, quality flags,
  reference-snapshot links, and `GovernanceStatus` metadata.
- Independent logical equivalence verification prior to sealing the destination
  snapshot (physical Parquet checksums and snapshot digests change; logical
  candle records and provenance must remain identical).
"""

from __future__ import annotations

import hashlib
import json
import time
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal

import duckdb
import polars as pl
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    AdjustmentStatus,
    ExchangeCalendar,
    InstrumentRegistry,
    Timeframe,
)
from quantedge.storage.contracts import (
    DatasetHealthState,
    DatasetIdentity,
    DatasetLifecycleState,
    DatasetSnapshot,
    FileManifest,
    GovernanceStatus,
    PublicationState,
    WarehouseLayer,
    WriteOutcome,
    resolve_safe_path,
    validate_safe_token,
)
from quantedge.storage.exceptions import (
    WarehouseConfigError,
    WarehouseConflictError,
    WarehouseCorruptionError,
)
from quantedge.storage.warehouse import HistoricalWarehouse, _sha256_file

_EQUIVALENCE_KEY_COLS = (
    "instrument_id",
    "timeframe",
    "bar_open_time",
    "bar_close_time",
    "adjustment_status",
)
_COMPACTION_MEMORY_EXPANSION_FACTOR = 6
_BYTES_PER_ROW_CONSERVATIVE = 220


class CompactionActionType(StrEnum):
    """Per-group action selected by the deterministic compaction planner."""

    MERGE_GROUP = "MERGE_GROUP"
    CARRY_FORWARD = "CARRY_FORWARD"


class CompactionOutcome(StrEnum):
    """Terminal result state emitted by `compact_sealed_dataset`."""

    DRY_RUN_PLANNED = "DRY_RUN_PLANNED"
    COMPACTED_AND_SEALED = "COMPACTED_AND_SEALED"
    IDEMPOTENT_NOOP = "IDEMPOTENT_NOOP"


class CompactionPolicyConfig(BaseModel):
    """Validated bounded-memory and file-sizing policy for dataset compaction."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    target_file_size_bytes: int = Field(default=32 * 1024 * 1024, ge=1_024, le=1_073_741_824)
    min_eligible_file_count: int = Field(default=2, ge=2, le=10_000)
    max_input_batch_bytes: int = Field(default=128 * 1024 * 1024, ge=4_096, le=2_147_483_648)
    max_input_file_count: int = Field(default=500, ge=2, le=50_000)
    max_memory_budget_bytes: int = Field(
        default=512 * 1024 * 1024, ge=1 * 1024 * 1024, le=4 * 1024 * 1024 * 1024
    )
    dry_run: bool = Field(default=False)

    @model_validator(mode="after")
    def _validate_bounds(self) -> CompactionPolicyConfig:
        if self.target_file_size_bytes > self.max_input_batch_bytes:
            raise ValueError(
                "target_file_size_bytes cannot exceed max_input_batch_bytes "
                f"({self.target_file_size_bytes} > {self.max_input_batch_bytes})."
            )
        if self.max_input_batch_bytes > self.max_memory_budget_bytes:
            raise ValueError(
                "max_input_batch_bytes cannot exceed max_memory_budget_bytes "
                f"({self.max_input_batch_bytes} > {self.max_memory_budget_bytes})."
            )
        return self


class CompactionGroupPlan(BaseModel):
    """One bounded-memory file-group execution unit inside a compatible partition."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    step_id: str = Field(min_length=12, max_length=64)
    action: CompactionActionType
    partition_key: str
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus
    source: str
    input_file_ids: tuple[str, ...]
    input_file_count: int = Field(ge=1)
    input_total_bytes: int = Field(ge=1)
    input_total_rows: int = Field(ge=1)
    estimated_output_files: Literal[1] = Field(default=1)
    estimated_in_memory_bytes: int = Field(ge=1)


class PartitionCompactionPlan(BaseModel):
    """Deterministic compaction plan for one `(timeframe, adj, period, bucket)` partition."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    partition_key: str
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus
    source: str
    eligible_for_merge: bool
    reason: str
    input_file_count: int = Field(ge=1)
    input_total_bytes: int = Field(ge=1)
    input_total_rows: int = Field(ge=1)
    estimated_output_files: int = Field(ge=1)
    groups: tuple[CompactionGroupPlan, ...]


class CompactionPlan(BaseModel):
    """Immutable dry-run or execution plan across an entire sealed Silver dataset."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_digest: str = Field(min_length=64, max_length=64)
    dataset_id: str
    source_version: str
    destination_version: str
    source_snapshot_digest: str
    source_lifecycle_state: DatasetLifecycleState
    source_health_state: DatasetHealthState
    adjustment_status: AdjustmentStatus
    source: str
    candle_schema_version: str
    instrument_buckets: int = Field(ge=1)
    daily_buckets: int = Field(ge=1)
    policy: CompactionPolicyConfig
    dry_run: bool
    partitions_total: int = Field(ge=1)
    partitions_eligible_for_merge: int = Field(ge=0)
    partitions_carried_forward: int = Field(ge=0)
    estimated_files_before: int = Field(ge=1)
    estimated_files_after: int = Field(ge=1)
    estimated_file_reduction: int = Field(ge=0)
    total_rows: int = Field(ge=1)
    total_input_bytes: int = Field(ge=1)
    estimate_disclaimer: str = Field(
        default=(
            "Estimated file-count reduction only; actual Parquet output sizes depend on "
            "ZSTD compression and row-group layout after execution."
        )
    )
    partition_plans: tuple[PartitionCompactionPlan, ...]

    @field_validator("dataset_id", "source_version", "destination_version", "source")
    @classmethod
    def _validate_tokens(cls, value: str, info: Any) -> str:
        return validate_safe_token(value, field_name=str(info.field_name))


class EquivalenceVerificationReport(BaseModel):
    """Audit report proving source and destination versions share identical logical candles."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    equivalent: bool
    dataset_id: str
    source_version: str
    target_version: str
    verified_at_utc: datetime
    schema_matched: bool
    source_row_count: int = Field(ge=0)
    target_row_count: int = Field(ge=0)
    source_unique_key_count: int = Field(ge=0)
    target_unique_key_count: int = Field(ge=0)
    source_duplicate_keys: int = Field(ge=0)
    target_duplicate_keys: int = Field(ge=0)
    source_instrument_count: int = Field(ge=0)
    target_instrument_count: int = Field(ge=0)
    source_min_bar_open_utc: datetime | None = Field(default=None)
    target_min_bar_open_utc: datetime | None = Field(default=None)
    source_max_bar_close_utc: datetime | None = Field(default=None)
    target_max_bar_close_utc: datetime | None = Field(default=None)
    source_adjustment_statuses: tuple[AdjustmentStatus, ...]
    target_adjustment_statuses: tuple[AdjustmentStatus, ...]
    source_sources: tuple[str, ...]
    target_sources: tuple[str, ...]
    source_logical_digest: str = Field(min_length=64, max_length=64)
    target_logical_digest: str = Field(min_length=64, max_length=64)
    multiset_diff_row_count: int = Field(ge=0)
    mismatch_reasons: tuple[str, ...]


class CompactionResult(BaseModel):
    """End-to-end outcome of compaction planning, execution, and equivalence checks."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    outcome: CompactionOutcome
    plan: CompactionPlan
    destination_snapshot: DatasetSnapshot | None = Field(default=None)
    equivalence_report: EquivalenceVerificationReport | None = Field(default=None)
    steps_executed: int = Field(ge=0)
    steps_skipped_idempotent: int = Field(ge=0)
    measured_files_before: int | None = Field(default=None)
    measured_files_after: int | None = Field(default=None)
    measured_bytes_before: int | None = Field(default=None)
    measured_bytes_after: int | None = Field(default=None)
    runtime_seconds: float | None = Field(default=None)


def _canonical_json_digest(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def _estimate_memory_bytes(manifests: Sequence[FileManifest]) -> int:
    total_bytes = sum(m.file_size_bytes for m in manifests)
    total_rows = sum(m.row_count for m in manifests)
    return max(
        total_bytes * _COMPACTION_MEMORY_EXPANSION_FACTOR,
        total_rows * _BYTES_PER_ROW_CONSERVATIVE,
    )


def _validate_compaction_source_snapshot(
    warehouse: HistoricalWarehouse,
    *,
    dataset_id: str,
    source_version: str,
    destination_version: str,
) -> tuple[DatasetSnapshot, list[FileManifest]]:
    validate_safe_token(dataset_id, field_name="dataset_id")
    validate_safe_token(source_version, field_name="source_version")
    validate_safe_token(destination_version, field_name="destination_version")

    if source_version == destination_version:
        raise WarehouseConflictError(
            "Compaction requires a distinct destination_version; cannot overwrite "
            f"source_version {source_version!r} in place."
        )

    catalog = warehouse.catalog
    snap = catalog.get_dataset_snapshot(dataset_id, source_version)
    if snap is None:
        raise WarehouseConflictError(
            f"Source dataset {dataset_id!r} version {source_version!r} does not exist."
        )
    if snap.layer != WarehouseLayer.SILVER:
        raise WarehouseConflictError(
            f"Compaction supports SILVER datasets only, got {snap.layer.value!r}."
        )
    if snap.lifecycle_state != DatasetLifecycleState.SEALED:
        raise WarehouseConflictError(
            f"Compaction requires a SEALED source dataset; {dataset_id!r}@{source_version!r} "
            f"is {snap.lifecycle_state.value}."
        )
    if snap.health_state != DatasetHealthState.HEALTHY:
        raise WarehouseCorruptionError(
            f"Source dataset {dataset_id!r}@{source_version!r} is {snap.health_state.value}; "
            "refusing to compact corrupted data."
        )
    if snap.snapshot_digest is None:
        raise WarehouseCorruptionError(
            f"Sealed source dataset {dataset_id!r}@{source_version!r} lacks snapshot_digest."
        )

    cfg = warehouse.config
    if snap.instrument_buckets != cfg.instrument_buckets or snap.daily_buckets != cfg.daily_buckets:
        raise WarehouseConfigError(
            "Warehouse partition configuration does not match source dataset snapshot "
            f"(snapshot buckets=({snap.instrument_buckets}, {snap.daily_buckets}), "
            f"warehouse config=({cfg.instrument_buckets}, {cfg.daily_buckets}))."
        )

    if catalog.list_staging_batches(dataset_id=dataset_id, dataset_version=source_version):
        raise WarehouseCorruptionError(
            f"Source dataset {dataset_id!r}@{source_version!r} has unrecovered STAGING batches."
        )

    manifests = catalog.list_manifests(
        dataset_id=dataset_id,
        dataset_version=source_version,
        publication_states=(PublicationState.COMMITTED,),
    )
    if not manifests:
        raise WarehouseConflictError(
            f"Source dataset {dataset_id!r}@{source_version!r} has zero committed manifests."
        )

    return snap, manifests


def _verify_source_manifests_checksum(
    warehouse: HistoricalWarehouse, manifests: Sequence[FileManifest]
) -> None:
    root = warehouse.config.warehouse_root.resolve()
    for m in manifests:
        path = resolve_safe_path(root, *m.relative_path.split("/"))
        if not path.is_file():
            raise WarehouseCorruptionError(
                f"Source file missing on disk during compaction pre-check: {m.relative_path!r}."
            )
        actual_size = path.stat().st_size
        if actual_size != m.file_size_bytes:
            raise WarehouseCorruptionError(
                f"Source file size mismatch for {m.relative_path!r}: "
                f"expected {m.file_size_bytes}, found {actual_size}."
            )
        if _sha256_file(path) != m.sha256_checksum:
            raise WarehouseCorruptionError(
                f"Source SHA-256 mismatch for {m.relative_path!r} (file_id={m.file_id})."
            )


def _split_partition_into_groups(
    *,
    partition_key: str,
    manifests: list[FileManifest],
    policy: CompactionPolicyConfig,
    action: CompactionActionType,
) -> tuple[CompactionGroupPlan, ...]:
    ordered = sorted(manifests, key=lambda m: (m.min_bar_open_utc, m.file_id))
    for m in ordered:
        single_mem = _estimate_memory_bytes((m,))
        if m.file_size_bytes > policy.max_input_batch_bytes or (
            single_mem > policy.max_memory_budget_bytes
        ):
            raise WarehouseConfigError(
                f"Manifest {m.file_id} in partition {partition_key!r} exceeds configured batch "
                f"or memory budget (bytes={m.file_size_bytes}, est_mem={single_mem}, "
                f"max_batch={policy.max_input_batch_bytes}, "
                f"max_mem={policy.max_memory_budget_bytes})."
            )

    if action == CompactionActionType.CARRY_FORWARD:
        groups_raw = [[m] for m in ordered]
    else:
        groups_raw = []
        current: list[FileManifest] = []
        for m in ordered:
            candidate = [*current, m]
            cand_bytes = sum(x.file_size_bytes for x in candidate)
            cand_mem = _estimate_memory_bytes(candidate)
            exceeds_limits = (
                cand_bytes > policy.target_file_size_bytes
                or cand_bytes > policy.max_input_batch_bytes
                or len(candidate) > policy.max_input_file_count
                or cand_mem > policy.max_memory_budget_bytes
            )
            if current and exceeds_limits:
                groups_raw.append(current)
                current = [m]
            else:
                current = candidate
        if current:
            groups_raw.append(current)

    group_plans: list[CompactionGroupPlan] = []
    for batch in groups_raw:
        file_ids = tuple(x.file_id for x in batch)
        step_id = _canonical_json_digest({"partition_key": partition_key, "file_ids": file_ids})[
            :24
        ]
        head = batch[0]
        group_plans.append(
            CompactionGroupPlan(
                step_id=step_id,
                action=CompactionActionType.MERGE_GROUP if len(batch) > 1 else action,
                partition_key=partition_key,
                timeframe=head.timeframe,
                adjustment_status=head.adjustment_status,
                source=head.source,
                input_file_ids=file_ids,
                input_file_count=len(batch),
                input_total_bytes=sum(x.file_size_bytes for x in batch),
                input_total_rows=sum(x.row_count for x in batch),
                estimated_output_files=1,
                estimated_in_memory_bytes=_estimate_memory_bytes(batch),
            )
        )
    return tuple(group_plans)


def plan_dataset_compaction(
    warehouse: HistoricalWarehouse,
    *,
    dataset_id: str,
    source_version: str,
    destination_version: str,
    policy: CompactionPolicyConfig | None = None,
) -> CompactionPlan:
    """Create a deterministic, bounded-memory compaction plan for a sealed Silver dataset.

    Compatible files are grouped strictly within each existing partition key
    (`timeframe / adjustment_status / period / bucket_id`). Files from different
    timeframes, adjustment conventions, periods, or instrument buckets are never merged.
    Singleton or below-threshold partitions are planned as `CARRY_FORWARD` steps so the
    resulting destination snapshot remains logically complete and self-contained.
    """
    cfg = policy or CompactionPolicyConfig()
    snap, manifests = _validate_compaction_source_snapshot(
        warehouse,
        dataset_id=dataset_id,
        source_version=source_version,
        destination_version=destination_version,
    )

    by_partition: dict[str, list[FileManifest]] = defaultdict(list)
    for m in manifests:
        if (
            m.source != snap.source
            or m.adjustment_status != snap.adjustment_status
            or m.candle_schema_version != snap.candle_schema_version
        ):
            raise WarehouseConflictError(
                f"Incompatible manifest {m.file_id} metadata inside {dataset_id}@{source_version}."
            )
        by_partition[m.partition_key].append(m)

    partition_plans: list[PartitionCompactionPlan] = []
    for pkey in sorted(by_partition.keys()):
        part_manifests = by_partition[pkey]
        distinct_tf = {m.timeframe for m in part_manifests}
        distinct_adj = {m.adjustment_status for m in part_manifests}
        distinct_src = {m.source for m in part_manifests}
        if len(distinct_tf) > 1 or len(distinct_adj) > 1 or len(distinct_src) > 1:
            raise WarehouseConflictError(
                f"Partition {pkey!r} contains mixed metadata; refusing unsafe compaction."
            )

        eligible = len(part_manifests) >= cfg.min_eligible_file_count
        action = (
            CompactionActionType.MERGE_GROUP if eligible else CompactionActionType.CARRY_FORWARD
        )
        groups = _split_partition_into_groups(
            partition_key=pkey, manifests=part_manifests, policy=cfg, action=action
        )
        reason = (
            f"Eligible: {len(part_manifests)} files >= min_eligible_file_count "
            f"({cfg.min_eligible_file_count}); merging into {len(groups)} group(s)."
            if eligible
            else f"Carried forward unchanged: {len(part_manifests)} file(s) < "
            f"min_eligible_file_count ({cfg.min_eligible_file_count})."
        )
        head = part_manifests[0]
        partition_plans.append(
            PartitionCompactionPlan(
                partition_key=pkey,
                timeframe=head.timeframe,
                adjustment_status=head.adjustment_status,
                source=head.source,
                eligible_for_merge=eligible,
                reason=reason,
                input_file_count=len(part_manifests),
                input_total_bytes=sum(m.file_size_bytes for m in part_manifests),
                input_total_rows=sum(m.row_count for m in part_manifests),
                estimated_output_files=len(groups),
                groups=groups,
            )
        )

    files_before = sum(p.input_file_count for p in partition_plans)
    files_after = sum(p.estimated_output_files for p in partition_plans)
    total_rows = sum(p.input_total_rows for p in partition_plans)
    total_bytes = sum(p.input_total_bytes for p in partition_plans)

    plan_digest = _canonical_json_digest(
        {
            "dataset_id": dataset_id,
            "source_version": source_version,
            "destination_version": destination_version,
            "source_snapshot_digest": snap.snapshot_digest,
            "policy": cfg.model_dump(mode="json", exclude={"dry_run"}),
            "groups": [g.step_id for p in partition_plans for g in p.groups],
        }
    )

    if snap.snapshot_digest is None:
        raise WarehouseCorruptionError("Source snapshot missing snapshot_digest.")

    return CompactionPlan(
        plan_digest=plan_digest,
        dataset_id=dataset_id,
        source_version=source_version,
        destination_version=destination_version,
        source_snapshot_digest=snap.snapshot_digest,
        source_lifecycle_state=snap.lifecycle_state,
        source_health_state=snap.health_state,
        adjustment_status=snap.adjustment_status,
        source=snap.source,
        candle_schema_version=snap.candle_schema_version,
        instrument_buckets=snap.instrument_buckets,
        daily_buckets=snap.daily_buckets,
        policy=cfg,
        dry_run=cfg.dry_run,
        partitions_total=len(partition_plans),
        partitions_eligible_for_merge=sum(1 for p in partition_plans if p.eligible_for_merge),
        partitions_carried_forward=sum(1 for p in partition_plans if not p.eligible_for_merge),
        estimated_files_before=files_before,
        estimated_files_after=files_after,
        estimated_file_reduction=max(0, files_before - files_after),
        total_rows=total_rows,
        total_input_bytes=total_bytes,
        partition_plans=tuple(partition_plans),
    )


def _duckdb_logical_profile(
    file_paths: Sequence[str], *, memory_budget_bytes: int
) -> tuple[
    int,
    int,
    int,
    datetime | None,
    datetime | None,
    tuple[AdjustmentStatus, ...],
    tuple[str, ...],
    str,
]:
    if not file_paths:
        empty_digest = _canonical_json_digest([])
        return 0, 0, 0, None, None, (), (), empty_digest

    limit_mb = max(32, memory_budget_bytes // (1024 * 1024))
    conn = duckdb.connect(database=":memory:")
    try:
        conn.execute(f"SET memory_limit = '{limit_mb}MB'")
        conn.execute("SET threads = 2")
        conn.execute("SET TimeZone = 'UTC'")

        key_summary_sql = (
            "SELECT "
            "  COUNT(*)::BIGINT AS total_rows, "
            "  COUNT(DISTINCT (instrument_id, timeframe, epoch_us(bar_open_time), "
            "    epoch_us(bar_close_time), adjustment_status))::BIGINT AS unique_keys, "
            "  COUNT(DISTINCT instrument_id)::BIGINT AS inst_count, "
            "  MIN(epoch_us(bar_open_time))::BIGINT AS min_open_us, "
            "  MAX(epoch_us(bar_close_time))::BIGINT AS max_close_us "
            "FROM read_parquet(?)"
        )
        summary_row = conn.execute(key_summary_sql, [list(file_paths)]).fetchone()
        if summary_row is None:
            raise WarehouseCorruptionError("DuckDB equivalence summary returned no row.")
        total_rows = int(summary_row[0])
        unique_keys = int(summary_row[1])
        inst_count = int(summary_row[2])
        min_open_dt = (
            datetime.fromtimestamp(int(summary_row[3]) / 1_000_000, tz=UTC)
            if summary_row[3] is not None
            else None
        )
        max_close_dt = (
            datetime.fromtimestamp(int(summary_row[4]) / 1_000_000, tz=UTC)
            if summary_row[4] is not None
            else None
        )

        adj_rows = conn.execute(
            "SELECT DISTINCT adjustment_status FROM read_parquet(?) ORDER BY adjustment_status",
            [list(file_paths)],
        ).fetchall()
        adj_statuses = tuple(AdjustmentStatus(str(r[0])) for r in adj_rows)

        src_rows = conn.execute(
            "SELECT DISTINCT source FROM read_parquet(?) ORDER BY source",
            [list(file_paths)],
        ).fetchall()
        sources = tuple(str(r[0]) for r in src_rows)

        per_inst_sql = (
            "SELECT "
            "  instrument_id, "
            "  timeframe, "
            "  adjustment_status, "
            "  COUNT(*)::BIGINT AS row_cnt, "
            "  MIN(epoch_us(bar_open_time))::BIGINT AS min_open_us, "
            "  MAX(epoch_us(bar_close_time))::BIGINT AS max_close_us, "
            "  SUM(open)::HUGEINT AS sum_open, "
            "  SUM(high)::HUGEINT AS sum_high, "
            "  SUM(low)::HUGEINT AS sum_low, "
            "  SUM(close)::HUGEINT AS sum_close, "
            "  SUM(COALESCE(volume, 0))::HUGEINT AS sum_vol, "
            "  COUNT(volume)::BIGINT AS non_null_vol_cnt, "
            "  COUNT(availability_time)::BIGINT AS avail_cnt, "
            "  CAST(BIT_XOR(hash("
            "    instrument_id, timeframe, "
            "    epoch_us(bar_open_time), epoch_us(bar_close_time), epoch_us(event_time), "
            "    epoch_us(availability_time), availability_source, "
            "    epoch_us(ingestion_time), timestamp_provenance, "
            "    open, high, low, close, volume, "
            "    source, adjustment_status, is_complete, schema_version, "
            "    list_sort(quality_flags)"
            "  )) AS VARCHAR) AS xor_hash, "
            "  CAST(SUM(CAST(hash("
            "    instrument_id, timeframe, "
            "    epoch_us(bar_open_time), epoch_us(bar_close_time), epoch_us(event_time), "
            "    epoch_us(availability_time), availability_source, "
            "    epoch_us(ingestion_time), timestamp_provenance, "
            "    open, high, low, close, volume, "
            "    source, adjustment_status, is_complete, schema_version, "
            "    list_sort(quality_flags)"
            "  ) AS HUGEINT)) AS VARCHAR) AS sum_hash "
            "FROM read_parquet(?) "
            "GROUP BY instrument_id, timeframe, adjustment_status "
            "ORDER BY instrument_id, timeframe, adjustment_status"
        )
        per_inst_rows = conn.execute(per_inst_sql, [list(file_paths)]).fetchall()
        digest_payload = [
            {
                "instrument_id": str(r[0]),
                "timeframe": str(r[1]),
                "adjustment_status": str(r[2]),
                "row_cnt": int(r[3]),
                "min_open_us": int(r[4]),
                "max_close_us": int(r[5]),
                "sum_open": str(r[6]),
                "sum_high": str(r[7]),
                "sum_low": str(r[8]),
                "sum_close": str(r[9]),
                "sum_vol": str(r[10]),
                "non_null_vol_cnt": int(r[11]),
                "avail_cnt": int(r[12]),
                "xor_hash": str(r[13]),
                "sum_hash": str(r[14]),
            }
            for r in per_inst_rows
        ]
        logical_digest = _canonical_json_digest(digest_payload)
    finally:
        conn.close()

    return (
        total_rows,
        unique_keys,
        inst_count,
        min_open_dt,
        max_close_dt,
        adj_statuses,
        sources,
        logical_digest,
    )


def _duckdb_multiset_diff_count(
    src_paths: Sequence[str], dst_paths: Sequence[str], *, memory_budget_bytes: int
) -> int:
    if not src_paths or not dst_paths:
        return -1
    limit_mb = max(32, memory_budget_bytes // (1024 * 1024))
    conn = duckdb.connect(database=":memory:")
    try:
        conn.execute(f"SET memory_limit = '{limit_mb}MB'")
        conn.execute("SET threads = 2")
        conn.execute("SET TimeZone = 'UTC'")
        forward_diff = conn.execute(
            "SELECT COUNT(*)::BIGINT FROM ("
            "  (SELECT instrument_id, timeframe, epoch_us(bar_open_time) AS o, "
            "   epoch_us(bar_close_time) AS c, epoch_us(event_time) AS e, "
            "   epoch_us(availability_time) AS a, availability_source, "
            "   epoch_us(ingestion_time) AS ing, timestamp_provenance, "
            "   open, high, low, close, volume, source, adjustment_status, "
            "   is_complete, schema_version, list_sort(quality_flags) AS qf "
            "   FROM read_parquet(?)) "
            "  EXCEPT ALL "
            "  (SELECT instrument_id, timeframe, epoch_us(bar_open_time) AS o, "
            "   epoch_us(bar_close_time) AS c, epoch_us(event_time) AS e, "
            "   epoch_us(availability_time) AS a, availability_source, "
            "   epoch_us(ingestion_time) AS ing, timestamp_provenance, "
            "   open, high, low, close, volume, source, adjustment_status, "
            "   is_complete, schema_version, list_sort(quality_flags) AS qf "
            "   FROM read_parquet(?))"
            ")",
            [list(src_paths), list(dst_paths)],
        ).fetchone()
        reverse_diff = conn.execute(
            "SELECT COUNT(*)::BIGINT FROM ("
            "  (SELECT instrument_id, timeframe, epoch_us(bar_open_time) AS o, "
            "   epoch_us(bar_close_time) AS c, epoch_us(event_time) AS e, "
            "   epoch_us(availability_time) AS a, availability_source, "
            "   epoch_us(ingestion_time) AS ing, timestamp_provenance, "
            "   open, high, low, close, volume, source, adjustment_status, "
            "   is_complete, schema_version, list_sort(quality_flags) AS qf "
            "   FROM read_parquet(?)) "
            "  EXCEPT ALL "
            "  (SELECT instrument_id, timeframe, epoch_us(bar_open_time) AS o, "
            "   epoch_us(bar_close_time) AS c, epoch_us(event_time) AS e, "
            "   epoch_us(availability_time) AS a, availability_source, "
            "   epoch_us(ingestion_time) AS ing, timestamp_provenance, "
            "   open, high, low, close, volume, source, adjustment_status, "
            "   is_complete, schema_version, list_sort(quality_flags) AS qf "
            "   FROM read_parquet(?))"
            ")",
            [list(dst_paths), list(src_paths)],
        ).fetchone()
        f_cnt = int(forward_diff[0]) if forward_diff is not None else -1
        r_cnt = int(reverse_diff[0]) if reverse_diff is not None else -1
        return f_cnt + r_cnt
    finally:
        conn.close()


def _verify_all_parquet_schemas(paths: Sequence[Path]) -> bool:
    expected = dict(CANDLE_POLARS_SCHEMA)
    return all(dict(pl.read_parquet_schema(path)) == expected for path in paths)


def verify_logical_equivalence(
    warehouse: HistoricalWarehouse,
    *,
    dataset_id: str,
    source_version: str,
    target_version: str,
    memory_budget_bytes: int = 512 * 1024 * 1024,
) -> EquivalenceVerificationReport:
    """Verify source and target Silver dataset versions are logically identical.

    Checks schema equality across all files, file existence + SHA-256 integrity,
    row counts, unique logical candle keys, instrument coverage, timestamp
    boundaries, adjustment status and source sets, order-independent canonical
    per-instrument XOR/SUM digests, and full DuckDB multiset `EXCEPT ALL` equality.
    """
    validate_safe_token(dataset_id, field_name="dataset_id")
    validate_safe_token(source_version, field_name="source_version")
    validate_safe_token(target_version, field_name="target_version")

    catalog = warehouse.catalog
    src_manifests = catalog.list_manifests(
        dataset_id=dataset_id,
        dataset_version=source_version,
        publication_states=(PublicationState.COMMITTED,),
    )
    dst_manifests = catalog.list_manifests(
        dataset_id=dataset_id,
        dataset_version=target_version,
        publication_states=(PublicationState.COMMITTED,),
    )
    if not src_manifests:
        raise WarehouseConflictError(
            f"Source dataset {dataset_id!r}@{source_version!r} has zero committed manifests."
        )
    if not dst_manifests:
        raise WarehouseConflictError(
            f"Target dataset {dataset_id!r}@{target_version!r} has zero committed manifests."
        )

    _verify_source_manifests_checksum(warehouse, src_manifests)
    _verify_source_manifests_checksum(warehouse, dst_manifests)

    root = warehouse.config.warehouse_root.resolve()
    src_paths = [resolve_safe_path(root, *m.relative_path.split("/")) for m in src_manifests]
    dst_paths = [resolve_safe_path(root, *m.relative_path.split("/")) for m in dst_manifests]

    schema_matched = _verify_all_parquet_schemas(src_paths) and _verify_all_parquet_schemas(
        dst_paths
    )
    src_str = [str(p) for p in src_paths]
    dst_str = [str(p) for p in dst_paths]

    src_prof = _duckdb_logical_profile(src_str, memory_budget_bytes=memory_budget_bytes)
    dst_prof = _duckdb_logical_profile(dst_str, memory_budget_bytes=memory_budget_bytes)

    (
        src_rows,
        src_keys,
        src_insts,
        src_min_open,
        src_max_close,
        src_adjs,
        src_sources,
        src_digest,
    ) = src_prof
    (
        dst_rows,
        dst_keys,
        dst_insts,
        dst_min_open,
        dst_max_close,
        dst_adjs,
        dst_sources,
        dst_digest,
    ) = dst_prof

    diff_rows = _duckdb_multiset_diff_count(
        src_str, dst_str, memory_budget_bytes=memory_budget_bytes
    )

    reasons: list[str] = []
    if not schema_matched:
        reasons.append("Canonical Parquet schema mismatch detected.")
    if src_rows != dst_rows:
        reasons.append(f"Row count mismatch: source={src_rows}, target={dst_rows}.")
    if src_keys != src_rows:
        reasons.append(f"Source contains duplicate logical keys ({src_rows - src_keys}).")
    if dst_keys != dst_rows:
        reasons.append(f"Target contains duplicate logical keys ({dst_rows - dst_keys}).")
    if src_keys != dst_keys:
        reasons.append(f"Unique key count mismatch: source={src_keys}, target={dst_keys}.")
    if src_insts != dst_insts:
        reasons.append(f"Instrument count mismatch: source={src_insts}, target={dst_insts}.")
    if src_min_open != dst_min_open or src_max_close != dst_max_close:
        reasons.append("Time boundary mismatch between source and target versions.")
    if src_adjs != dst_adjs:
        reasons.append(f"Adjustment status mismatch: source={src_adjs}, target={dst_adjs}.")
    if src_sources != dst_sources:
        reasons.append(f"Source provenance mismatch: source={src_sources}, target={dst_sources}.")
    if src_digest != dst_digest:
        reasons.append("Order-independent canonical content digest mismatch.")
    if diff_rows != 0:
        reasons.append(f"Exact canonical multiset diff count is non-zero ({diff_rows}).")

    return EquivalenceVerificationReport(
        equivalent=(len(reasons) == 0),
        dataset_id=dataset_id,
        source_version=source_version,
        target_version=target_version,
        verified_at_utc=datetime.now(UTC),
        schema_matched=schema_matched,
        source_row_count=src_rows,
        target_row_count=dst_rows,
        source_unique_key_count=src_keys,
        target_unique_key_count=dst_keys,
        source_duplicate_keys=max(0, src_rows - src_keys),
        target_duplicate_keys=max(0, dst_rows - dst_keys),
        source_instrument_count=src_insts,
        target_instrument_count=dst_insts,
        source_min_bar_open_utc=src_min_open,
        target_min_bar_open_utc=dst_min_open,
        source_max_bar_close_utc=src_max_close,
        target_max_bar_close_utc=dst_max_close,
        source_adjustment_statuses=src_adjs,
        target_adjustment_statuses=dst_adjs,
        source_sources=src_sources,
        target_sources=dst_sources,
        source_logical_digest=src_digest,
        target_logical_digest=dst_digest,
        multiset_diff_row_count=max(0, diff_rows),
        mismatch_reasons=tuple(reasons),
    )


def _check_destination_compatibility(
    warehouse: HistoricalWarehouse,
    *,
    plan: CompactionPlan,
    src_snap: DatasetSnapshot,
) -> DatasetSnapshot | None:
    catalog = warehouse.catalog
    dst_snap = catalog.get_dataset_snapshot(plan.dataset_id, plan.destination_version)
    if dst_snap is None:
        return None

    if dst_snap.health_state != DatasetHealthState.HEALTHY:
        raise WarehouseCorruptionError(
            f"Destination dataset {plan.dataset_id!r}@{plan.destination_version!r} is "
            f"{dst_snap.health_state.value}; resolve integrity issues first."
        )
    if dst_snap.parent_version != plan.source_version:
        raise WarehouseConflictError(
            f"Destination version {plan.destination_version!r} already exists with "
            f"parent_version={dst_snap.parent_version!r}, expected {plan.source_version!r}."
        )
    if (
        dst_snap.source != src_snap.source
        or dst_snap.adjustment_status != src_snap.adjustment_status
        or dst_snap.candle_schema_version != src_snap.candle_schema_version
        or dst_snap.instrument_buckets != src_snap.instrument_buckets
        or dst_snap.daily_buckets != src_snap.daily_buckets
    ):
        raise WarehouseConflictError(
            f"Destination version {plan.destination_version!r} has incompatible metadata."
        )

    expected_prefix = f"compact:{plan.plan_digest}:"
    dst_manifests = catalog.list_manifests(
        dataset_id=plan.dataset_id,
        dataset_version=plan.destination_version,
        publication_states=(PublicationState.COMMITTED,),
    )
    for m in dst_manifests:
        if m.write_idempotency_key is None or not m.write_idempotency_key.startswith(
            expected_prefix
        ):
            raise WarehouseConflictError(
                f"Destination version {plan.destination_version!r} already contains non-matching "
                "or conflicting batches created by another plan."
            )
    return dst_snap


def _step_fault_hook(
    fault_hook: Callable[[str], None] | None, step_idx: int
) -> Callable[[str], None] | None:
    if fault_hook is None:
        return None

    def _hook(stage: str) -> None:
        fault_hook(f"step_{step_idx}:{stage}")

    return _hook


def _read_sorted_group_frame(
    warehouse: HistoricalWarehouse,
    *,
    manifest_map: dict[str, FileManifest],
    group: CompactionGroupPlan,
) -> pl.DataFrame:
    root = warehouse.config.warehouse_root.resolve()
    paths = [
        resolve_safe_path(root, *manifest_map[fid].relative_path.split("/"))
        for fid in group.input_file_ids
    ]
    df = (
        pl.scan_parquet(paths)
        .sort(["instrument_id", "timeframe", "bar_open_time", "bar_close_time"])
        .collect()
    )
    return df


def compact_sealed_dataset(
    warehouse: HistoricalWarehouse,
    *,
    dataset_id: str,
    source_version: str,
    destination_version: str,
    policy: CompactionPolicyConfig | None = None,
    registry: InstrumentRegistry | None = None,
    calendar: ExchangeCalendar | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> CompactionResult:
    """Compact a healthy sealed Silver dataset into a new immutable destination version.

    Guarantees:
    - Never modifies or deletes `source_version`.
    - Rejects corrupted sources or unrecovered staging batches.
    - Preserves canonical candles, provenance, reference snapshot & GovernanceStatus.
    - Uses existing staging/publication/recovery mechanics per bounded group batch.
    - Keeps destination `BUILDING` if interrupted; recovers cleanly on re-run.
    - Seals destination **only after** `verify_logical_equivalence` succeeds.
    - Repeated execution against an identically sealed destination returns
      `IDEMPOTENT_NOOP`; mismatched destinations fail with `WarehouseConflictError`.
    """
    cfg = policy or CompactionPolicyConfig()
    plan = plan_dataset_compaction(
        warehouse,
        dataset_id=dataset_id,
        source_version=source_version,
        destination_version=destination_version,
        policy=cfg,
    )
    if cfg.dry_run:
        return CompactionResult(
            outcome=CompactionOutcome.DRY_RUN_PLANNED,
            plan=plan,
            steps_executed=0,
            steps_skipped_idempotent=0,
        )

    started = time.perf_counter()
    catalog = warehouse.catalog
    src_snap, src_manifests = _validate_compaction_source_snapshot(
        warehouse,
        dataset_id=dataset_id,
        source_version=source_version,
        destination_version=destination_version,
    )
    _verify_source_manifests_checksum(warehouse, src_manifests)
    manifest_map = {m.file_id: m for m in src_manifests}

    # Recover any leftover interrupted STAGING writes from an aborted earlier compaction
    pending_dst_staging = catalog.list_staging_batches(
        dataset_id=dataset_id, dataset_version=destination_version
    )
    pending_dst_manifests = catalog.list_manifests(
        dataset_id=dataset_id,
        dataset_version=destination_version,
        publication_states=(PublicationState.STAGING,),
    )
    if pending_dst_staging or pending_dst_manifests:
        warehouse.recover_interrupted_writes()

    dst_snap = _check_destination_compatibility(warehouse, plan=plan, src_snap=src_snap)
    if dst_snap is not None and dst_snap.lifecycle_state == DatasetLifecycleState.SEALED:
        equiv = verify_logical_equivalence(
            warehouse,
            dataset_id=dataset_id,
            source_version=source_version,
            target_version=destination_version,
            memory_budget_bytes=cfg.max_memory_budget_bytes,
        )
        if not equiv.equivalent:
            raise WarehouseConflictError(
                f"Destination version {destination_version!r} is already SEALED with conflicting "
                f"content: {equiv.mismatch_reasons}"
            )
        dst_manifests = catalog.list_manifests(
            dataset_id=dataset_id,
            dataset_version=destination_version,
            publication_states=(PublicationState.COMMITTED,),
        )
        elapsed = time.perf_counter() - started
        return CompactionResult(
            outcome=CompactionOutcome.IDEMPOTENT_NOOP,
            plan=plan,
            destination_snapshot=dst_snap,
            equivalence_report=equiv,
            steps_executed=0,
            steps_skipped_idempotent=sum(len(p.groups) for p in plan.partition_plans),
            measured_files_before=len(src_manifests),
            measured_files_after=len(dst_manifests),
            measured_bytes_before=sum(m.file_size_bytes for m in src_manifests),
            measured_bytes_after=sum(m.file_size_bytes for m in dst_manifests),
            runtime_seconds=elapsed,
        )

    src_governance = catalog.get_dataset_governance(dataset_id, source_version)
    dst_identity = DatasetIdentity(
        dataset_id=dataset_id,
        dataset_version=destination_version,
        layer=WarehouseLayer.SILVER,
        source=src_snap.source,
        adjustment_status=src_snap.adjustment_status,
        candle_schema_version=src_snap.candle_schema_version,
        parent_version=source_version,
        inherits_parent_records=False,
        governance=src_governance or GovernanceStatus(),
    )

    trans_prov = f"compact:{source_version}->{destination_version}:{plan.plan_digest[:12]}"
    steps_executed = 0
    steps_skipped = 0
    all_groups = [g for p in plan.partition_plans for g in p.groups]

    for idx, group in enumerate(all_groups):
        if fault_hook is not None:
            fault_hook(f"before_step_{idx}")
        step_key = f"compact:{plan.plan_digest}:{group.step_id}"
        existing_batch = catalog.find_committed_batch_by_idempotency_key(
            dataset_id=dataset_id,
            dataset_version=destination_version,
            write_idempotency_key=step_key,
        )
        if existing_batch is not None:
            steps_skipped += 1
            continue

        group_df = _read_sorted_group_frame(warehouse, manifest_map=manifest_map, group=group)
        write_res = warehouse.write_silver_candles(
            group_df,
            dataset=dst_identity,
            registry=registry,
            calendar=calendar,
            require_full_validation=(registry is not None and calendar is not None),
            quarantine_dirty_rows=False,
            write_idempotency_key=step_key,
            transformation_provenance=trans_prov,
            fault_hook=_step_fault_hook(fault_hook, idx),
        )
        if write_res.outcome == WriteOutcome.IDEMPOTENT_NOOP:
            steps_skipped += 1
        else:
            steps_executed += 1
        if fault_hook is not None:
            fault_hook(f"after_step_{idx}")

    if fault_hook is not None:
        fault_hook("before_equivalence_and_seal")

    equiv = verify_logical_equivalence(
        warehouse,
        dataset_id=dataset_id,
        source_version=source_version,
        target_version=destination_version,
        memory_budget_bytes=cfg.max_memory_budget_bytes,
    )
    if not equiv.equivalent:
        raise WarehouseCorruptionError(
            "Refusing to seal compacted dataset due to logical equivalence mismatch: "
            f"{equiv.mismatch_reasons}"
        )

    if fault_hook is not None:
        fault_hook("before_seal")

    sealed_snap = warehouse.seal_dataset(dataset_id=dataset_id, dataset_version=destination_version)
    dst_manifests = catalog.list_manifests(
        dataset_id=dataset_id,
        dataset_version=destination_version,
        publication_states=(PublicationState.COMMITTED,),
    )
    elapsed = time.perf_counter() - started
    return CompactionResult(
        outcome=CompactionOutcome.COMPACTED_AND_SEALED,
        plan=plan,
        destination_snapshot=sealed_snap,
        equivalence_report=equiv,
        steps_executed=steps_executed,
        steps_skipped_idempotent=steps_skipped,
        measured_files_before=len(src_manifests),
        measured_files_after=len(dst_manifests),
        measured_bytes_before=sum(m.file_size_bytes for m in src_manifests),
        measured_bytes_after=sum(m.file_size_bytes for m in dst_manifests),
        runtime_seconds=elapsed,
    )
