"""Immutable typed storage contracts, partitioning helpers, and layer protocols."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable
from zoneinfo import ZoneInfo

import polars as pl
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.core.config import AppSettings, ParquetCompression
from quantedge.market_data import (
    CANDLE_SCHEMA_VERSION,
    SUPPORTED_CANDLE_SCHEMA_VERSIONS,
    AdjustmentStatus,
    Timeframe,
)
from quantedge.storage.exceptions import (
    WarehouseConfigError,
    WarehousePathError,
)

_IST = ZoneInfo("Asia/Kolkata")
_SAFE_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.=_-]{0,127}$")
_MONTH_PERIOD_RE = re.compile(r"^\d{4}-\d{2}$")
_YEAR_PERIOD_RE = re.compile(r"^\d{4}$")

SUPPORTED_CATALOG_SCHEMA_VERSIONS = frozenset({"1.1.0", "1.2.0"})

_FORBIDDEN_BRONZE_KEY_MARKERS = (
    "authorization",
    "token",
    "secret",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "app_id",
    "appidhash",
    "auth_code",
    "credential",
    "cookie",
    "signature",
    "bearer",
    "totp",
    "client_secret",
    "private_key",
)

_FORBIDDEN_BRONZE_VALUE_MARKERS = (
    "bearer ",
    "basic ",
    "authorization:",
    "access_token=",
    "auth_code=",
)


def validate_bronze_safe_value(value: Any, *, path: str = "payload") -> None:
    """Recursively reject credential keys or sensitive header/token strings in Bronze data."""
    if isinstance(value, Mapping):
        for raw_key, nested in value.items():
            key_str = str(raw_key)
            lowered = key_str.lower()
            if any(marker in lowered for marker in _FORBIDDEN_BRONZE_KEY_MARKERS):
                raise ValueError(
                    f"Bronze archival rejects sensitive key {key_str!r} at {path}.{key_str}."
                )
            validate_bronze_safe_value(nested, path=f"{path}.{key_str}")
        return
    if isinstance(value, list | tuple | set | frozenset):
        for idx, item in enumerate(value):
            validate_bronze_safe_value(item, path=f"{path}[{idx}]")
        return
    if isinstance(value, str):
        lowered_val = value.lower()
        if any(marker in lowered_val for marker in _FORBIDDEN_BRONZE_VALUE_MARKERS):
            raise ValueError(
                f"Bronze archival rejects credential/header pattern inside string at {path}."
            )


class WarehouseLayer(StrEnum):
    """Logical data-warehouse tiers."""

    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"
    QUARANTINE = "quarantine"
    STAGING = "staging"


class PublicationState(StrEnum):
    """Crash-recoverable catalog publication lifecycle states."""

    STAGING = "STAGING"
    COMMITTED = "COMMITTED"
    ABANDONED = "ABANDONED"
    QUARANTINED = "QUARANTINED"


class DatasetLifecycleState(StrEnum):
    """Dataset version lifecycle separating mutable ingestion from immutable snapshots."""

    BUILDING = "BUILDING"
    SEALED = "SEALED"


class DatasetHealthState(StrEnum):
    """Catalog-tracked integrity status for a dataset version."""

    HEALTHY = "HEALTHY"
    CORRUPTED = "CORRUPTED"


class IntegrityCheckMode(StrEnum):
    """Per-query Parquet integrity verification policy balancing safety and speed."""

    CHECKSUM = "checksum"
    FAST_STAT = "fast_stat"


class WriteOutcome(StrEnum):
    """Semantic result of a warehouse publication call."""

    PUBLISHED = "PUBLISHED"
    IDEMPOTENT_NOOP = "IDEMPOTENT_NOOP"
    QUARANTINED_ONLY = "QUARANTINED_ONLY"


class IntegrityIssueType(StrEnum):
    """Integrity anomalies detectable between catalog manifests and filesystem Parquet files."""

    MISSING_COMMITTED_FILE = "MISSING_COMMITTED_FILE"
    CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH"
    FILE_SIZE_MISMATCH = "FILE_SIZE_MISMATCH"
    ORPHAN_PUBLISHED_FILE = "ORPHAN_PUBLISHED_FILE"
    INTERRUPTED_STAGING_PUBLISHED = "INTERRUPTED_STAGING_PUBLISHED"
    INTERRUPTED_STAGING_UNPUBLISHED = "INTERRUPTED_STAGING_UNPUBLISHED"
    INTERRUPTED_BATCH_INCOMPLETE = "INTERRUPTED_BATCH_INCOMPLETE"
    ORPHAN_STAGING_FILE = "ORPHAN_STAGING_FILE"
    BRONZE_ARTIFACT_MISSING = "BRONZE_ARTIFACT_MISSING"
    BRONZE_CHECKSUM_MISMATCH = "BRONZE_CHECKSUM_MISMATCH"


def validate_safe_token(value: str, *, field_name: str) -> str:
    """Validate identifier tokens (`dataset_id`, `dataset_version`, `source`) against traversal."""
    cleaned = value.strip()
    if ".." in cleaned or not _SAFE_TOKEN_RE.fullmatch(cleaned):
        raise WarehousePathError(
            f"Unsafe {field_name} token {value!r}; expected `^[A-Za-z0-9][A-Za-z0-9._-]{{0,63}}$` "
            "without `..`."
        )
    return cleaned


def resolve_safe_path(root: Path, *segments: str) -> Path:
    """Resolve `root / segments` strictly inside `root`, rejecting traversal and symlinks."""
    resolved_root = root.resolve()
    candidate = resolved_root
    for segment in segments:
        if (
            not segment
            or ".." in segment
            or "/" in segment
            or "\\" in segment
            or "\x00" in segment
            or ":" in segment
            or not _SAFE_SEGMENT_RE.fullmatch(segment)
        ):
            raise WarehousePathError(f"Unsafe path segment rejected: {segment!r}")
        candidate = candidate / segment

    resolved_candidate = candidate.resolve(strict=False)
    if not resolved_candidate.is_relative_to(resolved_root):
        raise WarehousePathError(
            f"Resolved path {resolved_candidate} escapes warehouse root {resolved_root}."
        )
    return resolved_candidate


def partition_bucket_id(instrument_id: str, *, bucket_count: int) -> int:
    """Assign a deterministic hash bucket in `[0, bucket_count)` using BLAKE2b."""
    if bucket_count < 1:
        raise WarehouseConfigError("bucket_count must be >= 1.")
    digest = hashlib.blake2b(instrument_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % bucket_count


def period_for_timestamp(bar_open_utc: datetime, timeframe: Timeframe) -> str:
    """Return `YYYY` for daily bars or `YYYY-MM` for intraday bars in `Asia/Kolkata`."""
    if bar_open_utc.tzinfo is None or bar_open_utc.utcoffset() is None:
        raise WarehouseConfigError("Partition timestamp must be timezone-aware.")
    ist_date = bar_open_utc.astimezone(_IST).date()
    if timeframe == Timeframe.D1:
        return f"{ist_date.year:04d}"
    return f"{ist_date.year:04d}-{ist_date.month:02d}"


def _require_aware_utc_dt(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware (UTC).")
    return value.astimezone(UTC)


class GovernanceStatus(BaseModel):
    """Explicit governance ledger attached to datasets to prevent false assumptions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    fyers_licensing_verified: bool = Field(default=False)
    cash_dividend_adjustment_verified: bool = Field(default=False)
    raw_execution_prices_available: bool = Field(default=False)
    historical_constituents_verified: bool = Field(default=False)
    official_nse_calendar_verified: bool = Field(default=False)
    provider_revisions_supported: bool = Field(default=True)
    reference_snapshot_id: str | None = Field(default=None)
    contains_synthetic_reference_data: bool = Field(default=True)
    notes: tuple[str, ...] = Field(
        default=(
            "Phase 1B.2 verified FYERS 1:1 bonus adjustment; cash-dividend adjustment unverified.",
            "Official NSE calendars and survivorship-free constituents remain unverified.",
        )
    )

    @property
    def is_authoritative_research_ready(self) -> bool:
        """Return True strictly when all external reference/licensing prerequisites are verified."""
        return (
            self.fyers_licensing_verified
            and self.cash_dividend_adjustment_verified
            and self.raw_execution_prices_available
            and self.historical_constituents_verified
            and self.official_nse_calendar_verified
            and self.reference_snapshot_id is not None
            and not self.contains_synthetic_reference_data
        )


class WarehouseConfig(BaseModel):
    """Immutable validated storage configuration derived cleanly from `AppSettings`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    warehouse_root: Path
    catalog_path: Path
    compression: ParquetCompression = Field(default=ParquetCompression.ZSTD)
    row_group_size: int = Field(default=100_000, ge=1_000, le=5_000_000)
    instrument_buckets: int = Field(default=16, ge=1, le=256)
    daily_buckets: int = Field(default=1, ge=1, le=64)
    candle_schema_version: str = Field(default=CANDLE_SCHEMA_VERSION)
    catalog_schema_version: str = Field(default="1.2.0")
    sqlite_wal_mode: bool = Field(default=True)
    sqlite_busy_timeout_ms: int = Field(default=5_000, ge=100, le=60_000)

    @field_validator("candle_schema_version")
    @classmethod
    def _validate_candle_schema(cls, value: str) -> str:
        if value not in SUPPORTED_CANDLE_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported candle schema version: {value!r}")
        return value

    @field_validator("catalog_schema_version")
    @classmethod
    def _validate_catalog_schema(cls, value: str) -> str:
        if value not in SUPPORTED_CATALOG_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported catalog schema version: {value!r}")
        return value

    @classmethod
    def from_app_settings(cls, settings: AppSettings) -> WarehouseConfig:
        """Build `WarehouseConfig` from validated `AppSettings` without side effects."""
        return cls(
            warehouse_root=settings.resolved_warehouse_root,
            catalog_path=settings.resolved_warehouse_catalog_path,
            compression=settings.warehouse_compression,
            row_group_size=settings.warehouse_row_group_size,
            instrument_buckets=settings.warehouse_instrument_buckets,
            candle_schema_version=settings.warehouse_candle_schema_version,
            catalog_schema_version=settings.warehouse_catalog_schema_version,
            sqlite_wal_mode=settings.warehouse_sqlite_wal_mode,
            sqlite_busy_timeout_ms=settings.warehouse_sqlite_busy_timeout_ms,
        )


class DatasetIdentity(BaseModel):
    """Canonical dataset version identity decoupling logical data from provider revisions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    dataset_version: str
    layer: WarehouseLayer
    source: str
    adjustment_status: AdjustmentStatus = Field(default=AdjustmentStatus.UNVERIFIED)
    candle_schema_version: str = Field(default=CANDLE_SCHEMA_VERSION)
    parent_version: str | None = Field(default=None)
    inherits_parent_records: Literal[False] = Field(default=False)
    governance: GovernanceStatus = Field(default_factory=GovernanceStatus)

    @field_validator("dataset_id", "dataset_version", "source")
    @classmethod
    def _validate_tokens(cls, value: str, info: Any) -> str:
        return validate_safe_token(value, field_name=str(info.field_name))

    @field_validator("parent_version")
    @classmethod
    def _validate_parent_version(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_safe_token(value, field_name="parent_version")

    @field_validator("candle_schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_CANDLE_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported candle_schema_version: {value!r}")
        return value


class PartitionKey(BaseModel):
    """Deterministic, path-safe partition coordinate for warehouse Parquet files."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    layer: WarehouseLayer
    dataset_id: str
    dataset_version: str
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus
    period: str
    bucket_id: int = Field(ge=0)

    @field_validator("dataset_id", "dataset_version")
    @classmethod
    def _validate_tokens(cls, value: str, info: Any) -> str:
        return validate_safe_token(value, field_name=str(info.field_name))

    @model_validator(mode="after")
    def _validate_period_format(self) -> PartitionKey:
        if self.timeframe == Timeframe.D1:
            if not _YEAR_PERIOD_RE.fullmatch(self.period):
                raise ValueError(f"1d partition period must match YYYY, got {self.period!r}")
        elif not _MONTH_PERIOD_RE.fullmatch(self.period):
            raise ValueError(f"Intraday partition period must match YYYY-MM, got {self.period!r}")
        return self

    @property
    def canonical_key(self) -> str:
        """Return unique string key used in catalog `partitions` primary key."""
        return (
            f"{self.layer.value}/{self.dataset_id}/{self.dataset_version}/"
            f"{self.timeframe.value}/{self.adjustment_status.value}/"
            f"{self.period}/b{self.bucket_id:02d}"
        )

    def relative_dir_segments(self) -> tuple[str, ...]:
        """Return validated Hive-style directory path segments below warehouse root."""
        return (
            self.layer.value,
            f"dataset={self.dataset_id}",
            f"version={self.dataset_version}",
            f"tf={self.timeframe.value}",
            f"adj={self.adjustment_status.value}",
            f"period={self.period}",
            f"bucket={self.bucket_id:02d}",
        )


class FileManifest(BaseModel):
    """Immutable catalog record describing one physical Parquet file and its integrity digest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    file_id: str = Field(min_length=8)
    batch_id: str | None = Field(default=None)
    dataset_id: str
    dataset_version: str
    partition_key: str
    layer: WarehouseLayer
    relative_path: str = Field(min_length=1)
    staging_relative_path: str | None = Field(default=None)
    timeframe: Timeframe
    source: str
    adjustment_status: AdjustmentStatus
    candle_schema_version: str
    row_count: int = Field(ge=1)
    min_bar_open_utc: datetime
    max_bar_open_utc: datetime
    min_bar_close_utc: datetime
    max_bar_close_utc: datetime
    file_size_bytes: int = Field(ge=1)
    sha256_checksum: str = Field(min_length=64, max_length=64)
    content_digest: str = Field(min_length=64, max_length=64)
    write_idempotency_key: str | None = Field(default=None)
    validation_provenance: str = Field(min_length=1)
    transformation_provenance: str = Field(min_length=1)
    publication_state: PublicationState
    created_at_utc: datetime
    published_at_utc: datetime | None = Field(default=None)

    @field_validator(
        "min_bar_open_utc",
        "max_bar_open_utc",
        "min_bar_close_utc",
        "max_bar_close_utc",
        "created_at_utc",
    )
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_aware_utc_dt(value, str(info.field_name))

    @field_validator("published_at_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return _require_aware_utc_dt(value, "created_at_utc")


class QuarantineRecord(BaseModel):
    """Metadata record for dirty/rejected/quarantined batches isolated from Silver."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    quarantine_id: str = Field(min_length=8)
    dataset_id: str
    dataset_version: str
    source: str
    timeframe: str | None = Field(default=None)
    relative_path: str = Field(min_length=1)
    row_count: int = Field(ge=1)
    rejected_rows: int = Field(ge=0)
    quarantined_rows: int = Field(ge=0)
    issue_counts: dict[str, int]
    sha256_checksum: str = Field(min_length=64, max_length=64)
    write_idempotency_key: str | None = Field(default=None)
    created_at_utc: datetime

    @field_validator("created_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        return _require_aware_utc_dt(value, "created_at_utc")


class BronzePayloadSpec(BaseModel):
    """Provider-independent contract for Bronze raw archival (strictly secret-free)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: str
    source_endpoint: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    provider_symbol: str = Field(min_length=1)
    timeframe: Timeframe
    received_at_utc: datetime
    http_status: int = Field(ge=100, le=599)
    sanitized_query_params: dict[str, str | int] = Field(default_factory=dict)
    raw_row_count: int = Field(ge=0)

    @field_validator("provider")
    @classmethod
    def _validate_provider(cls, value: str) -> str:
        return validate_safe_token(value, field_name="provider")

    @field_validator("received_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        return _require_aware_utc_dt(value, "received_at_utc")

    @field_validator("sanitized_query_params")
    @classmethod
    def _forbid_sensitive_keys(cls, value: Mapping[str, str | int]) -> dict[str, str | int]:
        for key in value:
            lowered = str(key).lower()
            if any(marker in lowered for marker in _FORBIDDEN_BRONZE_KEY_MARKERS):
                raise ValueError(f"Bronze payload params cannot contain sensitive key {key!r}.")
        return dict(value)


class GoldDatasetSpec(BaseModel):
    """Contract describing derived Gold analytical datasets without feature-engine coupling."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset: DatasetIdentity
    upstream_dataset_id: str
    upstream_dataset_version: str
    timeframe: Timeframe
    derivation_description: str = Field(min_length=1)

    @field_validator("upstream_dataset_id", "upstream_dataset_version")
    @classmethod
    def _validate_upstream(cls, value: str, info: Any) -> str:
        return validate_safe_token(value, field_name=str(info.field_name))

    @model_validator(mode="after")
    def _require_gold_layer(self) -> GoldDatasetSpec:
        if self.dataset.layer != WarehouseLayer.GOLD:
            raise ValueError("GoldDatasetSpec.dataset.layer must be WarehouseLayer.GOLD.")
        return self


class BronzeArchiveStatus(StrEnum):
    """Outcome of a Bronze payload archival call."""

    ARCHIVED = "ARCHIVED"
    IDEMPOTENT_REUSED = "IDEMPOTENT_REUSED"


class BronzeArchiveRequest(BaseModel):
    """Validated, governance-gated Bronze archival request (no credentials permitted)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    spec: BronzePayloadSpec
    range_from_utc: datetime
    range_to_utc: datetime
    retrieved_at_utc: datetime
    schema_version: str = Field(default="1.0.0", min_length=1)
    adapter_version: str = Field(default="1.0.0", min_length=1)
    payload_fidelity: Literal["CANONICAL_SANITIZED_DECIMAL_JSON"] = Field(
        default="CANONICAL_SANITIZED_DECIMAL_JSON"
    )
    raw_payload: dict[str, Any] | list[Any]
    sanitized_response_meta: dict[str, Any] = Field(default_factory=dict)
    is_synthetic_or_mocked: bool = Field(default=False)
    allow_real_provider_archival: bool = Field(default=False)

    @field_validator("range_from_utc", "range_to_utc", "retrieved_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_aware_utc_dt(value, str(info.field_name))

    @model_validator(mode="after")
    def _validate_request(self) -> BronzeArchiveRequest:
        if self.range_to_utc <= self.range_from_utc:
            raise ValueError("Bronze range_to_utc must be strictly after range_from_utc.")
        if not self.is_synthetic_or_mocked and not self.allow_real_provider_archival:
            raise ValueError(
                "Real provider Bronze archival is disabled pending Phase 1C governance approval."
            )
        if isinstance(self.raw_payload, dict) and isinstance(self.raw_payload.get("candles"), list):
            for row_idx, candle_row in enumerate(self.raw_payload["candles"]):
                if isinstance(candle_row, list | tuple):
                    for col_idx, cell in enumerate(candle_row):
                        if isinstance(cell, float):
                            raise ValueError(
                                f"Bronze candle cell candles[{row_idx}][{col_idx}] uses binary "
                                "float; pass Decimal-formatted str or int to avoid precision loss."
                            )
        validate_bronze_safe_value(self.raw_payload, path="raw_payload")
        validate_bronze_safe_value(self.sanitized_response_meta, path="sanitized_response_meta")
        return self


class BronzeArtifactRecord(BaseModel):
    """Cataloged immutable Bronze archival artifact metadata with SHA-256 checksum."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    artifact_id: str = Field(min_length=8)
    request_key: str = Field(min_length=64, max_length=64)
    provider: str
    source_endpoint: str
    request_id: str
    provider_symbol: str
    timeframe: Timeframe
    period: str
    range_from_utc: datetime
    range_to_utc: datetime
    raw_row_count: int = Field(ge=0)
    http_status: int = Field(ge=100, le=599)
    received_at_utc: datetime
    retrieved_at_utc: datetime
    schema_version: str
    adapter_version: str
    payload_fidelity: Literal["CANONICAL_SANITIZED_DECIMAL_JSON"] = Field(
        default="CANONICAL_SANITIZED_DECIMAL_JSON"
    )
    relative_path: str = Field(min_length=1)
    payload_sha256: str = Field(min_length=64, max_length=64)
    byte_size: int = Field(ge=1)
    is_synthetic_or_mocked: bool
    created_at_utc: datetime

    @field_validator(
        "range_from_utc",
        "range_to_utc",
        "received_at_utc",
        "retrieved_at_utc",
        "created_at_utc",
    )
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_aware_utc_dt(value, str(info.field_name))


class BronzeArchiveResult(BaseModel):
    """Result emitted after archiving or idempotently reusing a Bronze payload."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: BronzeArchiveStatus
    record: BronzeArtifactRecord
    verified: bool = Field(default=True)


@runtime_checkable
class BronzeStore(Protocol):
    """Architectural port for Bronze raw payload archival under `warehouse_root/bronze`."""

    def resolve_payload_path(self, spec: BronzePayloadSpec, *, period: str) -> Path:
        """Return safe Bronze file path under `warehouse_root/bronze`."""

    def archive_bronze_payload(self, request: BronzeArchiveRequest) -> BronzeArchiveResult:
        """Atomically persist or idempotently reuse a sanitized Bronze payload."""

    def read_bronze_payload(self, artifact_id: str) -> dict[str, Any]:
        """Verify SHA-256 checksum and return archived Bronze JSON envelope."""

    def verify_bronze_artifact(self, artifact_id: str) -> bool:
        """Verify archived Bronze artifact existence, byte size, and SHA-256 checksum."""


@runtime_checkable
class GoldStore(Protocol):
    """Architectural port for future Phase 2+ derived Gold research datasets."""

    def resolve_dataset_dir(self, spec: GoldDatasetSpec) -> Path:
        """Return safe Gold directory path under `warehouse_root/gold`."""


class PublicationBatchRecord(BaseModel):
    """Atomic multi-partition write batch tracking all manifests in a single ingest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    batch_id: str = Field(min_length=8)
    dataset_id: str
    dataset_version: str
    write_idempotency_key: str | None = Field(default=None)
    batch_content_digest: str = Field(min_length=64, max_length=64)
    expected_file_count: int = Field(ge=1)
    bronze_artifact_id: str | None = Field(default=None)
    status: PublicationState
    created_at_utc: datetime
    committed_at_utc: datetime | None = Field(default=None)

    @field_validator("created_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        return _require_aware_utc_dt(value, "created_at_utc")

    @field_validator("committed_at_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return _require_aware_utc_dt(value, "committed_at_utc")


class CommittedBatchSummary(BaseModel):
    """Reconciliation summary of an already-committed multi-partition Silver batch."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    batch: PublicationBatchRecord
    manifests: tuple[FileManifest, ...]
    total_published_rows: int = Field(ge=1)
    min_bar_open_utc: datetime
    max_bar_close_utc: datetime
    quarantine_record: QuarantineRecord | None = Field(default=None)


class DatasetSnapshot(BaseModel):
    """Explicit lifecycle state & reproducible manifest fingerprint for a dataset version."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    dataset_version: str
    layer: WarehouseLayer
    source: str
    adjustment_status: AdjustmentStatus
    candle_schema_version: str
    parent_version: str | None = Field(default=None)
    inherits_parent_records: bool = Field(default=False)
    instrument_buckets: int = Field(ge=1)
    daily_buckets: int = Field(ge=1)
    lifecycle_state: DatasetLifecycleState
    health_state: DatasetHealthState
    manifest_count: int = Field(ge=0)
    snapshot_digest: str | None = Field(default=None)
    created_at_utc: datetime
    sealed_at_utc: datetime | None = Field(default=None)


class WarehouseWriteResult(BaseModel):
    """Result summary emitted after writing/publishing candles into the warehouse."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    outcome: WriteOutcome
    batch_id: str | None = Field(default=None)
    dataset: DatasetIdentity
    lifecycle_state: DatasetLifecycleState = Field(default=DatasetLifecycleState.BUILDING)
    files_published: tuple[FileManifest, ...] = Field(default=())
    files_skipped_idempotent: int = Field(default=0, ge=0)
    quarantine_record: QuarantineRecord | None = Field(default=None)
    clean_rows_written: int = Field(default=0, ge=0)
    quarantined_rows_written: int = Field(default=0, ge=0)


class CandleQuery(BaseModel):
    """Validated analytical query request against committed Silver/Gold datasets."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    dataset_version: str
    instrument_ids: tuple[str, ...] | None = Field(default=None)
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus | None = Field(default=None)
    source: str | None = Field(default=None)
    start_time_utc: datetime | None = Field(default=None)
    end_time_utc: datetime | None = Field(default=None)
    time_bound_column: Literal["bar_open_time", "bar_close_time"] = Field(default="bar_close_time")
    require_sealed: bool = Field(default=False)
    integrity_mode: IntegrityCheckMode = Field(default=IntegrityCheckMode.CHECKSUM)
    limit: int | None = Field(default=None, ge=1)
    offset: int = Field(default=0, ge=0)

    @field_validator("dataset_id", "dataset_version")
    @classmethod
    def _validate_tokens(cls, value: str, info: Any) -> str:
        return validate_safe_token(value, field_name=str(info.field_name))

    @field_validator("source")
    @classmethod
    def _validate_source(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_safe_token(value, field_name="source")

    @field_validator("instrument_ids")
    @classmethod
    def _validate_instruments(cls, value: tuple[str, ...] | None) -> tuple[str, ...] | None:
        if value is None:
            return None
        if len(value) == 0:
            raise ValueError("instrument_ids cannot be empty tuple (pass None for unbounded).")
        cleaned: list[str] = []
        for item in value:
            stripped = item.strip()
            if not stripped:
                raise ValueError("instrument_ids cannot contain blank entries.")
            cleaned.append(stripped)
        return tuple(dict.fromkeys(cleaned))

    @field_validator("start_time_utc", "end_time_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime | None, info: Any) -> datetime | None:
        if value is None:
            return None
        return _require_aware_utc_dt(value, str(info.field_name))

    @model_validator(mode="after")
    def _validate_time_range(self) -> CandleQuery:
        if (
            self.start_time_utc is not None
            and self.end_time_utc is not None
            and self.end_time_utc < self.start_time_utc
        ):
            raise ValueError("end_time_utc must be >= start_time_utc.")
        return self


class QueryResultMetadata(BaseModel):
    """Provenance and execution telemetry for a completed warehouse query."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    dataset_version: str
    lifecycle_state: DatasetLifecycleState
    snapshot_digest: str | None = Field(default=None)
    integrity_mode: IntegrityCheckMode
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus
    source: str
    files_scanned: int = Field(ge=0)
    row_count: int = Field(ge=0)
    min_bar_open_utc: datetime | None = Field(default=None)
    max_bar_close_utc: datetime | None = Field(default=None)
    executed_at_utc: datetime


@dataclass(frozen=True)
class CandleQueryResult:
    """Columnar Polars candle output paired with explicit `QueryResultMetadata`."""

    candles: pl.DataFrame
    metadata: QueryResultMetadata


class IntegrityIssue(BaseModel):
    """Single integrity finding comparing SQLite manifests against Parquet files."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    issue_type: IntegrityIssueType
    relative_path: str
    file_id: str | None = Field(default=None)
    detail: str


class IntegrityReport(BaseModel):
    """Comprehensive warehouse filesystem/catalog verification summary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    checked_at_utc: datetime
    committed_files_checked: int = Field(ge=0)
    staging_files_checked: int = Field(ge=0)
    issues: tuple[IntegrityIssue, ...] = Field(default=())

    @property
    def is_healthy(self) -> bool:
        """Return True iff zero integrity issues were detected."""
        return len(self.issues) == 0


class RecoveryAction(BaseModel):
    """Deterministic non-destructive recovery action applied to an interrupted write."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    file_id: str | None = Field(default=None)
    action: Literal[
        "PROMOTED_VERIFIED_STAGING_PUBLISH",
        "MARKED_ABANDONED_STAGING",
        "QUARANTINED_ORPHAN_STAGING_FILE",
        "QUARANTINED_ORPHAN_PUBLISHED_FILE",
        "FLAGGED_UNRECOVERABLE_CORRUPTION",
    ]
    relative_path: str
    batch_id: str | None = Field(default=None)
    detail: str


class RecoveryReport(BaseModel):
    """Aggregate report produced by `HistoricalWarehouse.recover_interrupted_writes()`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    executed_at_utc: datetime
    actions: tuple[RecoveryAction, ...] = Field(default=())
    remaining_issues: tuple[IntegrityIssue, ...] = Field(default=())
