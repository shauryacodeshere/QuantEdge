"""Persistent ingestion job contracts, state machine transitions, and failure taxonomy."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from quantedge.ingestion.exceptions import IngestionError
from quantedge.market_data import Timeframe


class IngestionJobError(IngestionError):
    """Base error for ingestion job lifecycle, duplicate prevention, or locking."""


class InvalidJobTransitionError(IngestionJobError):
    """Raised on an illegal `JobStatus` transition or lease ownership violation."""


class DuplicateJobError(IngestionJobError):
    """Raised when planning a non-cancelled window matching an already persisted job key."""


class IngestionGovernanceError(IngestionError):
    """Raised when attempting real provider ingestion/archival without governance approval."""


class JobStatus(StrEnum):
    """Explicit persistent states of an individual historical ingestion chunk job."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    COMPLETED = "COMPLETED"
    PARTIAL_OR_QUALITY_BLOCKED = "PARTIAL_OR_QUALITY_BLOCKED"
    NO_DATA = "NO_DATA"
    PERMANENTLY_FAILED = "PERMANENTLY_FAILED"
    AUTH_BLOCKED = "AUTH_BLOCKED"
    CANCELLED = "CANCELLED"


TERMINAL_JOB_STATUSES: frozenset[JobStatus] = frozenset(
    {
        JobStatus.COMPLETED,
        JobStatus.PARTIAL_OR_QUALITY_BLOCKED,
        JobStatus.NO_DATA,
        JobStatus.PERMANENTLY_FAILED,
        JobStatus.CANCELLED,
    }
)

ALLOWED_JOB_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.PENDING: frozenset({JobStatus.RUNNING, JobStatus.AUTH_BLOCKED, JobStatus.CANCELLED}),
    JobStatus.RUNNING: frozenset(
        {
            JobStatus.COMPLETED,
            JobStatus.PARTIAL_OR_QUALITY_BLOCKED,
            JobStatus.NO_DATA,
            JobStatus.RETRY_SCHEDULED,
            JobStatus.AUTH_BLOCKED,
            JobStatus.PERMANENTLY_FAILED,
            JobStatus.CANCELLED,
        }
    ),
    JobStatus.RETRY_SCHEDULED: frozenset(
        {
            JobStatus.RUNNING,
            JobStatus.AUTH_BLOCKED,
            JobStatus.PERMANENTLY_FAILED,
            JobStatus.CANCELLED,
        }
    ),
    JobStatus.AUTH_BLOCKED: frozenset({JobStatus.PENDING, JobStatus.CANCELLED}),
    JobStatus.COMPLETED: frozenset(),
    JobStatus.PARTIAL_OR_QUALITY_BLOCKED: frozenset(),
    JobStatus.NO_DATA: frozenset(),
    JobStatus.PERMANENTLY_FAILED: frozenset(),
    JobStatus.CANCELLED: frozenset(),
}


def validate_job_transition(current: JobStatus, target: JobStatus) -> None:
    """Enforce allowed finite-state transitions, failing loudly on invalid jumps."""
    allowed = ALLOWED_JOB_TRANSITIONS[current]
    if target not in allowed:
        raise InvalidJobTransitionError(
            f"Forbidden job transition {current.value} -> {target.value}; "
            f"allowed targets: {sorted(s.value for s in allowed)}."
        )


class FailureCategory(StrEnum):
    """Sanitized failure classification persisted in operational job history."""

    TRANSIENT_NETWORK = "TRANSIENT_NETWORK"
    RATE_LIMITED = "RATE_LIMITED"
    TRANSIENT_SERVER = "TRANSIENT_SERVER"
    INVALID_REQUEST = "INVALID_REQUEST"
    UNSUPPORTED_DEPTH = "UNSUPPORTED_DEPTH"
    INVALID_SYMBOL = "INVALID_SYMBOL"
    AUTH_EXPIRED_OR_INVALID = "AUTH_EXPIRED_OR_INVALID"
    PERMISSION_DENIED = "PERMISSION_DENIED"
    MALFORMED_RESPONSE = "MALFORMED_RESPONSE"
    VALIDATION_OR_QUALITY_BLOCKED = "VALIDATION_OR_QUALITY_BLOCKED"
    WAREHOUSE_CONFLICT = "WAREHOUSE_CONFLICT"
    WAREHOUSE_CORRUPTION = "WAREHOUSE_CORRUPTION"
    ABANDONED_LEASE_EXPIRED = "ABANDONED_LEASE_EXPIRED"
    EXECUTION_MODE_BLOCKED = "EXECUTION_MODE_BLOCKED"
    GOVERNANCE_BLOCKED = "GOVERNANCE_BLOCKED"
    CANCELLED_BY_OPERATOR = "CANCELLED_BY_OPERATOR"


def _ensure_opt_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Job timestamps must be timezone-aware UTC.")
    return value.astimezone(UTC)


class IngestionJobRecord(BaseModel):
    """Persistent immutable snapshot of a single ingestion chunk job in `ingestion_ops.sqlite`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    job_id: str
    plan_id: str
    dedupe_key: str
    dataset_id: str
    dataset_version: str
    provider: str
    instrument_id: str
    provider_symbol: str
    timeframe: Timeframe
    start_time_utc: datetime
    end_time_utc: datetime
    provider_range_from_epoch: int
    provider_range_to_epoch: int
    status: JobStatus
    attempt_count: int = Field(ge=0)
    max_attempts: int = Field(ge=1)
    created_at_utc: datetime
    started_at_utc: datetime | None = Field(default=None)
    completed_at_utc: datetime | None = Field(default=None)
    updated_at_utc: datetime
    next_retry_at_utc: datetime | None = Field(default=None)
    lease_owner: str | None = Field(default=None)
    lease_expires_at_utc: datetime | None = Field(default=None)
    lease_token: int = Field(default=0, ge=0)
    failure_category: FailureCategory | None = Field(default=None)
    failure_detail: str | None = Field(default=None)
    provenance: dict[str, Any] | None = Field(default=None)
    returned_rows: int = Field(default=0, ge=0)
    published_rows: int = Field(default=0, ge=0)
    rejected_rows: int = Field(default=0, ge=0)
    quarantined_rows: int = Field(default=0, ge=0)
    returned_min_open_utc: datetime | None = Field(default=None)
    returned_max_close_utc: datetime | None = Field(default=None)
    published_min_open_utc: datetime | None = Field(default=None)
    published_max_close_utc: datetime | None = Field(default=None)
    bronze_artifact_id: str | None = Field(default=None)
    warehouse_batch_id: str | None = Field(default=None)
    quarantine_id: str | None = Field(default=None)
    validation_summary: dict[str, Any] | None = Field(default=None)

    @field_validator("start_time_utc", "end_time_utc", "created_at_utc", "updated_at_utc")
    @classmethod
    def _req_utc(cls, value: datetime) -> datetime:
        checked = _ensure_opt_utc(value)
        if checked is None:  # pragma: no cover - pydantic prevents None here
            raise ValueError("Required job timestamp cannot be None.")
        return checked

    @field_validator(
        "started_at_utc",
        "completed_at_utc",
        "next_retry_at_utc",
        "lease_expires_at_utc",
        "returned_min_open_utc",
        "returned_max_close_utc",
        "published_min_open_utc",
        "published_max_close_utc",
    )
    @classmethod
    def _opt_utc(cls, value: datetime | None) -> datetime | None:
        return _ensure_opt_utc(value)


class IngestionJobAttemptRecord(BaseModel):
    """Immutable audit log entry for one execution/recovery attempt of a job."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    attempt_id: str
    job_id: str
    attempt_number: int = Field(ge=1)
    worker_id: str
    started_at_utc: datetime
    finished_at_utc: datetime | None = Field(default=None)
    outcome: str
    http_attempts_used: int = Field(ge=0)
    failure_category: FailureCategory | None = Field(default=None)
    failure_detail: str | None = Field(default=None)


class PlanStatusSummary(BaseModel):
    """Non-secret aggregate status report for a persisted ingestion plan."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str
    dataset_id: str
    dataset_version: str
    provider: str
    timeframe: Timeframe
    start_time_utc: datetime
    effective_end_time_utc: datetime
    total_jobs: int = Field(ge=0)
    counts_by_status: dict[str, int]
    total_returned_rows: int = Field(ge=0)
    total_published_rows: int = Field(ge=0)
    total_rejected_rows: int = Field(ge=0)
    total_quarantined_rows: int = Field(ge=0)
    coverage_verified: bool = Field(default=False)
