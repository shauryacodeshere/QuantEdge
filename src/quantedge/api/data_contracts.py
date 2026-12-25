"""Allowlisted response contracts for local historical data inspection."""

from datetime import date
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from quantedge.ingestion.jobs import FailureCategory, JobStatus
from quantedge.market_data import AdjustmentStatus, AvailabilitySource, CalendarDayStatus, Timeframe
from quantedge.quality.contracts import DatasetQualityMetrics, MissingCauseCategory, ResearchPurpose
from quantedge.reference_data.contracts import CorporateActionType
from quantedge.storage.contracts import DatasetLifecycleState, PublicationState, WarehouseLayer

type DataScope = Literal["synthetic", "diagnostic", "authoritative"]
type Identifier = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:%&-]{0,127}$")]
type Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class Record(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)


type Provenance = Literal[
    "warehouse_catalog",
    "warehouse_parquet",
    "quality_report",
    "reference_repository",
    "ingestion_ops",
]


class EvidenceResponse[T](Record):
    schema_version: Literal["1.0.0"] = "1.0.0"
    observed_at_utc: AwareDatetime
    provenance: Provenance
    data: T


class Page[T](Record):
    limit: int
    offset: int
    next_offset: int | None
    items: list[T]


class DatasetSummary(Record):
    dataset_id: Identifier
    dataset_version: Identifier
    parent_version: Identifier | None
    source: Identifier
    layer: WarehouseLayer
    adjustment_status: AdjustmentStatus
    candle_schema_version: Identifier
    lifecycle_state: DatasetLifecycleState
    manifest_count: int
    snapshot_digest: Digest | None
    created_at_utc: AwareDatetime
    sealed_at_utc: AwareDatetime | None


class DatasetListEntry(DatasetSummary):
    scope: DataScope


class DatasetEvidence(Record):
    dataset: DatasetSummary
    scope: DataScope
    integrity: Literal["unverified", "verified"]
    corruption_recorded: bool
    reference_snapshot_id: Identifier | None = None
    synthetic_reference_data: bool | None = None
    catalog_raw_execution_prices_available: bool = False
    catalog_historical_constituents_verified: bool = False
    catalog_official_calendar_verified: bool = False
    catalog_licensing_verified: bool = False
    blocking_reasons: tuple[str, ...] = ()


class ManifestSummary(Record):
    file_id: Identifier
    timeframe: Timeframe
    row_count: int
    file_size_bytes: int
    min_bar_open_utc: AwareDatetime
    max_bar_close_utc: AwareDatetime
    publication_state: PublicationState
    sha256_checksum: Digest
    content_digest: Digest


class QuarantineSummary(Record):
    quarantine_id: Identifier
    row_count: int
    rejected_rows: int
    quarantined_rows: int
    sha256_checksum: Digest
    created_at_utc: AwareDatetime


class CandleRow(Record):
    instrument_id: Identifier
    timeframe: Timeframe
    bar_open_time: AwareDatetime
    bar_close_time: AwareDatetime
    availability_time: AwareDatetime | None
    availability_source: AvailabilitySource
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int | None
    is_complete: bool


class CandlePage(Page[CandleRow]):
    scope: DataScope
    adjustment_status: AdjustmentStatus
    snapshot_digest: Digest | None
    verified_files: int


class ReportRevision(Record):
    revision: int
    report_id: Identifier
    dataset_snapshot_digest: Digest | None
    reference_snapshot_id: Identifier | None
    readiness_policy_version: Identifier
    sha256_checksum: Digest
    created_at_utc: AwareDatetime


class ReportSummary(Record):
    revision: ReportRevision
    scope: DataScope
    timeframe: Timeframe
    start_date: date
    end_date: date
    as_of_utc: AwareDatetime
    payload_verified: Literal[True] = True
    metrics: DatasetQualityMetrics


class MissingInterval(Record):
    instrument_id: Identifier
    timeframe: Timeframe
    trading_date: date
    start_time_utc: AwareDatetime | None
    end_time_utc: AwareDatetime | None
    missing_bars: int
    cause: MissingCauseCategory
    eligible_for_reingestion: bool


class InstrumentQuality(Record):
    instrument_id: Identifier
    timeframe: Timeframe
    invalid_ohlcv_records: int
    out_of_session_records: int
    conflicting_records: int
    duplicate_records: int
    quarantined_records: int
    rejected_records: int


class InvalidRecords(Page[InstrumentQuality]):
    invalid_ohlcv_records: int
    rejected_records: int
    quarantined_records: int


class PurposeReadiness(Record):
    purpose: ResearchPurpose
    status: Literal["ready", "blocked", "unverified"]
    blocking_reasons: tuple[Identifier, ...]


class Readiness(Record):
    revision: ReportRevision
    scope: DataScope
    assessments: tuple[PurposeReadiness, ...]


class CalendarDay(Record):
    trading_date: date
    status: CalendarDayStatus
    is_trading_day: bool
    scope: DataScope
    evidence: Literal["observed", "unverified", "missing"]
    revision: int | None = None
    availability_time_utc: AwareDatetime | None = None


class CorpAction(Record):
    scope: DataScope
    action_id: Identifier
    instrument_id: Identifier
    action_type: CorporateActionType
    ex_date: date
    effective_date: date
    availability_time_utc: AwareDatetime | None
    availability_source: AvailabilitySource
    ingestion_time_utc: AwareDatetime
    revision: int
    ratio_numerator: int | None
    ratio_denominator: int | None
    cash_amount_inr: Decimal | None
    currency: Annotated[str, Field(pattern=r"^[A-Z]{3}$")]
    formula_supported: bool


class CoverageWindow(Record):
    coverage_from: date
    coverage_to: date
    is_complete: bool
    revision: int


class ConstituentCoverage(Record):
    index_id: Identifier
    known_as_of_utc: AwareDatetime
    scope: DataScope
    recorded_complete: bool
    uncovered_date_ranges: tuple[tuple[date, date], ...]
    windows: Page[CoverageWindow]


class ReferenceStatus(Record):
    scope: DataScope
    verification: Literal["verified", "unverified"]
    snapshot_id: Identifier | None
    snapshot_digest: Digest | None
    contains_synthetic_imports: bool
    blocking_reasons: tuple[Identifier, ...]


class PlanSummary(Record):
    plan_id: Identifier
    dataset_id: Identifier
    dataset_version: Identifier
    provider: Identifier
    timeframe: Timeframe
    start_time_utc: AwareDatetime
    effective_end_time_utc: AwareDatetime
    total_jobs: int
    counts_by_status: dict[JobStatus, int]
    total_returned_rows: int
    total_published_rows: int
    total_rejected_rows: int
    total_quarantined_rows: int
    coverage_verified: Literal[False] = False


class JobSummary(Record):
    job_id: Identifier
    plan_id: Identifier
    instrument_id: Identifier
    timeframe: Timeframe
    status: JobStatus
    start_time_utc: AwareDatetime
    end_time_utc: AwareDatetime
    updated_at_utc: AwareDatetime
    next_retry_at_utc: AwareDatetime | None
    attempt_count: int
    max_attempts: int
    failure_category: FailureCategory | None
    returned_rows: int
    published_rows: int
    rejected_rows: int
    quarantined_rows: int


class AttemptSummary(Record):
    attempt_number: int
    started_at_utc: AwareDatetime
    finished_at_utc: AwareDatetime | None
    outcome: JobStatus | Literal["DISPATCHED_INFLIGHT", "unknown"]
    http_attempts_used: int
    failure_category: FailureCategory | None
