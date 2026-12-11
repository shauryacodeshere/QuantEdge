"""Immutable contracts for expected coverage, reconciliation, readiness, and reports."""

from __future__ import annotations

from datetime import UTC, date, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.market_data.instruments import InstrumentTradingStatus
from quantedge.market_data.sessions import CalendarDayStatus, Timeframe

QUALITY_REPORT_SCHEMA_VERSION = "1.1.0"
SUPPORTED_QUALITY_REPORT_SCHEMA_VERSIONS = frozenset({"1.0.0", QUALITY_REPORT_SCHEMA_VERSION})
READINESS_POLICY_VERSION = "1.1.0"


def _require_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC.")
    return value.astimezone(UTC)


class IntervalClassification(StrEnum):
    """Mutually exclusive classification of market-data intervals during reconciliation."""

    EXPECTED_AND_PRESENT = "EXPECTED_AND_PRESENT"
    EXPECTED_BUT_MISSING = "EXPECTED_BUT_MISSING"
    REJECTED_OR_QUARANTINED = "REJECTED_OR_QUARANTINED"
    KNOWN_MARKET_CLOSURE = "KNOWN_MARKET_CLOSURE"
    KNOWN_INSTRUMENT_SUSPENSION = "KNOWN_INSTRUMENT_SUSPENSION"
    PROVIDER_REPORTED_NO_DATA = "PROVIDER_REPORTED_NO_DATA"
    UNEXPECTED_OR_OUT_OF_SESSION = "UNEXPECTED_OR_OUT_OF_SESSION"
    UNKNOWN_OR_UNRESOLVED = "UNKNOWN_OR_UNRESOLVED"


class MissingCauseCategory(StrEnum):
    """Evidence-based root-cause classification for missing historical bars."""

    INGESTION_NOT_ATTEMPTED = "INGESTION_NOT_ATTEMPTED"
    INGESTION_JOB_FAILED = "INGESTION_JOB_FAILED"
    QUARANTINED_OR_REJECTED = "QUARANTINED_OR_REJECTED"
    PROVIDER_NO_DATA_AMBIGUOUS = "PROVIDER_NO_DATA_AMBIGUOUS"
    CALENDAR_UNVERIFIED = "CALENDAR_UNVERIFIED"
    UNRESOLVED_WITHIN_COMPLETED_JOB = "UNRESOLVED_WITHIN_COMPLETED_JOB"


class ResearchPurpose(StrEnum):
    """Distinct downstream research workflows with strict gating requirements."""

    EXPLORATORY_ANALYSIS = "EXPLORATORY_ANALYSIS"
    REPRODUCIBLE_BACKTESTING = "REPRODUCIBLE_BACKTESTING"
    POINT_IN_TIME_STRATEGY_RESEARCH = "POINT_IN_TIME_STRATEGY_RESEARCH"
    EXECUTION_PRICE_SIMULATION = "EXECUTION_PRICE_SIMULATION"
    TOTAL_RETURN_RESEARCH = "TOTAL_RETURN_RESEARCH"


class ExpectedSessionExpectation(BaseModel):
    """Single `(instrument_id, trading_date, timeframe)` expected candle calculation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    trading_date: date
    timeframe: Timeframe
    calendar_status: CalendarDayStatus
    instrument_status: InstrumentTradingStatus
    expected_bars: int | None = Field(default=None, ge=0)
    is_shortened_session: bool = Field(default=False)
    segment_count: int = Field(default=0, ge=0)
    incomplete_tail_clipped: bool = Field(default=False)
    session_open_utc: datetime | None = Field(default=None)
    session_close_utc: datetime | None = Field(default=None)
    classification_hint: IntervalClassification

    @field_validator("session_open_utc", "session_close_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime | None, info: object) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, str(getattr(info, "field_name", "timestamp")))


class ExpectedCoverageSummary(BaseModel):
    """Expected bar count summary explicitly isolating unknown calendar gaps."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=QUALITY_REPORT_SCHEMA_VERSION)
    instrument_id: str = Field(min_length=1)
    timeframe: Timeframe
    start_date: date
    end_date: date
    as_of_utc: datetime
    reference_snapshot_id: str | None = Field(default=None)
    total_calendar_days: int = Field(ge=0)
    verified_active_trading_days: int = Field(ge=0)
    known_closed_days: int = Field(ge=0)
    known_unavailable_days: int = Field(ge=0)
    unknown_calendar_days: int = Field(ge=0)
    verified_expected_bars: int = Field(ge=0)
    total_expected_bars: int | None = Field(default=None, ge=0)
    expectations: tuple[ExpectedSessionExpectation, ...] = Field(default=())

    @model_validator(mode="after")
    def _check_denominator_integrity(self) -> ExpectedCoverageSummary:
        if self.unknown_calendar_days > 0 and self.total_expected_bars is not None:
            raise ValueError("total_expected_bars must be None when unknown_calendar_days > 0.")
        return self


class MissingIntervalDiagnostic(BaseModel):
    """Deterministic evidence-backed missing-interval record for targeted re-ingestion."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    timeframe: Timeframe
    trading_date: date
    start_time_utc: datetime | None = Field(default=None)
    end_time_utc: datetime | None = Field(default=None)
    missing_bars: int = Field(ge=1)
    cause: MissingCauseCategory
    evidence: str = Field(min_length=1)
    job_id: str | None = Field(default=None)
    quarantine_id: str | None = Field(default=None)
    eligible_for_reingestion: bool


class InstrumentQualityMetrics(BaseModel):
    """Per-instrument reconciled data quality metrics preserving undefined denominators."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    timeframe: Timeframe
    expected_candles: int | None = Field(default=None, ge=0)
    verified_expected_candles: int = Field(ge=0)
    valid_observed_candles: int = Field(ge=0)
    incomplete_observed_candles: int = Field(ge=0)
    missing_intervals: int = Field(ge=0)
    coverage_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    expected_and_present_bars: int = Field(ge=0)
    expected_but_missing_bars: int = Field(ge=0)
    quarantined_shortfall_bars: int = Field(ge=0)
    provider_no_data_bars: int = Field(ge=0)
    known_closed_days: int = Field(ge=0)
    known_unavailable_days: int = Field(ge=0)
    unknown_calendar_days: int = Field(ge=0)
    unexpected_out_of_session_bars: int = Field(ge=0)
    duplicate_records: int = Field(ge=0)
    conflicting_records: int = Field(ge=0)
    invalid_ohlcv_records: int = Field(ge=0)
    out_of_session_records: int = Field(ge=0)
    unknown_availability_records: int = Field(ge=0)
    unverified_adjustment_records: int = Field(ge=0)
    quarantined_records: int = Field(ge=0)
    rejected_records: int = Field(ge=0)
    reference_coverage_complete: bool


class SessionQualityMetrics(BaseModel):
    """Per-trading-date quality rollup across reconciled instruments."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trading_date: date
    timeframe: Timeframe
    verified_expected_candles: int = Field(ge=0)
    valid_observed_candles: int = Field(ge=0)
    missing_intervals: int = Field(ge=0)
    quarantined_shortfall_bars: int = Field(ge=0)
    provider_no_data_bars: int = Field(ge=0)
    out_of_session_records: int = Field(ge=0)
    unknown_calendar_instruments: int = Field(ge=0)
    coverage_pct: float | None = Field(default=None, ge=0.0, le=100.0)


class DatasetQualityMetrics(BaseModel):
    """Dataset-wide aggregate metrics and mutually exclusive interval classification counts."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    expected_candles: int | None = Field(default=None, ge=0)
    verified_expected_candles: int = Field(ge=0)
    valid_observed_candles: int = Field(ge=0)
    incomplete_observed_candles: int = Field(ge=0)
    missing_intervals: int = Field(ge=0)
    coverage_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    duplicate_records: int = Field(ge=0)
    conflicting_records: int = Field(ge=0)
    invalid_ohlcv_records: int = Field(ge=0)
    out_of_session_records: int = Field(ge=0)
    unknown_availability_records: int = Field(ge=0)
    unverified_adjustment_records: int = Field(ge=0)
    quarantined_records: int = Field(ge=0)
    rejected_records: int = Field(ge=0)
    reference_coverage_complete: bool
    interval_breakdown: dict[IntervalClassification, int]


class ReadinessGateCheck(BaseModel):
    """Single deterministic check evaluated during research-readiness gating."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    gate_name: str = Field(min_length=1)
    passed: bool
    detail: str = Field(min_length=1)


class ResearchReadinessAssessment(BaseModel):
    """Explicit readiness decision for a specific downstream research purpose."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    purpose: ResearchPurpose
    is_ready: bool
    blocking_reasons: tuple[str, ...] = Field(default=())
    gate_checks: tuple[ReadinessGateCheck, ...] = Field(default=())


class IngestionJobEvidenceRecord(BaseModel):
    """Frozen snapshot of an ingestion job's state at reconciliation report creation time."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    job_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    status: str = Field(min_length=1)
    attempt_count: int = Field(ge=0)
    start_time_utc: datetime
    end_time_utc: datetime
    returned_rows: int = Field(ge=0)
    published_rows: int = Field(ge=0)
    rejected_rows: int = Field(ge=0)
    quarantined_rows: int = Field(ge=0)
    bronze_artifact_id: str | None = Field(default=None)
    warehouse_batch_id: str | None = Field(default=None)
    quarantine_id: str | None = Field(default=None)
    updated_at_utc: datetime

    @field_validator("start_time_utc", "end_time_utc", "updated_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: object) -> datetime:
        return _require_utc(value, str(getattr(info, "field_name", "timestamp")))


class DatasetReconciliationReport(BaseModel):
    """Immutable, reproducible reconciliation and readiness artifact linked to exact snapshots."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=QUALITY_REPORT_SCHEMA_VERSION, min_length=1)
    report_id: str = Field(min_length=16, max_length=64)
    readiness_policy_version: str = Field(default=READINESS_POLICY_VERSION, min_length=1)
    dataset_id: str = Field(min_length=1)
    dataset_version: str = Field(min_length=1)
    dataset_lifecycle_state: str = Field(min_length=1)
    dataset_health_state: str = Field(min_length=1)
    dataset_snapshot_digest: str | None = Field(default=None)
    reference_snapshot_id: str | None = Field(default=None)
    timeframe: Timeframe
    start_date: date
    end_date: date
    as_of_utc: datetime
    calendar_as_of_utc: datetime | None = Field(default=None)
    lifecycle_as_of_utc: datetime | None = Field(default=None)
    created_at_utc: datetime
    quarantine_evidence_ids: tuple[str, ...] = Field(default=())
    ingestion_evidence: tuple[IngestionJobEvidenceRecord, ...] = Field(default=())
    ingestion_evidence_sha256: str | None = Field(default=None)
    dataset_metrics: DatasetQualityMetrics
    per_instrument_metrics: tuple[InstrumentQualityMetrics, ...] = Field(default=())
    per_session_metrics: tuple[SessionQualityMetrics, ...] = Field(default=())
    missing_diagnostics: tuple[MissingIntervalDiagnostic, ...] = Field(default=())
    readiness_assessments: tuple[ResearchReadinessAssessment, ...] = Field(default=())
    notes: tuple[str, ...] = Field(default=())

    @field_validator("schema_version")
    @classmethod
    def _check_version(cls, value: str) -> str:
        if value not in SUPPORTED_QUALITY_REPORT_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported quality report schema_version: {value!r}")
        return value

    @field_validator("as_of_utc", "created_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: object) -> datetime:
        return _require_utc(value, str(getattr(info, "field_name", "timestamp")))

    @field_validator("calendar_as_of_utc", "lifecycle_as_of_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None, info: object) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, str(getattr(info, "field_name", "timestamp")))


class QualityReportRevisionEntry(BaseModel):
    """Index record tracking immutable report revisions and integrity metadata."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=QUALITY_REPORT_SCHEMA_VERSION)
    readiness_policy_version: str = Field(default=READINESS_POLICY_VERSION)
    report_id: str = Field(min_length=16, max_length=64)
    revision: int = Field(ge=1)
    dataset_id: str = Field(min_length=1)
    dataset_version: str = Field(min_length=1)
    dataset_snapshot_digest: str | None = Field(default=None)
    reference_snapshot_id: str | None = Field(default=None)
    ingestion_evidence_sha256: str | None = Field(default=None)
    relative_path: str = Field(min_length=1)
    sha256_checksum: str = Field(min_length=64, max_length=64)
    created_at_utc: datetime
