"""Immutable versioned contracts for point-in-time reference data and governance."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.market_data.candles import AvailabilitySource
from quantedge.market_data.instruments import InstrumentLifecycleEvent
from quantedge.market_data.sessions import TradingDayEntry

REFERENCE_DATA_SCHEMA_VERSION = "1.0.0"
SUPPORTED_REFERENCE_DATA_SCHEMA_VERSIONS = frozenset({REFERENCE_DATA_SCHEMA_VERSION})


def _require_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC.")
    return value.astimezone(UTC)


def _optional_utc(value: datetime | None, field_name: str) -> datetime | None:
    if value is None:
        return None
    return _require_utc(value, field_name)


def _require_non_empty(value: str, field_name: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise ValueError(f"{field_name} must not be blank.")
    return stripped


class VerificationStatus(StrEnum):
    """Evidence-backed verification status for external data governance or coverage."""

    UNVERIFIED = "UNVERIFIED"
    PARTIALLY_VERIFIED = "PARTIALLY_VERIFIED"
    VERIFIED = "VERIFIED"
    BLOCKED = "BLOCKED"


class SourceProvenance(BaseModel):
    """Source attribution and content provenance for reference records."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: str = Field(min_length=1)
    source_name: str = Field(min_length=1)
    source_document: str | None = Field(default=None)
    source_checksum_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    is_synthetic: bool = Field(default=False)
    retrieved_at_utc: datetime | None = Field(default=None)
    notes: str = Field(default="")

    @field_validator("source_id", "source_name")
    @classmethod
    def _clean_required(cls, value: str, info: object) -> str:
        return _require_non_empty(value, str(getattr(info, "field_name", "token")))

    @field_validator("retrieved_at_utc")
    @classmethod
    def _clean_retrieved(cls, value: datetime | None) -> datetime | None:
        return _optional_utc(value, "retrieved_at_utc")


class ProviderFindingStatus(StrEnum):
    CONFIRMED = "CONFIRMED"
    DENIED = "DENIED"
    UNRESOLVED = "UNRESOLVED"


class ProviderGovernanceFinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    topic: str
    status: ProviderFindingStatus
    summary: str


class SourceGovernanceRecord(BaseModel):
    """Explicit permission & retention matrix per external data source (default unapproved)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=REFERENCE_DATA_SCHEMA_VERSION, min_length=1)
    source_id: str = Field(min_length=1)
    source_name: str = Field(min_length=1)
    verification_status: VerificationStatus = Field(default=VerificationStatus.UNVERIFIED)
    historical_retrieval_approved: bool = Field(default=False)
    local_storage_approved: bool = Field(default=False)
    retention_post_expiry_approved: bool = Field(default=False)
    cloud_storage_approved: bool = Field(default=False)
    derived_research_approved: bool = Field(default=False)
    redistribution_approved: bool = Field(default=False)
    applicable_restrictions: tuple[str, ...] = Field(default=())
    permission_evidence: tuple[str, ...] = Field(default=())
    verified_at_utc: datetime | None = Field(default=None)
    provider_findings: tuple[ProviderGovernanceFinding, ...] = Field(
        default=(), exclude_if=lambda v: not v
    )
    written_response_date: date | None = Field(default=None, exclude_if=lambda v: v is None)
    notes: str = Field(default="")

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_REFERENCE_DATA_SCHEMA_VERSIONS | {"1.1.0"}:
            raise ValueError(f"Unsupported SourceGovernanceRecord schema_version: {value!r}")
        return value

    @field_validator("source_id", "source_name")
    @classmethod
    def _clean_ids(cls, value: str, info: object) -> str:
        return _require_non_empty(value, str(getattr(info, "field_name", "token")))

    @field_validator("verified_at_utc")
    @classmethod
    def _validate_verified_dt(cls, value: datetime | None) -> datetime | None:
        return _optional_utc(value, "verified_at_utc")

    @model_validator(mode="after")
    def _require_evidence_when_verified(self) -> SourceGovernanceRecord:
        any_approved = any(
            (
                self.historical_retrieval_approved,
                self.local_storage_approved,
                self.retention_post_expiry_approved,
                self.cloud_storage_approved,
                self.derived_research_approved,
                self.redistribution_approved,
            )
        )
        if any_approved and not self.permission_evidence:
            raise ValueError(
                "Licensing approval flags cannot be True without supporting permission_evidence."
            )
        if self.verification_status == VerificationStatus.VERIFIED and (
            self.verified_at_utc is None or not self.permission_evidence
        ):
            raise ValueError(
                "VerificationStatus.VERIFIED requires verified_at_utc and permission_evidence."
            )
        return self

    def is_permission_granted(self, permission_field: str) -> bool:
        """Return True strictly when verified AND explicit permission flag is True."""
        allowed_fields = {
            "historical_retrieval_approved",
            "local_storage_approved",
            "retention_post_expiry_approved",
            "cloud_storage_approved",
            "derived_research_approved",
            "redistribution_approved",
        }
        if permission_field not in allowed_fields:
            raise ValueError(f"Unknown governance permission field: {permission_field!r}")
        if self.verification_status in {VerificationStatus.UNVERIFIED, VerificationStatus.BLOCKED}:
            return False
        return bool(getattr(self, permission_field))


class SourceAcquisitionChecklistItem(BaseModel):
    """Structured acquisition/clarification requirement prior to real ingestion."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    item_id: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    category: str = Field(min_length=1)
    title: str = Field(min_length=1)
    required_information: tuple[str, ...] = Field(min_length=1)
    official_source_verification_needed: bool = Field(default=True)
    written_vendor_clarification_needed: bool = Field(default=False)
    status: VerificationStatus = Field(default=VerificationStatus.UNVERIFIED)
    blockers: tuple[str, ...] = Field(default=())


class CorporateActionType(StrEnum):
    """Canonical corporate action event categories."""

    SPLIT = "SPLIT"
    REVERSE_SPLIT = "REVERSE_SPLIT"
    BONUS = "BONUS"
    CASH_DIVIDEND = "CASH_DIVIDEND"
    RIGHTS = "RIGHTS"
    MERGER_DEMERGER = "MERGER_DEMERGER"
    OTHER_UNSUPPORTED = "OTHER_UNSUPPORTED"


class PriceSeriesMode(StrEnum):
    """Explicit separation between execution raw series and adjusted research series."""

    RAW_EXECUTION = "RAW_EXECUTION"
    SPLIT_BONUS_ADJUSTED_RESEARCH = "SPLIT_BONUS_ADJUSTED_RESEARCH"
    TOTAL_RETURN_RESEARCH = "TOTAL_RETURN_RESEARCH"


class CorporateActionRecord(BaseModel):
    """Immutable point-in-time corporate action ledger entry with exact Decimal/rational inputs."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=REFERENCE_DATA_SCHEMA_VERSION, min_length=1)
    action_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    action_type: CorporateActionType
    announcement_date: date | None = Field(default=None)
    ex_date: date
    record_date: date | None = Field(default=None)
    effective_date: date
    availability_time_utc: datetime | None = Field(default=None)
    availability_source: AvailabilitySource = Field(default=AvailabilitySource.UNKNOWN)
    ingestion_time_utc: datetime
    revision: int = Field(default=1, ge=1)
    source_id: str = Field(min_length=1)
    source_document: str | None = Field(default=None)
    ratio_numerator: int | None = Field(default=None, gt=0)
    ratio_denominator: int | None = Field(default=None, gt=0)
    cash_amount_inr: Decimal | None = Field(default=None)
    currency: str = Field(default="INR", min_length=3, max_length=3)
    formula_supported: bool = Field(default=True)
    notes: str = Field(default="")

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_REFERENCE_DATA_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported CorporateActionRecord schema_version: {value!r}")
        return value

    @field_validator("action_id", "instrument_id", "source_id")
    @classmethod
    def _clean_tokens(cls, value: str, info: object) -> str:
        return _require_non_empty(value, str(getattr(info, "field_name", "token")))

    @field_validator("availability_time_utc", "ingestion_time_utc")
    @classmethod
    def _validate_dt(cls, value: datetime | None, info: object) -> datetime | None:
        return _optional_utc(value, str(getattr(info, "field_name", "timestamp")))

    @field_validator("cash_amount_inr")
    @classmethod
    def _validate_cash_amount(cls, value: Decimal | None) -> Decimal | None:
        if value is not None and (not value.is_finite() or value <= Decimal("0")):
            raise ValueError("cash_amount_inr must be a finite positive Decimal.")
        return value

    @model_validator(mode="after")
    def _validate_action_semantics(self) -> CorporateActionRecord:
        if self.effective_date < self.ex_date:
            raise ValueError("effective_date cannot precede ex_date.")
        if self.availability_source == AvailabilitySource.UNKNOWN:
            if self.availability_time_utc is not None:
                raise ValueError("availability_time_utc must be None when availability=UNKNOWN.")
        elif self.availability_time_utc is None:
            raise ValueError("availability_time_utc is required for OBSERVED/ESTIMATED_RULE.")

        if self.action_type == CorporateActionType.SPLIT:
            if self.ratio_numerator is None or self.ratio_denominator is None:
                raise ValueError("SPLIT requires positive integer ratio_numerator and denominator.")
            if self.ratio_numerator <= self.ratio_denominator:
                raise ValueError("SPLIT requires ratio_numerator > ratio_denominator (e.g. 5:1).")
        elif self.action_type == CorporateActionType.REVERSE_SPLIT:
            if self.ratio_numerator is None or self.ratio_denominator is None:
                raise ValueError("REVERSE_SPLIT requires positive ratio_numerator and denominator.")
            if self.ratio_numerator >= self.ratio_denominator:
                raise ValueError("REVERSE_SPLIT requires ratio_numerator < ratio_denominator.")
        elif self.action_type == CorporateActionType.BONUS:
            if self.ratio_numerator is None or self.ratio_denominator is None:
                raise ValueError("BONUS requires bonus:held integer ratio (e.g. 1:1).")
        elif self.action_type == CorporateActionType.CASH_DIVIDEND:
            if self.cash_amount_inr is None:
                raise ValueError("CASH_DIVIDEND requires positive Decimal cash_amount_inr.")
        elif (
            self.action_type
            in {
                CorporateActionType.RIGHTS,
                CorporateActionType.MERGER_DEMERGER,
                CorporateActionType.OTHER_UNSUPPORTED,
            }
            and self.formula_supported
        ):
            raise ValueError(
                f"{self.action_type.value} cannot set formula_supported=True without an "
                "explicit verified valuation rule; keep formula_supported=False."
            )
        return self


class IndexConstituentRecord(BaseModel):
    """Immutable point-in-time index membership interval record."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=REFERENCE_DATA_SCHEMA_VERSION, min_length=1)
    record_id: str = Field(min_length=1)
    index_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    effective_from: date
    effective_to: date | None = Field(default=None)
    announcement_time_utc: datetime | None = Field(default=None)
    availability_time_utc: datetime | None = Field(default=None)
    availability_source: AvailabilitySource = Field(default=AvailabilitySource.UNKNOWN)
    ingestion_time_utc: datetime
    revision: int = Field(default=1, ge=1)
    change_reason: str = Field(default="")
    source_id: str = Field(min_length=1)
    source_document: str | None = Field(default=None)

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_REFERENCE_DATA_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported IndexConstituentRecord schema_version: {value!r}")
        return value

    @field_validator("record_id", "index_id", "instrument_id", "source_id")
    @classmethod
    def _clean_tokens(cls, value: str, info: object) -> str:
        return _require_non_empty(value, str(getattr(info, "field_name", "token")))

    @field_validator("announcement_time_utc", "availability_time_utc", "ingestion_time_utc")
    @classmethod
    def _validate_dt(cls, value: datetime | None, info: object) -> datetime | None:
        return _optional_utc(value, str(getattr(info, "field_name", "timestamp")))

    @model_validator(mode="after")
    def _validate_intervals(self) -> IndexConstituentRecord:
        if self.effective_to is not None and self.effective_to < self.effective_from:
            raise ValueError("effective_to must be >= effective_from.")
        if self.availability_source == AvailabilitySource.UNKNOWN:
            if self.availability_time_utc is not None:
                raise ValueError("availability_time_utc must be None when availability=UNKNOWN.")
        elif self.availability_time_utc is None:
            raise ValueError("availability_time_utc is required for OBSERVED/ESTIMATED_RULE.")
        return self

    def covers_date(self, as_of: date) -> bool:
        """Return True if membership interval includes `as_of`."""
        if as_of < self.effective_from:
            return False
        return not (self.effective_to is not None and as_of > self.effective_to)


class IndexCoverageWindow(BaseModel):
    """Explicit declaration of index constituent coverage completeness."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=REFERENCE_DATA_SCHEMA_VERSION, min_length=1)
    coverage_id: str = Field(min_length=1)
    index_id: str = Field(min_length=1)
    coverage_from: date
    coverage_to: date
    is_complete: bool
    is_synthetic: bool = Field(default=False)
    revision: int = Field(default=1, ge=1)
    ingestion_time_utc: datetime
    source_id: str = Field(min_length=1)
    source_document: str | None = Field(default=None)
    notes: str = Field(default="")

    @field_validator("coverage_id", "index_id", "source_id")
    @classmethod
    def _clean_tokens(cls, value: str, info: object) -> str:
        return _require_non_empty(value, str(getattr(info, "field_name", "token")))

    @field_validator("ingestion_time_utc")
    @classmethod
    def _validate_dt(cls, value: datetime) -> datetime:
        return _require_utc(value, "ingestion_time_utc")

    @model_validator(mode="after")
    def _validate_dates(self) -> IndexCoverageWindow:
        if self.coverage_to < self.coverage_from:
            raise ValueError("coverage_to must be >= coverage_from.")
        return self


class ReferenceSnapshot(BaseModel):
    """Deterministic fingerprint of reference data state used by a pipeline or backtest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=REFERENCE_DATA_SCHEMA_VERSION)
    snapshot_id: str = Field(min_length=16, max_length=64)
    created_at_utc: datetime
    calendar_count: int = Field(ge=0)
    corporate_action_count: int = Field(ge=0)
    constituent_record_count: int = Field(ge=0)
    lifecycle_event_count: int = Field(ge=0)
    governance_record_count: int = Field(ge=0)
    content_fingerprint_sha256: str = Field(min_length=64, max_length=64)
    contains_synthetic_fixtures: bool
    authoritative_research_ready: bool
    blocking_reasons: tuple[str, ...] = Field(default=())


class LocalFixtureBundle(BaseModel):
    """Validated bundle for explicitly authorized local synthetic reference fixtures."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=REFERENCE_DATA_SCHEMA_VERSION, min_length=1)
    is_synthetic: bool
    provenance: SourceProvenance
    calendar_entries: tuple[TradingDayEntry, ...] = Field(default=())
    corporate_actions: tuple[CorporateActionRecord, ...] = Field(default=())
    index_constituents: tuple[IndexConstituentRecord, ...] = Field(default=())
    index_coverage: tuple[IndexCoverageWindow, ...] = Field(default=())
    lifecycle_events: tuple[InstrumentLifecycleEvent, ...] = Field(default=())
    governance_records: tuple[SourceGovernanceRecord, ...] = Field(default=())

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_REFERENCE_DATA_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported LocalFixtureBundle schema_version: {value!r}")
        return value
