"""Immutable Pydantic contracts for deterministic event-driven backtesting (Phase 2A)."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.backtesting.exceptions import BacktestGovernanceError
from quantedge.backtesting.execution_sim import (
    AmbiguousIntrabarPolicy,
    SimulationExecutionPolicy,
)
from quantedge.backtesting.orders import ExecutionProfile, ExecutionReport
from quantedge.features.contracts import FeatureConfig, FeatureManifest
from quantedge.market_data import IST, AdjustmentStatus, Timeframe
from quantedge.portfolio import (
    AccountingPolicy,
    AccountingReport,
    EffectiveFeeSchedule,
    FeeScheduleError,
    FeeScheduleRegistry,
    FeeSourceStatus,
    IntradayEodPolicy,
    PositionSizingPolicy,
    SaleProceedsAvailabilityMode,
    SettlementVerificationStatus,
)
from quantedge.portfolio.position_ledger import PositionLedgerEntry
from quantedge.storage import (
    DatasetHealthState,
    DatasetLifecycleState,
    IntegrityCheckMode,
    validate_safe_token,
)
from quantedge.strategies import StrategyState, TradingSignal


class CorporateActionCoverage(BaseModel):
    """Explicit corporate-action ledger coverage claim separating missing data from zero events."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    covered_instrument_ids: tuple[str, ...] = Field(min_length=1)
    covered_from_date: date
    covered_to_date: date
    is_verified: bool = Field(default=False)
    contains_synthetic: bool = Field(default=True)
    source_id: str = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_range(self) -> CorporateActionCoverage:
        if self.covered_to_date < self.covered_from_date:
            raise ValueError("covered_to_date must be >= covered_from_date.")
        return self


def validate_authoritative_execution_policy(ep: SimulationExecutionPolicy) -> str | None:
    """Return error reason if `ep` contains non-authoritative optimistic settings, else None."""
    if ep.ambiguity_policy == AmbiguousIntrabarPolicy.OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC:
        return "AUTHORITATIVE_BACKTEST forbids OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC."
    if ep.allow_limit_touch_fill or not ep.require_limit_cross:
        return "AUTHORITATIVE_BACKTEST forbids allow_limit_touch_fill=True."
    if ep.allow_post_close_execution or not ep.require_verified_calendar:
        return "AUTHORITATIVE_BACKTEST forbids unverified calendar or post-close execution."
    if not ep.enforce_sell_inventory_reservation:
        return "AUTHORITATIVE_BACKTEST requires enforce_sell_inventory_reservation=True."
    return None


def validate_authoritative_accounting_policy(
    *,
    accounting_policy: AccountingPolicy | None,
    fee_schedules: tuple[EffectiveFeeSchedule, ...],
    adjustment_status: AdjustmentStatus,
    start_time_utc: datetime,
    end_time_utc: datetime,
) -> str | None:
    """Enforce verified fees, settlement rules, EOD policy & raw prices for authoritative runs."""
    if accounting_policy is None:
        return None
    if not accounting_policy.require_raw_prices_for_authoritative:
        return "AUTHORITATIVE_BACKTEST requires require_raw_prices_for_authoritative=True."
    if not accounting_policy.require_verified_fee_schedule_for_authoritative:
        return (
            "AUTHORITATIVE_BACKTEST requires require_verified_fee_schedule_for_authoritative=True."
        )
    if adjustment_status != AdjustmentStatus.RAW:
        return (
            f"AUTHORITATIVE_BACKTEST portfolio accounting requires AdjustmentStatus.RAW, "
            f"got {adjustment_status.value!r}."
        )
    if accounting_policy.intraday_eod_policy == IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE:
        return (
            "IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE is unsupported for "
            "authoritative or research portfolio accounting."
        )
    sp = accounting_policy.settlement_policy
    if sp.sale_proceeds_mode == SaleProceedsAvailabilityMode.IMMEDIATE_RESEARCH_ASSUMPTION:
        return (
            "AUTHORITATIVE_BACKTEST forbids "
            "SaleProceedsAvailabilityMode.IMMEDIATE_RESEARCH_ASSUMPTION."
        )
    if sp.verification_status != SettlementVerificationStatus.VERIFIED:
        return (
            f"AUTHORITATIVE_BACKTEST forbids {sp.verification_status.value!r} settlement "
            f"policy {sp.policy_id!r}; VERIFIED required."
        )
    start_date = start_time_utc.astimezone(IST).date()
    end_date = end_time_utc.astimezone(IST).date()
    if sp.effective_from is None or sp.effective_to is None:
        return (
            "AUTHORITATIVE_BACKTEST settlement_policy requires explicit effective_from and "
            "effective_to date bounds."
        )
    if sp.effective_from > start_date or sp.effective_to < end_date:
        return (
            f"AUTHORITATIVE_BACKTEST settlement_policy [{sp.effective_from}, {sp.effective_to}] "
            f"does not cover replay window [{start_date}, {end_date}]."
        )

    if not sp.source_document.strip() or sp.source_document == "synthetic_unverified":
        return "Authoritative settlement requires a verified source document."

    if not fee_schedules:
        return (
            "AUTHORITATIVE_BACKTEST portfolio accounting requires explicit verified fee_schedules."
        )
    for s in fee_schedules:
        if s.verification.status != FeeSourceStatus.VERIFIED:
            return (
                f"AUTHORITATIVE_BACKTEST forbids {s.verification.status.value!r} fee schedule "
                f"{s.schedule_id!r}; VERIFIED required."
            )
    try:
        reg = FeeScheduleRegistry(fee_schedules)
        cur = start_date
        while cur <= end_date:
            reg.resolve_for_date(cur, require_verified=True)
            cur += timedelta(days=1)
    except FeeScheduleError as exc:
        return (
            "AUTHORITATIVE_BACKTEST fee_schedules must contiguously cover replay range "
            f"[{start_date.isoformat()}, {end_date.isoformat()}]: {exc}"
        )
    return None


def _require_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC.")
    return value.astimezone(UTC)


class ResearchRunMode(StrEnum):
    """Distinguishes exploratory synthetic tests from authoritative research runs."""

    SYNTHETIC_EXPLORATORY = "SYNTHETIC_EXPLORATORY"
    RESEARCH_DIAGNOSTIC = "RESEARCH_DIAGNOSTIC"
    AUTHORITATIVE_BACKTEST = "AUTHORITATIVE_BACKTEST"


class AvailabilityPolicy(StrEnum):
    """Defines how historical bar `availability_time` & `availability_source` are enforced."""

    OBSERVED_ONLY = "OBSERVED_ONLY"
    ESTIMATED_POLICY_ALLOWED = "ESTIMATED_POLICY_ALLOWED"


class SessionFilterPolicy(StrEnum):
    """Controls exchange session filtering during chronological market replay."""

    VERIFIED_REGULAR_ONLY = "VERIFIED_REGULAR_ONLY"
    INCLUDE_SPECIAL_SESSIONS = "INCLUDE_SPECIAL_SESSIONS"
    ALLOW_UNVERIFIED_CALENDAR = "ALLOW_UNVERIFIED_CALENDAR"


class BacktestRunLifecycleState(StrEnum):
    """Lifecycle states of a backtesting replay run."""

    INITIALIZED = "INITIALIZED"
    VALIDATING_DATA = "VALIDATING_DATA"
    WARMING_UP = "WARMING_UP"
    REPLAYING = "REPLAYING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class ExecutionTimingPolicy(BaseModel):
    """Explicit execution eligibility policy preventing same-bar-open look-ahead."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    execution_delay_seconds: int = Field(default=1, ge=0, le=3_600)
    prevent_same_bar_open_execution: bool = Field(default=True)

    @model_validator(mode="after")
    def _require_non_same_bar_open(self) -> ExecutionTimingPolicy:
        if not self.prevent_same_bar_open_execution:
            raise ValueError(
                "prevent_same_bar_open_execution must remain True to block "
                "close-to-open look-ahead."
            )
        return self


class BacktestSimulationPolicy(BaseModel):
    """Combined availability, session filtering, and execution timing simulation policy."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    availability_policy: AvailabilityPolicy = Field(
        default=AvailabilityPolicy.ESTIMATED_POLICY_ALLOWED
    )
    allow_unknown_availability: bool = Field(default=False)
    estimated_availability_delay_seconds: int = Field(default=0, ge=0, le=3_600)
    session_filter_policy: SessionFilterPolicy = Field(
        default=SessionFilterPolicy.VERIFIED_REGULAR_ONLY
    )
    exclude_post_close: bool = Field(default=True)
    require_verified_calendar: bool = Field(default=True)
    execution_timing: ExecutionTimingPolicy = Field(default_factory=ExecutionTimingPolicy)


class IndexUniverseSelection(BaseModel):
    """Freeze a complete index universe as it was known at replay start."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    index_id: str = Field(min_length=1)
    reference_snapshot_id: str = Field(min_length=16, max_length=64)
    known_as_of_utc: datetime
    max_age_seconds: int = Field(default=604_800, ge=0, le=7_776_000)

    @field_validator("known_as_of_utc")
    @classmethod
    def _as_of_utc(cls, value: datetime) -> datetime:
        return _require_utc(value, "known_as_of_utc")


class UniverseProvenance(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    kind: Literal["reference_as_of", "synthetic_exploratory", "declared_exploratory"]
    instrument_ids: tuple[str, ...]
    effective_date: date
    index_id: str | None = None
    known_as_of_utc: datetime | None = None
    reference_snapshot_id: str | None = None
    reference_content_sha256: str | None = None
    selection_sha256: str | None = None


class BacktestConfig(BaseModel):
    """Validated configuration governing a deterministic historical replay run."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    strategy_id: str = Field(min_length=1)
    dataset_id: str
    dataset_version: str
    adjustment_status: AdjustmentStatus = Field(default=AdjustmentStatus.UNVERIFIED)
    instrument_ids: tuple[str, ...] = Field(min_length=1)
    timeframes: tuple[Timeframe, ...] = Field(min_length=1)
    start_time_utc: datetime
    end_time_utc: datetime
    run_mode: ResearchRunMode = Field(default=ResearchRunMode.SYNTHETIC_EXPLORATORY)
    allow_synthetic_data: bool = Field(default=False)
    warmup_bars: int = Field(default=0, ge=0, le=500_000)
    warmup_until_utc: datetime | None = Field(default=None, exclude_if=lambda v: v is None)
    replay_batch_size: int = Field(default=50_000, ge=1, le=500_000)
    max_history_window: int | None = Field(default=2_000, ge=1, le=200_000)
    duckdb_memory_limit_mb: int = Field(default=512, ge=64, le=4_096)
    integrity_mode: IntegrityCheckMode = Field(default=IntegrityCheckMode.CHECKSUM)
    quality_report_revision: int | None = Field(default=None, ge=1)
    seed: int | None = Field(default=None)
    code_revision: str | None = Field(default=None)
    simulation_policy: BacktestSimulationPolicy = Field(default_factory=BacktestSimulationPolicy)
    execution_policy: SimulationExecutionPolicy | None = Field(default=None)
    accounting_policy: AccountingPolicy | None = Field(default=None)
    sizing_policy: PositionSizingPolicy | None = Field(default=None)
    fee_schedules: tuple[EffectiveFeeSchedule, ...] = Field(default=())
    collect_signals: bool = Field(default=True)
    universe_selection: IndexUniverseSelection | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    features: FeatureConfig | None = Field(default=None, exclude_if=lambda v: v is None)

    @field_validator("dataset_id", "dataset_version")
    @classmethod
    def _validate_tokens(cls, value: str, info: Any) -> str:
        return validate_safe_token(value, field_name=str(info.field_name))

    @field_validator("strategy_id")
    @classmethod
    def _strip_strategy(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("strategy_id must not be blank.")
        return stripped

    @field_validator("start_time_utc", "end_time_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_utc(value, str(info.field_name))

    @field_validator("warmup_until_utc")
    @classmethod
    def _ensure_warmup_utc(cls, value: datetime | None) -> datetime | None:
        return _require_utc(value, "warmup_until_utc") if value is not None else None

    @field_validator("instrument_ids")
    @classmethod
    def _validate_instruments(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        cleaned = tuple(v.strip() for v in value if v.strip())
        if len(cleaned) != len(value):
            raise ValueError("instrument_ids cannot contain blank entries.")
        if len(set(cleaned)) != len(cleaned):
            raise ValueError("instrument_ids cannot contain duplicates.")
        return tuple(sorted(cleaned))

    @model_validator(mode="after")
    def _validate_bounds_and_mode(self) -> BacktestConfig:
        if self.warmup_until_utc is not None and (
            self.warmup_bars
            or not self.start_time_utc < self.warmup_until_utc < self.end_time_utc
            or self.run_mode != ResearchRunMode.SYNTHETIC_EXPLORATORY
        ):
            raise ValueError("Timed warm-up requires an interior cutoff and synthetic replay.")
        if self.end_time_utc <= self.start_time_utc:
            raise ValueError("end_time_utc must be strictly after start_time_utc.")
        if self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST and self.allow_synthetic_data:
            raise ValueError("AUTHORITATIVE_BACKTEST strictly forbids allow_synthetic_data=True.")
        if (
            self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
            and self.simulation_policy.allow_unknown_availability
        ):
            raise ValueError(
                "AUTHORITATIVE_BACKTEST strictly forbids allow_unknown_availability=True."
            )
        if (
            self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
            and not self.simulation_policy.require_verified_calendar
        ):
            raise ValueError(
                "AUTHORITATIVE_BACKTEST requires simulation_policy.require_verified_calendar=True."
            )
        if (
            self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
            and self.simulation_policy.session_filter_policy
            == SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR
        ):
            raise ValueError(
                "AUTHORITATIVE_BACKTEST forbids SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR."
            )
        if (
            self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
            and not self.simulation_policy.exclude_post_close
        ):
            raise ValueError(
                "AUTHORITATIVE_BACKTEST requires simulation_policy.exclude_post_close=True."
            )
        if (
            self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
            and self.integrity_mode != IntegrityCheckMode.CHECKSUM
        ):
            raise ValueError(
                "AUTHORITATIVE_BACKTEST requires integrity_mode=IntegrityCheckMode.CHECKSUM."
            )
        if (
            self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
            and self.execution_policy is not None
        ):
            reason = validate_authoritative_execution_policy(self.execution_policy)
            if reason is not None:
                raise ValueError(reason)
        if (
            self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
            and self.accounting_policy is not None
        ):
            acct_reason = validate_authoritative_accounting_policy(
                accounting_policy=self.accounting_policy,
                fee_schedules=self.fee_schedules,
                adjustment_status=self.adjustment_status,
                start_time_utc=self.start_time_utc,
                end_time_utc=self.end_time_utc,
            )
            if acct_reason is not None:
                raise ValueError(acct_reason)
        return self

    def require_supported_execution(self, *, execution_requested: bool = False) -> None:
        """Gate new execution while retaining historical configuration readability."""
        if self.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST and (
            execution_requested
            or self.execution_policy is not None
            or self.accounting_policy is not None
        ):
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST execution requires governed warehouse integration. "
                "The current warehouse runner supports authoritative signal-only replay."
            )

        if (
            self.execution_policy is not None
            and self.execution_policy.governed_intraday is not None
        ) or (self.accounting_policy is not None and self.accounting_policy.owner_selective_lots):
            raise BacktestGovernanceError(
                "Governed policies require the explicit synthetic warehouse runner."
            )

    def config_digest(self) -> str:
        """Compute deterministic SHA-256 digest over logical backtest configuration."""
        payload = self.model_dump(mode="json", exclude={"code_revision"})
        if self.execution_policy is not None:
            payload["execution_policy_digest"] = self.execution_policy.policy_digest()
        if self.accounting_policy is not None:
            payload["accounting_policy_digest"] = self.accounting_policy.policy_digest()
        if self.sizing_policy is not None:
            payload["sizing_policy_digest"] = self.sizing_policy.policy_digest()
        if self.fee_schedules:
            payload["fee_schedule_digests"] = [s.schedule_digest() for s in self.fee_schedules]
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class DatasetSnapshotRef(BaseModel):
    """Immutable reference linking a backtest run to a sealed warehouse snapshot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    dataset_version: str
    snapshot_digest: str = Field(min_length=64, max_length=64)
    lifecycle_state: DatasetLifecycleState
    health_state: DatasetHealthState
    source: str
    adjustment_status: AdjustmentStatus
    reference_snapshot_id: str | None = Field(default=None)
    contains_synthetic_reference_data: bool = Field(default=True)


class QualityReportRef(BaseModel):
    """Immutable reference linking a backtest run to a persisted QualityReportStore revision."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    report_id: str = Field(min_length=8)
    revision: int = Field(ge=1)
    schema_version: str = Field(min_length=1)
    readiness_policy_version: str = Field(min_length=1)
    checksum_sha256: str = Field(min_length=64, max_length=64)


class SimulationClockSnapshot(BaseModel):
    """Immutable snapshot of monotonic simulation clock counters."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    current_decision_time_utc: datetime | None = Field(default=None)
    earliest_executable_time_utc: datetime | None = Field(default=None)
    steps_executed: int = Field(ge=0)
    warmup_steps: int = Field(ge=0)
    active_steps: int = Field(ge=0)
    events_processed: int = Field(ge=0)

    @field_validator("current_decision_time_utc", "earliest_executable_time_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None, info: Any) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, str(info.field_name))


class ReplayStateSnapshot(BaseModel):
    """Final or checkpointed lifecycle state of a replay execution."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    lifecycle_state: BacktestRunLifecycleState
    clock: SimulationClockSnapshot
    strategy_state: StrategyState
    signals_emitted_count: int = Field(ge=0)


class SimulationDiagnostics(BaseModel):
    """Structured replay telemetry covering filtering, availability, sessions, and memory."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    observations_read: int = Field(ge=0)
    observations_dispatched: int = Field(ge=0)
    observations_filtered_post_close: int = Field(ge=0)
    observations_filtered_session: int = Field(ge=0)
    warmup_batches: int = Field(ge=0)
    active_batches: int = Field(ge=0)
    total_decision_ticks: int = Field(ge=0)
    signals_emitted: int = Field(ge=0)
    gaps_detected_count: int = Field(ge=0)
    special_session_observations: int = Field(ge=0)
    unknown_availability_count: int = Field(ge=0)
    peak_history_buffer_items: int = Field(ge=0)
    synthetic_disclaimer: str | None = Field(default=None)


class SourceIdentityRecord(BaseModel):
    """Honest code and lockfile provenance excluding credentials, datasets, and secrets."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    git_commit_sha: str | None = Field(default=None)
    working_tree_dirty: bool | None = Field(default=None)
    dirty_paths_count: int | None = Field(default=None, ge=0)
    source_code_sha256: str = Field(min_length=64, max_length=64)
    lockfile_sha256: str | None = Field(default=None)
    combined_source_digest: str = Field(min_length=64, max_length=64)


class ReproducibilityManifest(BaseModel):
    """Complete provenance record required to reproduce a logical backtest result."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    dataset_ref: DatasetSnapshotRef
    reference_snapshot_id: str | None = Field(default=None)
    quality_report_ref: QualityReportRef | None = Field(default=None)
    readiness_policy_version: str = Field(min_length=1)
    strategy_id: str = Field(min_length=1)
    strategy_config_digest: str = Field(min_length=64, max_length=64)
    backtest_config_digest: str = Field(min_length=64, max_length=64)
    simulation_policy: BacktestSimulationPolicy
    execution_profile: ExecutionProfile | None = Field(default=None, exclude_if=lambda v: v is None)
    execution_policy: SimulationExecutionPolicy | None = Field(default=None)
    execution_policy_digest: str | None = Field(default=None, min_length=64, max_length=64)
    accounting_policy: AccountingPolicy | None = Field(default=None)
    accounting_policy_digest: str | None = Field(default=None, min_length=64, max_length=64)
    sizing_policy: PositionSizingPolicy | None = Field(default=None)
    sizing_policy_digest: str | None = Field(default=None, min_length=64, max_length=64)
    fee_schedule_digests: tuple[str, ...] = Field(default=())
    seed: int | None = Field(default=None)
    code_revision: str | None = Field(default=None)
    source_identity: SourceIdentityRecord | None = Field(default=None)
    feature_manifest: FeatureManifest | None = Field(default=None, exclude_if=lambda v: v is None)
    universe_provenance: UniverseProvenance | None = Field(
        default=None, exclude_if=lambda v: v is None
    )


class BacktestRunIdentity(BaseModel):
    """Separates per-execution wall-clock `run_id` from deterministic fingerprint."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(min_length=12)
    result_fingerprint_sha256: str = Field(min_length=64, max_length=64)
    started_at_utc: datetime
    finished_at_utc: datetime
    wall_clock_duration_s: float = Field(ge=0.0)

    @field_validator("started_at_utc", "finished_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_utc(value, str(info.field_name))


class SessionClosingValuation(BaseModel):
    """Attribution emitted by replay when all closing bars have reached accounting."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    session_close_utc: datetime
    valuation_time_utc: datetime


class BacktestReplayResult(BaseModel):
    """Complete output of a Phase 2A historical market replay (no fills/accounting)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    # Optional persisted evidence introduced in Phase 2D. Older run files remain readable.
    position_fill_entries: tuple[PositionLedgerEntry, ...] | None = None
    closing_valuations: tuple[SessionClosingValuation, ...] | None = None
    session_bounds: tuple[tuple[datetime, datetime], ...] | None = None
    integrity_version: Literal["1.0"] | None = None
    accounting_evidence: dict[str, object] | None = None
    signals_sha256: str | None = None
    evidence_sha256: str | None = None
    identity: BacktestRunIdentity
    config: BacktestConfig
    manifest: ReproducibilityManifest
    replay_state: ReplayStateSnapshot
    diagnostics: SimulationDiagnostics
    signals: tuple[TradingSignal, ...] = Field(default=())
    execution_report: ExecutionReport | None = Field(default=None)
    execution_fingerprint_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    accounting_report: AccountingReport | None = Field(default=None)
    accounting_fingerprint_sha256: str | None = Field(default=None, min_length=64, max_length=64)

    @property
    def execution_scope(self) -> str:
        """Label historical records without changing serialized provenance."""
        if (
            self.execution_report is not None
            and self.execution_report.execution_profile is not None
        ):
            return self.execution_report.execution_profile.value
        if self.has_execution_evidence:
            return "historical_unattested"
        return "signal_only"

    @property
    def has_execution_evidence(self) -> bool:
        return any(
            item is not None
            for item in (
                self.config.execution_policy,
                self.config.accounting_policy,
                self.execution_report,
                self.execution_fingerprint_sha256,
                self.accounting_report,
                self.accounting_fingerprint_sha256,
                self.manifest.execution_policy,
                self.manifest.execution_policy_digest,
                self.manifest.accounting_policy,
                self.manifest.accounting_policy_digest,
                self.manifest.execution_profile,
            )
        )
