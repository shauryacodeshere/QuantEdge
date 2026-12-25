"""Allowlisted response contracts for read-only backtesting, analytics, research and ML API."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from quantedge.api.data_contracts import DataScope, Digest, Identifier, Page, Record

type ResearchProvenance = Literal[
    "backtest_run_store",
    "backtest_equity_parquet",
    "analytics_report_store",
    "experiment_registry",
    "walk_forward_registry",
    "model_registry",
]
type Hash64 = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class ResearchResponse[T](Record):
    schema_version: Literal["1.0.0"] = "1.0.0"
    observed_at_utc: AwareDatetime
    provenance: ResearchProvenance
    scope: DataScope
    execution_allowed: Literal[False] = False
    data: T


class MetricView(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str
    value: Decimal | None = None
    reason: str | None = None


class SourceProvenanceSummary(Record):
    git_commit_sha: str | None = None
    working_tree_dirty: bool | None = None
    dirty_paths_count: int | None = None
    source_code_sha256: Digest | None = None
    lockfile_sha256: Digest | None = None
    combined_source_digest: Digest | None = None


# --- Backtesting ---


class BacktestRunListItem(Record):
    run_id: Identifier
    strategy_id: Identifier | None = None
    run_mode: str | None = None
    scope: DataScope = "diagnostic"
    execution_scope: str | None = None
    dataset_id: Identifier | None = None
    dataset_version: Identifier | None = None
    dataset_snapshot_digest: Digest | None = None
    result_fingerprint_sha256: Digest | None = None
    started_at_utc: AwareDatetime | None = None
    finished_at_utc: AwareDatetime | None = None
    wall_clock_duration_s: float | None = None
    has_execution_evidence: bool = False
    has_accounting_report: bool = False
    has_persisted_equity_history: bool = False
    integrity_status: Literal["verified", "legacy_unverified", "corrupt"]


class BacktestRunDetail(Record):
    run_id: Identifier
    strategy_id: Identifier
    run_mode: str
    scope: DataScope
    execution_scope: str
    integrity_status: Literal["verified", "legacy_unverified"]
    lifecycle_state: str
    started_at_utc: AwareDatetime
    finished_at_utc: AwareDatetime
    wall_clock_duration_s: float
    time_range_start_utc: AwareDatetime
    time_range_end_utc: AwareDatetime
    instrument_ids: tuple[Identifier, ...]
    timeframes: tuple[str, ...]
    adjustment_status: str
    integrity_mode: str
    allow_synthetic_data: bool
    dataset_id: Identifier
    dataset_version: Identifier
    dataset_snapshot_digest: Digest
    dataset_source: Identifier
    dataset_adjustment_status: str
    reference_snapshot_id: Identifier | None
    contains_synthetic_reference_data: bool
    quality_report_id: Identifier | None
    quality_report_revision: int | None
    strategy_config_digest: Digest
    backtest_config_digest: Digest
    result_fingerprint_sha256: Digest
    execution_fingerprint_sha256: Digest | None
    accounting_fingerprint_sha256: Digest | None
    signals_sha256: Digest | None
    evidence_sha256: Digest | None
    signals_emitted_count: int
    has_execution_evidence: bool
    has_accounting_report: bool
    has_persisted_equity_history: bool
    source_identity: SourceProvenanceSummary | None
    disclaimer: str | None


class EquityDrawdownPoint(Record):
    snapshot_time_utc: AwareDatetime
    currency: str
    cash_balance: Decimal
    reserved_cash: Decimal
    unsettled_cash: Decimal
    available_cash: Decimal
    positions_market_value: Decimal | None
    total_equity: Decimal | None
    running_peak_equity: Decimal | None
    drawdown_inr: Decimal | None
    drawdown_fraction: Decimal | None
    drawdown_status: Literal["valid", "unavailable"]
    drawdown_reason: str | None = None
    gross_realized_pnl: Decimal
    net_realized_pnl: Decimal
    gross_unrealized_pnl: Decimal | None
    net_unrealized_pnl: Decimal | None
    cumulative_transaction_costs: Decimal
    gross_exposure: Decimal | None
    exposure_pct: Decimal | None
    open_positions_count: int
    valuation_complete: bool
    stale_instrument_ids: tuple[Identifier, ...]


class EquityHistoryPage(Page[EquityDrawdownPoint]):
    run_id: Identifier
    scope: DataScope
    total_persisted_rows: int
    has_more: bool
    truncated: bool = False
    equity_history_sha256: Digest
    equity_file_sha256: Digest
    file_sha256_verified: Literal[True] = True
    content_digest_verified: bool = False
    integrity_check: Literal["file_sha256_only", "full_file_and_content_sha256"] = (
        "file_sha256_only"
    )
    verified: Literal[True] = True


class FillSummary(Record):
    fill_id: Identifier
    order_id: Identifier
    intent_id: Identifier
    instrument_id: Identifier
    side: str
    quantity: int
    reference_price: Decimal
    execution_price: Decimal
    slippage_per_share: Decimal
    gross_notional: Decimal
    fill_time_utc: AwareDatetime
    recognized_at_utc: AwareDatetime | None
    visible_to_strategy_at_utc: AwareDatetime
    is_partial: bool
    is_opening_gap_fill: bool
    is_outside_bar_range: bool


class TransactionCostSummary(Record):
    currency: str
    initial_capital: Decimal
    final_cash_balance: Decimal
    final_reserved_cash: Decimal
    final_unsettled_cash: Decimal
    final_available_cash: Decimal
    final_total_equity: Decimal | None
    cost_breakdowns_count: int
    cumulative_brokerage: Decimal
    cumulative_stt: Decimal
    cumulative_exchange_charges: Decimal
    cumulative_sebi_charges: Decimal
    cumulative_gst: Decimal
    cumulative_stamp_duty: Decimal
    cumulative_dp_charges: Decimal
    cumulative_additional_charges: Decimal
    cumulative_transaction_costs: Decimal
    cumulative_slippage_attribution: Decimal


class OrderCountsSummary(Record):
    orders_submitted: int
    orders_accepted: int
    orders_rejected: int
    orders_filled: int
    orders_partially_filled: int
    orders_cancelled: int
    orders_expired: int
    total_fills: int
    total_shares_filled: int


class TradeSummaryPage(Page[FillSummary]):
    run_id: Identifier
    scope: DataScope
    has_execution_evidence: bool
    orders: OrderCountsSummary | None
    costs: TransactionCostSummary | None


class ProtectionIntervalView(Record):
    instrument_id: Identifier
    entry_fill_id: Identifier
    entry_quantity: int
    fill_time_utc: AwareDatetime
    recognized_at_utc: AwareDatetime
    ended_at_utc: AwareDatetime
    end_reason: str
    opportunity_available_at_utc: AwareDatetime | None
    opportunity_processed_at_utc: AwareDatetime | None


class ProtectionSummaryView(Record):
    entry_fills: int
    max_unprotected_quantity: int
    max_recognition_delay_microseconds: int
    max_initial_exposure_microseconds: int
    initial_intervals_without_eligible_stop: int
    unprotected_candles: int
    confirmed_breach_candles: int
    ambiguous_breach_candles: int
    max_confirmed_adverse_excursion_inr_per_share: Decimal
    max_possible_adverse_excursion_inr_per_share: Decimal
    recent_initial_intervals: tuple[ProtectionIntervalView, ...]


class BacktestDiagnosticsView(Record):
    run_id: Identifier
    scope: DataScope
    execution_scope: str
    has_execution_evidence: bool
    owner_selective_lots: bool | None
    governed_intraday: bool | None
    entry_controls_faulted: bool | None
    stop_activations: int | None
    gap_stop_activations: int | None
    gap_limit_fills: int | None
    ambiguous_intrabar_events: int | None
    ambiguous_stop_limit_deferred: int | None
    ambiguous_stop_vs_target_events: int | None
    ambiguous_same_bar_roundtrip_events: int | None
    skipped_pre_eligibility_bars: int | None
    zero_volume_skips: int | None
    incomplete_or_missing_bar_skips: int | None
    liquidity_constrained_partials: int | None
    session_filtered_skips: int | None
    inventory_rejected_sells: int | None
    inventory_capped_fills: int | None
    coordinated_exit_cancellations: int | None
    duplicate_bar_skips: int | None
    out_of_bar_range_fills: int | None
    out_of_bar_range_rejections: int | None
    ambiguity_policy_used: str | None
    model_disclaimer: str | None
    protection: ProtectionSummaryView | None
    protection_failures_count: int
    liquidation_events_count: int
    entry_revalidation_count: int
    observations_read: int
    observations_dispatched: int
    observations_filtered_post_close: int
    observations_filtered_session: int
    gaps_detected_count: int
    unknown_availability_count: int


# --- Analytics ---


class AnalyticsReportListItem(Record):
    report_id: Identifier
    integrity: Literal["valid", "corrupt"]
    schema_version: str | None = None
    run_id: Identifier | None = None
    strategy_id: Identifier | None = None
    scope: DataScope = "diagnostic"
    mode: str | None = None
    replay_integrity: str | None = None
    total_return: MetricView | None = None
    sharpe: MetricView | None = None
    maximum_drawdown: MetricView | None = None


class AnalyticsConfigSummary(Record):
    methodology: str
    frequency: str
    annualization_factor: Decimal
    benchmark_annualization_factor: Decimal
    annual_risk_free: Decimal
    annual_target: Decimal
    min_observations: int
    min_reliable_observations: int
    min_cagr_days: int
    valuation_policy: str
    benchmark_id: str | None
    benchmark_convention: str | None


class AnalyticsSourceSummary(Record):
    run_id: Identifier
    result_sha256: Digest
    dataset_id: Identifier
    dataset_version: Identifier
    dataset_sha256: Digest
    strategy_id: Identifier
    mode: str
    execution_scope: str | None
    replay_integrity: str | None
    accounting_sha256: Digest
    execution_sha256: Digest | None
    equity_sha256: Digest
    evidence_sha256: Digest
    benchmark_metadata: dict[str, str] | None


class AnalyticsDiagnosticsView(Record):
    rows: int
    sessions: int
    duplicate_times: int
    stale_rows: int
    incomplete_sessions: tuple[date, ...]
    benchmark_missing_intervals: int
    aligned_intervals: int
    periodic_return_count: int
    performance_return_count: int | None
    risk_frequency: str | None
    risk_annualization_factor: Decimal | None
    benchmark_frequency: str | None
    benchmark_annualization_factor: Decimal | None
    reconciliation: str
    warnings: tuple[str, ...]


class DrawdownSummaryView(Record):
    maximum_fraction: MetricView
    maximum_inr: MetricView
    current_fraction: MetricView
    maximum_duration: MetricView
    maximum_recovery_duration: MetricView
    peak_to_trough_duration: MetricView
    trough_to_recovery_duration: MetricView
    underwater_duration: MetricView
    episodes: MetricView
    unrecovered: MetricView
    peak: AwareDatetime | None
    trough: AwareDatetime | None
    recovery: AwareDatetime | None


class AnalyticsReportView(Record):
    report_id: Identifier
    schema_version: str
    scope: DataScope
    payload_verified: Literal[True] = True
    start: AwareDatetime
    end: AwareDatetime
    source: AnalyticsSourceSummary
    config_sha256: Digest
    logical_sha256: Digest
    config: AnalyticsConfigSummary
    returns: dict[str, MetricView]
    risk: dict[str, MetricView]
    drawdown: DrawdownSummaryView
    session_drawdown: DrawdownSummaryView
    trades: dict[str, MetricView | None]
    costs: dict[str, MetricView]
    exposure: dict[str, MetricView]
    diagnostics: AnalyticsDiagnosticsView


class BenchmarkComparisonView(Record):
    report_id: Identifier
    scope: DataScope
    benchmark_metadata: dict[str, str] | None
    benchmark_frequency: str | None
    benchmark_annualization_factor: Decimal | None
    aligned_intervals: int
    benchmark_missing_intervals: int
    metrics: dict[str, MetricView]
    warnings: tuple[str, ...]


# --- Research ---


class ObjectiveSummary(Record):
    metric: str
    direction: str


class ConstraintSummary(Record):
    metric: str
    operator: str
    threshold: Decimal


class ExperimentListItem(Record):
    experiment_id: Hash64
    name: str
    algorithm: str
    dataset_id: Identifier
    dataset_version: Identifier
    dataset_sha256: Hash64
    run_mode: str
    scope: DataScope
    objectives: tuple[ObjectiveSummary, ...]
    constraints: tuple[ConstraintSummary, ...]
    max_trials: int
    trial_counts_by_status: dict[str, int]
    created_at_utc: AwareDatetime


class ExperimentDetail(ExperimentListItem):
    reference_snapshot_id: Identifier | None
    reference_sha256: Hash64 | None
    benchmark_sha256: Hash64 | None
    base_parameters_sha256: Hash64
    replay_inputs_sha256: Hash64
    search_axes: tuple[dict[str, object], ...]
    less_than_rules: tuple[tuple[str, str], ...]
    source_identity: SourceProvenanceSummary


class ResultReferenceView(Record):
    run_id: Identifier
    report_id: Hash64
    result_sha256: Hash64
    execution_sha256: Hash64
    accounting_sha256: Hash64
    analytics_sha256: Hash64
    exploratory: bool


class TrialSummary(Record):
    trial_id: Hash64
    experiment_id: Hash64
    status: str
    attempts: int
    reason: str | None
    parameters: tuple[tuple[str, str, bool | int | str], ...]
    replay_run_id: Identifier | None
    result: ResultReferenceView | None
    created_at_utc: AwareDatetime
    finished_at_utc: AwareDatetime | None


class ParetoEntry(Record):
    trial_id: Hash64
    front_rank: int
    report_id: Hash64
    run_id: Identifier
    parameters: tuple[tuple[str, str, bool | int | str], ...]
    objectives: dict[str, Decimal]


class ParetoExcludedTrial(Record):
    trial_id: Hash64
    status: str
    reason: str


class ParetoResult(Record):
    experiment_id: Hash64
    scope: DataScope
    objectives: tuple[ObjectiveSummary, ...]
    constraints: tuple[ConstraintSummary, ...]
    eligible_count: int
    excluded_count: int
    excluded_trials: tuple[ParetoExcludedTrial, ...]
    page: Page[ParetoEntry]


class WalkListItem(Record):
    walk_id: Hash64
    name: str
    mode: str
    scope: DataScope
    train_sessions: int
    test_sessions: int
    step_sessions: int
    gap_sessions: int
    warmup_sessions: int
    max_folds: int
    embargo: str
    fold_counts_by_status: dict[str, int]
    created_at_utc: AwareDatetime


class WindowView(Record):
    sessions_count: int
    first_session: date
    last_session: date
    start: AwareDatetime
    end: AwareDatetime


class FoldSelectionView(Record):
    training_experiment_id: Hash64
    training_trial_id: Hash64
    training_result: ResultReferenceView
    parameters: dict[str, object]
    parameters_sha256: Hash64


class FoldSummary(Record):
    fold_id: Hash64
    walk_id: Hash64
    index: int
    status: str
    reason: str | None
    attempts: int
    candidate_count: int | None
    available_test_sessions: int
    train: WindowView
    gap: WindowView | None
    warmup: WindowView | None
    test: WindowView | None
    training_id: str | None
    selection: FoldSelectionView | None
    selection_sha256: Hash64 | None
    test_result: ResultReferenceView | None
    finished_at_utc: AwareDatetime | None


class ParameterFrequency(Record):
    parameter: str
    value: str
    selected_folds: int
    fraction_of_selected_folds: Decimal


class FoldValidationMetrics(Record):
    fold_index: int
    fold_id: Hash64
    status: str
    report_id: Hash64 | None
    total_return: MetricView | None
    sharpe: MetricView | None
    maximum_drawdown: MetricView | None
    completed_trades: MetricView | None


class WalkStabilitySummary(Record):
    walk_id: Hash64
    scope: DataScope
    total_folds: int
    selected_folds: int
    counts_by_status: dict[str, int]
    parameter_frequencies: tuple[ParameterFrequency, ...]
    fold_validations: tuple[FoldValidationMetrics, ...]
    limitations: tuple[str, ...]


# --- Machine Learning ---


class ModelListItem(Record):
    model_id: Hash64
    classification: str
    scope: Literal["synthetic"] = "synthetic"
    lifecycle_status: str
    task: str
    label_name: str
    selected_candidate: str | None
    selection_metric: str
    dataset_id: Hash64
    feature_schema_sha256: Hash64
    model_sha256: Hash64
    simulated_available_at: AwareDatetime
    actual_created_at: AwareDatetime | None


class ModelLifecycleView(Record):
    status: str
    at: AwareDatetime
    reason: str


class ModelMetricView(Record):
    value: float | None = None
    status: str
    reason: str | None = None


class ModelEvaluationView(Record):
    rows: int
    metrics: dict[str, ModelMetricView]
    classes: tuple[str, ...]
    support: tuple[int, ...]
    confusion: tuple[tuple[int, ...], ...]


class ModelCandidateView(Record):
    name: str
    status: str
    reason: str | None
    validation: ModelEvaluationView | None
    fitted_sha256: Hash64 | None


class ModelPartitionView(Record):
    partition: str
    start: AwareDatetime
    end: AwareDatetime
    features_sha256: Hash64
    labels_sha256: Hash64
    eligible_rows: int
    missing_rejected: int


class ModelDetailView(Record):
    model_id: Hash64
    classification: str
    scope: Literal["synthetic"] = "synthetic"
    lifecycle_status: str
    lifecycle_history: tuple[ModelLifecycleView, ...]
    training_artifact: Hash64
    task: str
    selection_metric: str
    tie_break: str
    selected_candidate: str | None
    selected_sha256: Hash64 | None
    label_name: str
    label_kind: str
    horizon_sessions: int
    feature_schema_sha256: Hash64
    feature_columns: tuple[str, ...]
    preprocessing_policy: dict[str, object]
    preprocessing_summary: dict[str, object] | None
    candidates: tuple[ModelCandidateView, ...]
    test_evaluation: ModelEvaluationView | None
    test_exclusion: str | None
    partitions: tuple[ModelPartitionView, ...]
    dataset_id: Hash64
    dataset_schema_version: str
    dataset_columns: tuple[dict[str, object], ...]
    holdout_withheld: Literal[True] = True
    trust_locally_generated: bool
    model_sha256: Hash64
    simulated_available_at: AwareDatetime
    actual_created_at: AwareDatetime | None
    python_version: str
    platform: str
    package_versions: dict[str, str]
    source_identity: SourceProvenanceSummary
    artifact_deserialized: Literal[False] = False


class ModelVerificationView(Record):
    model_id: Hash64
    scope: Literal["synthetic"] = "synthetic"
    verified: bool
    status: str
    checksum_valid: bool
    provenance_valid: bool
    runtime_compatible: bool
    issues: tuple[str, ...]
    artifact_deserialized: Literal[False] = False
    execution_tested: Literal[False] = False
