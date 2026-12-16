"""Event-driven deterministic historical simulation engine (Phase 2A).

Responsibilities (Phase 2+):
- Phase 2A: Monotonic simulation clock, typed replay & reproducibility contracts,
  bounded-memory chronological market replay, causal `StrategyContext`, and run store.
- Phase 2B+: Portfolio sizing (`OrderIntent`), independent `RiskDecision` gating,
  NSE transaction cost/slippage modeling, fills, and `analytics` attribution.

Dependency boundaries:
- Depends on `core`, `market_data`, `storage`, `reference_data`, `quality`, `strategies`,
  and `portfolio` contracts.
- Must NOT import `api`, `execution`, or broker adapters.
"""

from quantedge.backtesting.clock import SimulationClock, assert_signal_not_executable_before
from quantedge.backtesting.contracts import (
    AvailabilityPolicy,
    BacktestConfig,
    BacktestReplayResult,
    BacktestRunIdentity,
    BacktestRunLifecycleState,
    BacktestSimulationPolicy,
    CorporateActionCoverage,
    DatasetSnapshotRef,
    ExecutionTimingPolicy,
    IndexUniverseSelection,
    QualityReportRef,
    ReplayStateSnapshot,
    ReproducibilityManifest,
    ResearchRunMode,
    SessionFilterPolicy,
    SimulationClockSnapshot,
    SimulationDiagnostics,
    SourceIdentityRecord,
    UniverseProvenance,
    validate_authoritative_accounting_policy,
    validate_authoritative_execution_policy,
)
from quantedge.backtesting.engine import (
    FixedLotSyntheticIntentProposer,
    OrderIntentProposer,
    SizedSyntheticIntentProposer,
    resolve_source_identity,
    run_backtest_replay,
)
from quantedge.backtesting.exceptions import (
    BacktestConfigError,
    BacktestDataError,
    BacktestError,
    BacktestGovernanceError,
    BacktestLookaheadError,
)
from quantedge.backtesting.execution_sim import (
    AmbiguousIntrabarPolicy,
    FillTimingAssumption,
    OhlcExecutionSimulator,
    OutOfRangeFillPricePolicy,
    SimulationExecutionPolicy,
)
from quantedge.backtesting.governed_replay import GovernedReplayResult, run_governed_replay
from quantedge.backtesting.liquidity import (
    BarLiquidityAllocator,
    LiquidityAllocation,
    LiquidityPolicy,
    OrderPriorityPolicy,
    compute_bar_share_budget,
)
from quantedge.backtesting.orders import (
    ALLOWED_ORDER_TRANSITIONS,
    TERMINAL_ORDER_STATUSES,
    ExecutionDiagnostics,
    ExecutionReport,
    FillRecord,
    OrderAuditEvent,
    OrderAuditEventType,
    OrderExecutionError,
    OrderStateMachine,
    OrderStatus,
    SimulatedOrder,
    compute_deterministic_fill_id,
    compute_deterministic_order_id,
)
from quantedge.backtesting.replay import (
    TimeBoundedStrategyContext,
    validate_replay_dataset_and_files,
)
from quantedge.backtesting.run_store import BacktestRunStore
from quantedge.backtesting.slippage import (
    FixedBpsSlippageModel,
    SlippageModel,
    SlippageQuote,
    TickBasedSlippageModel,
    ZeroSlippageModel,
    align_price_to_tick,
    is_price_aligned_to_tick,
)

__all__ = [
    "ALLOWED_ORDER_TRANSITIONS",
    "TERMINAL_ORDER_STATUSES",
    "AmbiguousIntrabarPolicy",
    "AvailabilityPolicy",
    "BacktestConfig",
    "BacktestConfigError",
    "BacktestDataError",
    "BacktestError",
    "BacktestGovernanceError",
    "BacktestLookaheadError",
    "BacktestReplayResult",
    "BacktestRunIdentity",
    "BacktestRunLifecycleState",
    "BacktestRunStore",
    "BacktestSimulationPolicy",
    "BarLiquidityAllocator",
    "CorporateActionCoverage",
    "DatasetSnapshotRef",
    "ExecutionDiagnostics",
    "ExecutionReport",
    "ExecutionTimingPolicy",
    "FillRecord",
    "FillTimingAssumption",
    "FixedBpsSlippageModel",
    "FixedLotSyntheticIntentProposer",
    "GovernedReplayResult",
    "IndexUniverseSelection",
    "LiquidityAllocation",
    "LiquidityPolicy",
    "OhlcExecutionSimulator",
    "OrderAuditEvent",
    "OrderAuditEventType",
    "OrderExecutionError",
    "OrderIntentProposer",
    "OrderPriorityPolicy",
    "OrderStateMachine",
    "OrderStatus",
    "OutOfRangeFillPricePolicy",
    "QualityReportRef",
    "ReplayStateSnapshot",
    "ReproducibilityManifest",
    "ResearchRunMode",
    "SessionFilterPolicy",
    "SimulatedOrder",
    "SimulationClock",
    "SimulationClockSnapshot",
    "SimulationDiagnostics",
    "SimulationExecutionPolicy",
    "SizedSyntheticIntentProposer",
    "SlippageModel",
    "SlippageQuote",
    "SourceIdentityRecord",
    "TickBasedSlippageModel",
    "TimeBoundedStrategyContext",
    "UniverseProvenance",
    "ZeroSlippageModel",
    "align_price_to_tick",
    "assert_signal_not_executable_before",
    "compute_bar_share_budget",
    "compute_deterministic_fill_id",
    "compute_deterministic_order_id",
    "is_price_aligned_to_tick",
    "resolve_source_identity",
    "run_backtest_replay",
    "run_governed_replay",
    "validate_authoritative_accounting_policy",
    "validate_authoritative_execution_policy",
    "validate_replay_dataset_and_files",
]
