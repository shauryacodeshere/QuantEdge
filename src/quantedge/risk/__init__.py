"""Independent pre-trade and portfolio risk management gatekeeper.

Responsibilities (Phase 5+):
- Enforce position limits, exposure/Greeks caps, daily loss limits, drawdown limits,
  liquidity checks, stale-data rejection, duplicate-order guards, and kill switches.
- Produce auditable `RiskDecision` outcomes; enforce fail-closed behavior on uncertainty.

Dependency boundaries:
- Depends on `core` and `market_data` (and read-only portfolio state).
- Must remain strictly independent of `strategies` and `models`; cannot be bypassed.
"""

from quantedge.risk.contracts import (
    AccountState,
    AllocationBudget,
    AllocationEvidence,
    AllocationLimits,
    BuyReservation,
    CheckStatus,
    ConcentrationEvidence,
    ConcentrationLimits,
    CorrelationLimit,
    DecisionStatus,
    ExposureState,
    InstrumentEvidence,
    IntervalReturn,
    LossAdmission,
    LossLimits,
    LossStatus,
    MarketEvidence,
    PendingBuyRisk,
    PositionRiskEvidence,
    Reason,
    ReturnHistory,
    RiskCheck,
    RiskContext,
    RiskDecision,
    RiskPolicy,
    SectorClassification,
    SectorLimit,
    SizingLimits,
    StrategyBudget,
    StrategyHolding,
    StrategyPendingBuy,
    TradeProposal,
    WorkingOrder,
    fingerprint,
)
from quantedge.risk.loss import LossControlError, LossMonitor, LossState
from quantedge.risk.pretrade import evaluate_pretrade

__all__ = [
    "AccountState",
    "AllocationBudget",
    "AllocationEvidence",
    "AllocationLimits",
    "BuyReservation",
    "CheckStatus",
    "ConcentrationEvidence",
    "ConcentrationLimits",
    "CorrelationLimit",
    "DecisionStatus",
    "ExposureState",
    "InstrumentEvidence",
    "IntervalReturn",
    "LossAdmission",
    "LossControlError",
    "LossLimits",
    "LossMonitor",
    "LossState",
    "LossStatus",
    "MarketEvidence",
    "PendingBuyRisk",
    "PositionRiskEvidence",
    "Reason",
    "ReturnHistory",
    "RiskCheck",
    "RiskContext",
    "RiskDecision",
    "RiskPolicy",
    "SectorClassification",
    "SectorLimit",
    "SizingLimits",
    "StrategyBudget",
    "StrategyHolding",
    "StrategyPendingBuy",
    "TradeProposal",
    "WorkingOrder",
    "evaluate_pretrade",
    "fingerprint",
]
