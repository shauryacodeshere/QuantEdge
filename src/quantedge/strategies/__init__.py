"""Pluggable trading strategy definitions and signal generation interfaces.

Responsibilities (Phase 2+):
- Define pure, deterministic strategy interfaces consuming market events/features and
  emitting `TradingSignal` contracts across equities and multi-leg derivatives.

Dependency boundaries:
- Depends on `core` and `market_data` (plus future `features` and read-only `models`).
- Must NOT place broker orders, access warehouse/storage internals, or bypass `risk`.
"""

from quantedge.strategies.contracts import (
    CandleObservation,
    ObservationBatch,
    PortfolioView,
    SignalDirection,
    SignalLeg,
    Strategy,
    StrategyConfigurationError,
    StrategyContext,
    StrategyError,
    StrategyState,
    TradingSignal,
    compute_deterministic_signal_id,
)
from quantedge.strategies.testing import BarCountProbeStrategy, MultiTimeframeProbeStrategy

__all__ = [
    "BarCountProbeStrategy",
    "CandleObservation",
    "MultiTimeframeProbeStrategy",
    "ObservationBatch",
    "PortfolioView",
    "SignalDirection",
    "SignalLeg",
    "Strategy",
    "StrategyConfigurationError",
    "StrategyContext",
    "StrategyError",
    "StrategyState",
    "TradingSignal",
    "compute_deterministic_signal_id",
]
