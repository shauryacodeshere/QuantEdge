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
    FeatureStrategyContext,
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
from quantedge.strategies.delivery import (
    BuyAndHoldBaseline,
    BuyAndHoldConfig,
    CashOnlyBaseline,
    CashOnlyConfig,
    DeliveryStrategyContext,
    EmaSwingConfig,
    EmaSwingTrendFollowing,
    RelativeStrengthConfig,
    RelativeStrengthMomentum,
)
from quantedge.strategies.intraday import (
    IntradayStrategyContext,
    MeanReversionConfig,
    OpeningRangeBreakout,
    OpeningRangeConfig,
    StatisticalMeanReversion,
    VwapTrendConfig,
    VwapTrendFollowing,
)
from quantedge.strategies.testing import BarCountProbeStrategy, MultiTimeframeProbeStrategy

__all__ = [
    "BarCountProbeStrategy",
    "BuyAndHoldBaseline",
    "BuyAndHoldConfig",
    "CandleObservation",
    "CashOnlyBaseline",
    "CashOnlyConfig",
    "DeliveryStrategyContext",
    "EmaSwingConfig",
    "EmaSwingTrendFollowing",
    "FeatureStrategyContext",
    "IntradayStrategyContext",
    "MeanReversionConfig",
    "MultiTimeframeProbeStrategy",
    "ObservationBatch",
    "OpeningRangeBreakout",
    "OpeningRangeConfig",
    "PortfolioView",
    "RelativeStrengthConfig",
    "RelativeStrengthMomentum",
    "SignalDirection",
    "SignalLeg",
    "StatisticalMeanReversion",
    "Strategy",
    "StrategyConfigurationError",
    "StrategyContext",
    "StrategyError",
    "StrategyState",
    "TradingSignal",
    "VwapTrendConfig",
    "VwapTrendFollowing",
    "compute_deterministic_signal_id",
]
