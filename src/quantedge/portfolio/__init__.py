"""Portfolio construction, capital allocation, and position accounting.

Responsibilities (Phase 2+):
- Translate `TradingSignal` objects into sized `OrderIntent` proposals.
- Track positions, cash, realized/unrealized PnL, margin/collateral, and portfolio Greeks
  using fixed-precision arithmetic.

Dependency boundaries:
- Depends on `core` and `market_data`.
- Must NOT place orders directly; all `OrderIntent` proposals must pass through `risk`.
"""
