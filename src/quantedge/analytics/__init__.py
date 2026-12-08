"""Performance analytics, risk-adjusted metrics, and experiment evaluation.

Responsibilities (Phase 2+):
- Compute cost-adjusted returns, Sharpe/Sortino/Calmar ratios, drawdown curves,
  turnover, expectancy, and derivatives exposure attribution.

Dependency boundaries:
- Depends on `core` and `market_data` / portfolio snapshot contracts.
- Read-only consumer of simulation and execution outputs.
"""
