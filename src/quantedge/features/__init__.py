"""Point-in-time feature engineering and multi-timeframe transformations.

Responsibilities (Phase 2+):
- Compute leakage-free technical, statistical, cross-sectional, and derivatives features
  (e.g., rolling volatility, open interest, implied volatility, Greeks) using Polars/NumPy.

Dependency boundaries:
- Depends on `core` and `market_data`.
- Must NOT access future availability timestamps, live broker APIs, or execution state.
"""
