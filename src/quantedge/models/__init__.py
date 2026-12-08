"""Statistical, machine learning, regime detection, and expectancy models.

Responsibilities (Phase 4+):
- Train, calibrate, version, and serve market regime classifiers, probability estimators,
  and trade expectancy models with strict chronological isolation.

Dependency boundaries:
- Depends on `core`, `market_data`, and `features`.
- Must NOT directly emit broker orders or mutate portfolio/risk state.
"""
