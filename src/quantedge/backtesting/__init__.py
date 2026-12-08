"""Event-driven historical simulation engine.

Responsibilities (Phase 2+):
- Replay historical market events chronologically, apply realistic NSE transaction costs,
  slippage, lot sizes, corporate actions, and derivatives expiry/settlement rules.
- Route simulated `OrderIntent` objects through `portfolio` and `risk` before fills.

Dependency boundaries:
- Depends on `core`, `market_data`, `strategies`, `portfolio`, `risk`, and `analytics`.
- Must share strategy, portfolio, and risk contracts with paper/live execution.
"""
