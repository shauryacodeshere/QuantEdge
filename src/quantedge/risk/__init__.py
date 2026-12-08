"""Independent pre-trade and portfolio risk management gatekeeper.

Responsibilities (Phase 5+):
- Enforce position limits, exposure/Greeks caps, daily loss limits, drawdown limits,
  liquidity checks, stale-data rejection, duplicate-order guards, and kill switches.
- Produce auditable `RiskDecision` outcomes; enforce fail-closed behavior on uncertainty.

Dependency boundaries:
- Depends on `core` and `market_data` (and read-only portfolio state).
- Must remain strictly independent of `strategies` and `models`; cannot be bypassed.
"""
