"""Broker-independent order management, paper execution, and future broker adapters.

Responsibilities (Phase 6+):
- Accept only `OrderIntent` objects accompanied by an approved `RiskDecision`.
- Manage order lifecycle state machines, idempotency keys, partial fills, multi-leg
  coordination, and broker reconciliation (starting with paper trading).

Dependency boundaries:
- Depends on `core`, `market_data`, and `risk` contracts.
- Must NOT accept unvetted orders directly from `strategies` or `models`.
"""
