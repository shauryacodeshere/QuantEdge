"""Canonical market data domain contracts, instrument registry, and validation rules.

Responsibilities (Phase 1+):
- Define canonical contracts for instruments (EQUITY, INDEX, FUTURE, OPTION), candles,
  market events, corporate actions, and point-in-time option chains.
- Enforce event-time vs availability-time semantics and schema validation.

Dependency boundaries:
- Depends only on `core`.
- Must NOT depend on external provider SDKs, storage engines, strategies, or brokers.
"""
