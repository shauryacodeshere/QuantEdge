"""Pluggable trading strategy definitions and signal generation interfaces.

Responsibilities (Phase 2+):
- Define pure, deterministic strategy interfaces consuming market events/features and
  emitting `TradingSignal` contracts across equities and multi-leg derivatives.

Dependency boundaries:
- Depends on `core`, `market_data`, and `features` (and optionally `models` read-only).
- Must NOT place broker orders, access execution adapters, or bypass `risk`.
"""
