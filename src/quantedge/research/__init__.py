"""Quantitative research workflows, experiment tracking, and walk-forward validation.

Responsibilities (Phase 3+):
- Orchestrate reproducible experiments, chronological splits, purging/embargo,
  parameter sweeps, robustness tests, and holdout governance.

Dependency boundaries:
- Coordinates `market_data`, `storage`, `features`, `strategies`, `models`, `backtesting`,
  and `analytics`.
- Must remain strictly separated from live `execution`.
"""
