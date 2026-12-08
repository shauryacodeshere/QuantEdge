"""Analytical and operational persistence adapters (Parquet, DuckDB, future PostgreSQL).

Responsibilities (Phase 1+):
- Read and write partitioned Parquet datasets, DuckDB analytical views, and metadata catalogs.
- Guarantee atomic writes, dataset versioning, and point-in-time query isolation.

Dependency boundaries:
- Depends on `core` and `market_data` contracts.
- Must NOT contain trading strategy, risk, or broker-specific logic.
"""
