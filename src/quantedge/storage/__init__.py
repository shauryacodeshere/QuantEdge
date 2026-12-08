"""Analytical and operational persistence adapters (Parquet, DuckDB, future PostgreSQL).

Responsibilities (Phase 1+):
- Read and write partitioned Parquet datasets, DuckDB analytical views, and metadata catalogs.
- Guarantee atomic writes, dataset versioning, and point-in-time query isolation.

Dependency boundaries:
- Depends on `core` and `market_data` contracts.
- Must NOT contain trading strategy, risk, or broker-specific logic.
"""

from quantedge.storage.parquet_poc import (
    aggregate_summary_duckdb,
    query_candles_duckdb,
    read_candles_parquet,
    write_candles_parquet,
)

__all__ = [
    "aggregate_summary_duckdb",
    "query_candles_duckdb",
    "read_candles_parquet",
    "write_candles_parquet",
]
