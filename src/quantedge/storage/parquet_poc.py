"""Minimal Parquet & DuckDB storage proof of concept for canonical candles.

Scope (Phase 1A):
- Demonstrates atomic Parquet persistence, schema preservation, exact fixed-point price
  round-trip, UTC timestamp preservation, predicate-pushdown reads, and DuckDB queries.
- Distinguishes schema/row-invariant validation (`registry=None, calendar=None`) from full
  domain validation (`registry` + `calendar`, enforced when `require_full_validation=True`).
- Full historical warehouse, downloaders, and partition management belong to Phase 1C.
"""

from __future__ import annotations

import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import polars as pl

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    PRICE_SCALE,
    AdjustmentStatus,
    ExchangeCalendar,
    InstrumentRegistry,
    MarketDataValidationError,
    Timeframe,
    validate_candles,
)

_QUERY_CANDLES_SQL = (
    "SELECT instrument_id, timeframe, bar_open_time, bar_close_time, event_time, "
    "availability_time, availability_source, ingestion_time, timestamp_provenance, "
    "open, high, low, close, volume, source, adjustment_status, is_complete, "
    "schema_version, quality_flags "
    "FROM read_parquet(?) "
    "WHERE (? IS NULL OR instrument_id = ?) "
    "AND (? IS NULL OR bar_close_time >= ?) "
    "AND (? IS NULL OR bar_close_time <= ?) "
    "ORDER BY instrument_id, bar_open_time"
)

_AGGREGATE_SUMMARY_SQL = (
    "SELECT "
    "instrument_id, "
    "timeframe, "
    "adjustment_status, "
    "COUNT(*) AS bar_count, "
    "ARG_MIN(open, bar_open_time) AS first_open_scaled, "
    "MAX(high) AS max_high_scaled, "
    "MIN(low) AS min_low_scaled, "
    "ARG_MAX(close, bar_open_time) AS last_close_scaled, "
    "CAST(MAX(high) AS DOUBLE) / ? AS max_high_inr, "
    "SUM(volume) AS total_volume "
    "FROM read_parquet(?) "
    "WHERE (? IS NULL OR instrument_id = ?) "
    "AND (? IS NULL OR timeframe = ?) "
    "AND (? IS NULL OR adjustment_status = ?) "
    "GROUP BY instrument_id, timeframe, adjustment_status "
    "ORDER BY instrument_id, timeframe, adjustment_status"
)


def _require_aware_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise MarketDataValidationError(
            f"{field_name} must be a timezone-aware datetime (naive timestamps are rejected)."
        )
    return value.astimezone(UTC)


def write_candles_parquet(
    candles: pl.DataFrame,
    path: Path,
    *,
    registry: InstrumentRegistry | None = None,
    calendar: ExchangeCalendar | None = None,
    require_full_validation: bool = False,
) -> Path:
    """Validate and atomically write clean canonical candles to Parquet using ZSTD.

    Rejects both `REJECT` and `QUARANTINE` rows by requiring `report.is_clean`.
    When `require_full_validation=True`, both `registry` and `calendar` must be provided.
    """
    if require_full_validation and (registry is None or calendar is None):
        raise MarketDataValidationError(
            "Full market-data validation requires both InstrumentRegistry and ExchangeCalendar."
        )

    report = validate_candles(candles, registry=registry, calendar=calendar)
    if not report.is_clean:
        raise MarketDataValidationError(
            "Refusing to persist dirty candles "
            f"(rejected={report.rejected_rows}, quarantined={report.quarantined_rows}): "
            f"{report.issue_counts}"
        )

    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        candles.write_parquet(tmp_path, compression="zstd", row_group_size=100_000)
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    return path


def read_candles_parquet(
    path: Path,
    *,
    instrument_id: str | None = None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
) -> pl.DataFrame:
    """Read canonical candles from Parquet with lazy Polars predicate pushdown."""
    start_utc = _require_aware_utc(start_time, "start_time") if start_time is not None else None
    end_utc = _require_aware_utc(end_time, "end_time") if end_time is not None else None

    lf = pl.scan_parquet(path)
    if instrument_id is not None:
        lf = lf.filter(pl.col("instrument_id") == instrument_id)
    if start_utc is not None:
        lf = lf.filter(pl.col("bar_close_time") >= start_utc)
    if end_utc is not None:
        lf = lf.filter(pl.col("bar_close_time") <= end_utc)
    df = lf.collect()
    return df.cast(CANDLE_POLARS_SCHEMA)


def query_candles_duckdb(
    path: Path,
    *,
    instrument_id: str | None = None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
) -> pl.DataFrame:
    """Query Parquet candles via parameterized DuckDB SQL and return a Polars DataFrame."""
    start_utc = _require_aware_utc(start_time, "start_time") if start_time is not None else None
    end_utc = _require_aware_utc(end_time, "end_time") if end_time is not None else None
    params: list[object] = [
        str(path),
        instrument_id,
        instrument_id,
        start_utc,
        start_utc,
        end_utc,
        end_utc,
    ]
    conn = duckdb.connect()
    try:
        return conn.execute(_QUERY_CANDLES_SQL, params).pl().cast(CANDLE_POLARS_SCHEMA)
    finally:
        conn.close()


def aggregate_summary_duckdb(
    path: Path,
    *,
    instrument_id: str | None = None,
    timeframe: Timeframe | None = None,
    adjustment_status: AdjustmentStatus | None = None,
) -> pl.DataFrame:
    """Run analytical OHLCV summary over Parquet without mixing timeframes or adjustments."""
    tf_val = timeframe.value if timeframe is not None else None
    adj_val = adjustment_status.value if adjustment_status is not None else None
    params: list[object] = [
        float(PRICE_SCALE),
        str(path),
        instrument_id,
        instrument_id,
        tf_val,
        tf_val,
        adj_val,
        adj_val,
    ]
    conn = duckdb.connect()
    try:
        return conn.execute(_AGGREGATE_SUMMARY_SQL, params).pl()
    finally:
        conn.close()
