"""Reproducible benchmark comparing Int64 (scale=10_000) vs Decimal(18, 4) Parquet encoding.

Run standalone (never part of default pytest):
    uv run python scripts/benchmark_price_encoding.py
"""

from __future__ import annotations

import gc
import json
import platform
import resource
import statistics
import tempfile
import time
import tracemalloc
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

PRICE_SCALE = 10_000
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
DECIMAL_18_4_MAX = Decimal("99999999999999.9999")
ROW_SIZES = (10_000, 100_000, 1_000_000)
REPEATS = 3
ROW_GROUP_SIZE = 100_000
COMPRESSION = "zstd"


@dataclass(frozen=True)
class EncodingMetrics:
    encoding: str
    rows: int
    construct_median_s: float
    write_median_s: float
    file_size_bytes: int
    read_median_s: float
    filtered_scan_median_s: float
    agg_polars_median_s: float
    agg_duckdb_median_s: float
    interop_cast_median_s: float
    py_heap_peak_mib: float
    rss_after_mib: float
    roundtrip_exact: bool


def _time_repeated(fn: Callable[[], Any], repeats: int = REPEATS) -> tuple[float, Any]:
    timings: list[float] = []
    last_result: Any = None
    for _ in range(repeats):
        gc.collect()
        start = time.perf_counter()
        last_result = fn()
        timings.append(time.perf_counter() - start)
    return statistics.median(timings), last_result


def _rss_mib() -> float:
    # macOS ru_maxrss is in bytes; Linux is in kilobytes.
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = (1024 * 1024) if platform.system() == "Darwin" else 1024
    return raw / divisor


def _generate_synthetic_inputs(rows: int, seed: int = 42) -> dict[str, np.ndarray[Any, Any]]:
    rng = np.random.default_rng(seed)
    symbols = np.array([f"NSE:EQ:SYNTH_{i:02d}" for i in range(50)], dtype=object)
    inst_idx = np.arange(rows) % 50
    instrument_ids = symbols[inst_idx]

    base_ts = int(datetime(2024, 1, 2, 3, 46, tzinfo=UTC).timestamp() * 1_000_000)
    # 1-minute increments (60_000_000 us) modulo 375 bars per day across days
    minute_offsets = (np.arange(rows) // 50) * 60_000_000
    bar_close_us = base_ts + minute_offsets
    bar_open_us = bar_close_us - 60_000_000

    # Generate realistic 4-decimal prices via integer scaled ticks (1 tick = 0.05 INR = 500 units)
    base_ticks = rng.integers(2_000, 100_000, size=rows, dtype=np.int64) * 500
    spread_hi = rng.integers(0, 40, size=rows, dtype=np.int64) * 500
    spread_lo = rng.integers(0, 40, size=rows, dtype=np.int64) * 500
    close_offset = rng.integers(-20, 21, size=rows, dtype=np.int64) * 500

    open_scaled = base_ticks
    close_scaled = np.maximum(500, base_ticks + close_offset)
    high_scaled = np.maximum(open_scaled, close_scaled) + spread_hi
    low_scaled = np.maximum(500, np.minimum(open_scaled, close_scaled) - spread_lo)
    volume = rng.integers(100, 250_000, size=rows, dtype=np.int64)

    return {
        "instrument_id": instrument_ids,
        "bar_open_us": bar_open_us,
        "bar_close_us": bar_close_us,
        "open_scaled": open_scaled,
        "high_scaled": high_scaled,
        "low_scaled": low_scaled,
        "close_scaled": close_scaled,
        "volume": volume,
    }


def _build_int64_df(inputs: dict[str, np.ndarray[Any, Any]]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "instrument_id": pl.Series(inputs["instrument_id"], dtype=pl.String),
            "bar_open_time": pl.Series(inputs["bar_open_us"]).cast(pl.Datetime("us", "UTC")),
            "bar_close_time": pl.Series(inputs["bar_close_us"]).cast(pl.Datetime("us", "UTC")),
            "open": pl.Series(inputs["open_scaled"], dtype=pl.Int64),
            "high": pl.Series(inputs["high_scaled"], dtype=pl.Int64),
            "low": pl.Series(inputs["low_scaled"], dtype=pl.Int64),
            "close": pl.Series(inputs["close_scaled"], dtype=pl.Int64),
            "volume": pl.Series(inputs["volume"], dtype=pl.Int64),
        }
    )


def _build_decimal_df(inputs: dict[str, np.ndarray[Any, Any]]) -> pl.DataFrame:
    # Build Arrow decimal128 from scaled int64 pairs without per-row Python Decimal.
    n = len(inputs["open_scaled"])
    dec_type = pa.decimal128(18, 4)

    def _to_arrow_dec(arr: np.ndarray[Any, Any]) -> pa.Array:
        # PyArrow Decimal128 array from little-endian (lo_i64, hi_i64) buffer.
        lo = arr.astype("<i8")
        hi = np.where(lo < 0, -1, 0).astype("<i8")
        buf = np.column_stack((lo, hi)).tobytes()
        return pa.Array.from_buffers(dec_type, n, [None, pa.py_buffer(buf)])

    table = pa.table(
        {
            "instrument_id": pa.array(inputs["instrument_id"], type=pa.string()),
            "bar_open_time": pa.array(inputs["bar_open_us"], type=pa.timestamp("us", tz="UTC")),
            "bar_close_time": pa.array(inputs["bar_close_us"], type=pa.timestamp("us", tz="UTC")),
            "open": _to_arrow_dec(inputs["open_scaled"]),
            "high": _to_arrow_dec(inputs["high_scaled"]),
            "low": _to_arrow_dec(inputs["low_scaled"]),
            "close": _to_arrow_dec(inputs["close_scaled"]),
            "volume": pa.array(inputs["volume"], type=pa.int64()),
        }
    )
    df = pl.from_arrow(table)
    if not isinstance(df, pl.DataFrame):
        raise TypeError("Expected Polars DataFrame from Arrow conversion.")
    return df


def _benchmark_one(
    encoding: str,
    inputs: dict[str, np.ndarray[Any, Any]],
    parquet_path: Path,
) -> EncodingMetrics:
    rows = len(inputs["open_scaled"])
    builder = _build_int64_df if encoding == "int64_10000" else _build_decimal_df

    tracemalloc.start()
    construct_s, df = _time_repeated(lambda: builder(inputs))
    _, py_peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    def _write() -> None:
        df.write_parquet(parquet_path, compression=COMPRESSION, row_group_size=ROW_GROUP_SIZE)

    write_s, _ = _time_repeated(_write)
    file_size = parquet_path.stat().st_size

    read_s, read_df = _time_repeated(lambda: pl.read_parquet(parquet_path))
    filtered_s, _ = _time_repeated(
        lambda: (
            pl.scan_parquet(parquet_path)
            .filter(pl.col("instrument_id") == "NSE:EQ:SYNTH_00")
            .collect()
        )
    )

    if encoding == "int64_10000":
        agg_polars_s, _ = _time_repeated(
            lambda: (
                pl.scan_parquet(parquet_path)
                .group_by("instrument_id")
                .agg(
                    pl.col("open").first().alias("open"),
                    pl.col("high").max().alias("high"),
                    pl.col("low").min().alias("low"),
                    pl.col("close").last().alias("close"),
                    pl.col("volume").sum().alias("volume"),
                    ((pl.col("close").cast(pl.Float64) / PRICE_SCALE) * pl.col("volume"))
                    .sum()
                    .alias("turnover"),
                )
                .collect()
            )
        )
        interop_cast_s, _ = _time_repeated(
            lambda: read_df.select(
                (pl.col("close").cast(pl.Float64) / PRICE_SCALE).alias("close_f64")
            )
        )
        duckdb_sql = (
            "SELECT instrument_id, MIN(low) AS min_low, MAX(high) AS max_high, "
            "SUM(volume) AS vol, SUM((CAST(close AS DOUBLE) / 10000.0) * volume) AS turnover "
            "FROM read_parquet(?) "
            "WHERE instrument_id IN ('NSE:EQ:SYNTH_00', 'NSE:EQ:SYNTH_01') "
            "GROUP BY instrument_id"
        )
    else:
        agg_polars_s, _ = _time_repeated(
            lambda: (
                pl.scan_parquet(parquet_path)
                .group_by("instrument_id")
                .agg(
                    pl.col("open").first().alias("open"),
                    pl.col("high").max().alias("high"),
                    pl.col("low").min().alias("low"),
                    pl.col("close").last().alias("close"),
                    pl.col("volume").sum().alias("volume"),
                    (pl.col("close").cast(pl.Float64) * pl.col("volume")).sum().alias("turnover"),
                )
                .collect()
            )
        )
        interop_cast_s, _ = _time_repeated(
            lambda: read_df.select(pl.col("close").cast(pl.Float64).alias("close_f64"))
        )
        duckdb_sql = (
            "SELECT instrument_id, MIN(low) AS min_low, MAX(high) AS max_high, "
            "SUM(volume) AS vol, SUM(CAST(close AS DOUBLE) * volume) AS turnover "
            "FROM read_parquet(?) "
            "WHERE instrument_id IN ('NSE:EQ:SYNTH_00', 'NSE:EQ:SYNTH_01') "
            "GROUP BY instrument_id"
        )

    conn = duckdb.connect()
    try:
        agg_duckdb_s, duck_res = _time_repeated(
            lambda: conn.execute(duckdb_sql, [str(parquet_path)]).pl()
        )
        if duck_res.height != 2:
            raise RuntimeError("Unexpected DuckDB benchmark group count.")
    finally:
        conn.close()

    # Exact round-trip check
    if encoding == "int64_10000":
        roundtrip_exact = bool(
            (read_df["open"].to_numpy() == inputs["open_scaled"]).all()
            and (read_df["close"].to_numpy() == inputs["close_scaled"]).all()
        )
    else:
        # Compare scaled integer value from Arrow Decimal128 back against original scaled int64.
        arrow_tbl = pq.read_table(parquet_path, columns=["open", "close"])
        open_back = np.frombuffer(
            arrow_tbl["open"].combine_chunks().buffers()[1], dtype="<i8"
        ).reshape(-1, 2)[:, 0]
        close_back = np.frombuffer(
            arrow_tbl["close"].combine_chunks().buffers()[1], dtype="<i8"
        ).reshape(-1, 2)[:, 0]
        roundtrip_exact = bool(
            (open_back == inputs["open_scaled"]).all()
            and (close_back == inputs["close_scaled"]).all()
        )

    return EncodingMetrics(
        encoding=encoding,
        rows=rows,
        construct_median_s=round(construct_s, 4),
        write_median_s=round(write_s, 4),
        file_size_bytes=file_size,
        read_median_s=round(read_s, 4),
        filtered_scan_median_s=round(filtered_s, 4),
        agg_polars_median_s=round(agg_polars_s, 4),
        agg_duckdb_median_s=round(agg_duckdb_s, 4),
        interop_cast_median_s=round(interop_cast_s, 4),
        py_heap_peak_mib=round(py_peak_bytes / (1024 * 1024), 2),
        rss_after_mib=round(_rss_mib(), 2),
        roundtrip_exact=roundtrip_exact,
    )


def _run_edge_case_checks() -> dict[str, Any]:
    """Verify fractional precision, paise-vs-1e-4 distinction, overflow, and rounding."""
    sample_prices = [Decimal("0.0001"), Decimal("123.45"), Decimal("99999.9999")]
    scaled = [int(p * PRICE_SCALE) for p in sample_prices]
    restored = [Decimal(v) / Decimal(PRICE_SCALE) for v in scaled]
    if restored != sample_prices:
        raise RuntimeError("Fractional price round-trip failed.")

    # Paise (100) vs four-decimal (10_000) check
    sub_paise = Decimal("100.0525")
    paise_lossy = int(sub_paise * 100)
    four_dec_exact = int(sub_paise * PRICE_SCALE)

    # Unsupported >4 decimal precision check (never silently truncate)
    too_precise = Decimal("123.45678")
    scaled_decimal = too_precise * PRICE_SCALE
    strict_rejected = scaled_decimal != scaled_decimal.to_integral_value()
    explicit_rounded = int(
        too_precise.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP) * PRICE_SCALE
    )

    # Overflow checks
    overflow_candidate = Decimal("1000000000000000.0000")
    int64_overflow = int(overflow_candidate * PRICE_SCALE) > INT64_MAX
    dec18_4_overflow = overflow_candidate > DECIMAL_18_4_MAX

    return {
        "fractional_roundtrip_exact": restored == sample_prices,
        "sub_paise_100_0525_paise_units": paise_lossy,
        "sub_paise_100_0525_1e4_units": four_dec_exact,
        "strict_5_decimal_rejected": strict_rejected,
        "explicit_round_half_up_123_45678": explicit_rounded,
        "int64_overflow_detected": int64_overflow,
        "decimal18_4_overflow_detected": dec18_4_overflow,
    }


def main() -> None:
    results: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)
        for rows in ROW_SIZES:
            inputs = _generate_synthetic_inputs(rows)
            for encoding in ("int64_10000", "decimal_18_4"):
                pq_path = tmp_path / f"candles_{encoding}_{rows}.parquet"
                metrics = _benchmark_one(encoding, inputs, pq_path)
                results.append(asdict(metrics))

    report = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "environment": {
            "python": platform.python_version(),
            "machine": platform.machine(),
            "system": platform.system(),
            "polars": pl.__version__,
            "pyarrow": pa.__version__,
            "duckdb": duckdb.__version__,
            "numpy": np.__version__,
            "compression": COMPRESSION,
            "row_group_size": ROW_GROUP_SIZE,
            "repeats": REPEATS,
        },
        "methodology_limitations": [
            "Synthetic 1-minute OHLCV data across 50 symbols; not real FYERS/NSE ticks.",
            "tracemalloc captures Python heap allocations only, not native Rust/Arrow buffers.",
            "ru_maxrss reflects cumulative process peak RSS across sequential benchmark steps.",
        ],
        "edge_cases": _run_edge_case_checks(),
        "benchmarks": results,
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
