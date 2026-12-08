"""Standalone validation and O(N) aggregation benchmark up to ~1M rows.

Run standalone (not part of default pytest):
    uv run python scripts/benchmark_validation_aggregation.py
"""

from __future__ import annotations

import gc
import json
import platform
import resource
import statistics
import time
import tracemalloc
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import numpy as np
import polars as pl

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    AdjustmentStatus,
    AvailabilitySource,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    aggregate_1m_candles,
    validate_candles,
)

# 100 trading days x 375 bars/day = 37,500 bars/instrument; 27 instruments = 1,012,500 rows.
SCALES = (
    ("10k", 1, 27),  # 10,125 rows
    ("100k", 10, 27),  # 101,250 rows
    ("1M", 100, 27),  # 1,012,500 rows
)
REPEATS = 3


@dataclass(frozen=True)
class PipelineMetrics:
    scale: str
    rows: int
    validate_median_s: float
    agg_5m_median_s: float
    agg_60m_median_s: float
    agg_1d_median_s: float
    partitioned_1m_agg_60m_s: float
    py_heap_peak_mib: float
    rss_after_mib: float


def _rss_mib() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = (1024 * 1024) if platform.system() == "Darwin" else 1024
    return raw / divisor


def _time_repeated(fn: Callable[[], Any], repeats: int = REPEATS) -> tuple[float, Any]:
    timings: list[float] = []
    last: Any = None
    for _ in range(repeats):
        gc.collect()
        t0 = time.perf_counter()
        last = fn()
        timings.append(time.perf_counter() - t0)
    return statistics.median(timings), last


def _build_synthetic_fixture(
    num_days: int, num_instruments: int, seed: int = 123
) -> tuple[pl.DataFrame, ExchangeCalendar, InstrumentRegistry]:
    session = SessionSchedule()
    start_day = date(2024, 1, 1)
    trading_dates = [start_day + timedelta(days=i) for i in range(num_days)]
    calendar = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(trading_date=d, is_trading_day=True, session=session)
            for d in trading_dates
        ]
    )

    instruments = [
        Instrument(
            instrument_id=f"NSE:EQ:SYNTH_{i:02d}",
            instrument_type=InstrumentType.EQUITY,
            exchange=Exchange.NSE,
            segment=MarketSegment.CM,
            symbol=f"SYNTH_{i:02d}",
            listing_date=date(2020, 1, 1),
            settlement_type=SettlementType.PHYSICAL,
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=date(2020, 1, 1),
                    lot_size=1,
                    tick_size=Decimal("0.05"),
                    is_tradable=True,
                ),
            ),
        )
        for i in range(num_instruments)
    ]
    registry = InstrumentRegistry.from_instruments(instruments)

    bars_per_day = 375
    rows_per_inst = num_days * bars_per_day
    total_rows = rows_per_inst * num_instruments
    rng = np.random.default_rng(seed)

    day_opens_us = np.array(
        [int(calendar.session_bounds_utc(d)[0].timestamp() * 1_000_000) for d in trading_dates],
        dtype=np.int64,
    )
    minute_offsets = np.arange(bars_per_day, dtype=np.int64) * 60_000_000
    per_inst_open_us = (day_opens_us[:, None] + minute_offsets[None, :]).reshape(-1)
    bar_open_us = np.tile(per_inst_open_us, num_instruments)
    bar_close_us = bar_open_us + 60_000_000

    inst_ids = np.repeat(
        np.array([f"NSE:EQ:SYNTH_{i:02d}" for i in range(num_instruments)], dtype=object),
        rows_per_inst,
    )

    base = rng.integers(5_000, 100_000, size=total_rows, dtype=np.int64) * 500
    close_px = np.maximum(500, base + rng.integers(-10, 11, size=total_rows, dtype=np.int64) * 500)
    high_px = (
        np.maximum(base, close_px) + rng.integers(0, 20, size=total_rows, dtype=np.int64) * 500
    )
    low_px = np.maximum(
        500, np.minimum(base, close_px) - rng.integers(0, 20, size=total_rows, dtype=np.int64) * 500
    )
    vol = rng.integers(100, 100_000, size=total_rows, dtype=np.int64)
    ingest_us = np.full(
        total_rows, int(datetime(2025, 1, 1, tzinfo=UTC).timestamp() * 1_000_000), dtype=np.int64
    )

    df = pl.DataFrame(
        {
            "instrument_id": pl.Series(inst_ids, dtype=pl.String),
            "timeframe": pl.Series(np.full(total_rows, "1m", dtype=object), dtype=pl.String),
            "bar_open_time": pl.Series(bar_open_us).cast(pl.Datetime("us", "UTC")),
            "bar_close_time": pl.Series(bar_close_us).cast(pl.Datetime("us", "UTC")),
            "event_time": pl.Series(bar_close_us).cast(pl.Datetime("us", "UTC")),
            "availability_time": pl.Series(bar_close_us).cast(pl.Datetime("us", "UTC")),
            "availability_source": pl.Series(
                np.full(total_rows, AvailabilitySource.ESTIMATED_RULE.value, dtype=object),
                dtype=pl.String,
            ),
            "ingestion_time": pl.Series(ingest_us).cast(pl.Datetime("us", "UTC")),
            "timestamp_provenance": pl.Series(
                np.full(total_rows, "synthetic_bench", dtype=object), dtype=pl.String
            ),
            "open": pl.Series(base, dtype=pl.Int64),
            "high": pl.Series(high_px, dtype=pl.Int64),
            "low": pl.Series(low_px, dtype=pl.Int64),
            "close": pl.Series(close_px, dtype=pl.Int64),
            "volume": pl.Series(vol, dtype=pl.Int64),
            "source": pl.Series(np.full(total_rows, "synthetic", dtype=object), dtype=pl.String),
            "adjustment_status": pl.Series(
                np.full(total_rows, AdjustmentStatus.RAW.value, dtype=object), dtype=pl.String
            ),
            "is_complete": pl.Series(np.ones(total_rows, dtype=bool), dtype=pl.Boolean),
            "schema_version": pl.Series(
                np.full(total_rows, CANDLE_SCHEMA_VERSION, dtype=object), dtype=pl.String
            ),
            "quality_flags": pl.Series([[] for _ in range(total_rows)], dtype=pl.List(pl.String())),
        },
        schema=CANDLE_POLARS_SCHEMA,
    )
    return df, calendar, registry


def _partitioned_agg_by_instrument(
    df: pl.DataFrame,
    *,
    target_timeframe: Timeframe,
    calendar: ExchangeCalendar,
    registry: InstrumentRegistry,
    batch_size: int = 9,
) -> pl.DataFrame:
    """Process large DataFrames in bounded instrument partitions to cap peak RAM on 8 GB M2."""
    inst_ids = [inst.instrument_id for inst in registry.list_instruments()]
    parts: list[pl.DataFrame] = []
    for idx in range(0, len(inst_ids), batch_size):
        batch_ids = inst_ids[idx : idx + batch_size]
        sub = df.filter(pl.col("instrument_id").is_in(batch_ids))
        parts.append(
            aggregate_1m_candles(
                sub,
                target_timeframe=target_timeframe,
                calendar=calendar,
                registry=registry,
                validate_input=False,
            )
        )
    return pl.concat(parts)


def main() -> None:
    results: list[dict[str, Any]] = []
    for label, num_days, num_inst in SCALES:
        df, cal, reg = _build_synthetic_fixture(num_days, num_inst)

        tracemalloc.start()
        val_s, report = _time_repeated(
            lambda data=df, c=cal, r=reg: validate_candles(data, registry=r, calendar=c)
        )
        if not report.is_clean:
            raise RuntimeError(f"Synthetic fixture failed validation: {report.issue_counts}")

        agg_5m_s, _ = _time_repeated(
            lambda data=df, c=cal, r=reg: aggregate_1m_candles(
                data, target_timeframe=Timeframe.M5, calendar=c, registry=r, validate_input=False
            )
        )
        agg_60m_s, _ = _time_repeated(
            lambda data=df, c=cal, r=reg: aggregate_1m_candles(
                data, target_timeframe=Timeframe.M60, calendar=c, registry=r, validate_input=False
            )
        )
        agg_1d_s, _ = _time_repeated(
            lambda data=df, c=cal, r=reg: aggregate_1m_candles(
                data, target_timeframe=Timeframe.D1, calendar=c, registry=r, validate_input=False
            )
        )
        part_60m_s, _ = _time_repeated(
            lambda data=df, c=cal, r=reg: _partitioned_agg_by_instrument(
                data, target_timeframe=Timeframe.M60, calendar=c, registry=r
            )
        )
        _, py_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        results.append(
            asdict(
                PipelineMetrics(
                    scale=label,
                    rows=df.height,
                    validate_median_s=round(val_s, 4),
                    agg_5m_median_s=round(agg_5m_s, 4),
                    agg_60m_median_s=round(agg_60m_s, 4),
                    agg_1d_median_s=round(agg_1d_s, 4),
                    partitioned_1m_agg_60m_s=round(part_60m_s, 4),
                    py_heap_peak_mib=round(py_peak / (1024 * 1024), 2),
                    rss_after_mib=round(_rss_mib(), 2),
                )
            )
        )

    output = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "environment": {
            "python": platform.python_version(),
            "machine": platform.machine(),
            "system": platform.system(),
            "polars": pl.__version__,
            "repeats": REPEATS,
        },
        "limitations": [
            "tracemalloc tracks Python heap allocations only, not Polars Rust native buffers.",
            "ru_maxrss is cumulative process peak RSS across sequential benchmark steps.",
            "Synthetic continuous 375-bar days across 27 instruments; real data has gaps/halts.",
        ],
        "benchmarks": results,
    }
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
