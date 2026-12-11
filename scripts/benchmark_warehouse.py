"""Reproducible ~1M-row historical warehouse benchmark: large write vs incremental writes.

Run standalone (never part of default pytest):
    uv run python scripts/benchmark_warehouse.py
"""

from __future__ import annotations

import argparse
import gc
import json
import multiprocessing as mp
import platform
import resource
import sys
import tempfile
import time
import tracemalloc
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from quantedge.core.config import ParquetCompression
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    AdjustmentStatus,
    AvailabilitySource,
    Timeframe,
)
from quantedge.storage import (
    CandleQuery,
    DatasetIdentity,
    HistoricalWarehouse,
    PartitionKey,
    PublicationBatchRecord,
    PublicationState,
    WarehouseCatalog,
    WarehouseConfig,
    WarehouseLayer,
)

NUM_INSTRUMENTS = 50
NUM_TRADING_DAYS = 54
BARS_PER_DAY = 375  # 50 * 54 * 375 = 1,012,500 canonical 1m rows


def _rss_mib() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return raw / (1024 * 1024)
    return raw / 1024


def _build_synthetic_dataset() -> tuple[pl.DataFrame, list[date]]:
    """Build 1,012,500 deterministic synthetic 1m candles over 50 symbols & 54 trading days."""
    rng = np.random.default_rng(42)
    base_day = date(2026, 1, 1)
    trading_dates: list[date] = []
    cursor = base_day
    while len(trading_dates) < NUM_TRADING_DAYS:
        if cursor.weekday() < 5:
            trading_dates.append(cursor)
        cursor += timedelta(days=1)

    rows_per_inst = NUM_TRADING_DAYS * BARS_PER_DAY
    total_rows = NUM_INSTRUMENTS * rows_per_inst

    day_opens = [
        datetime(d.year, d.month, d.day, 3, 45, tzinfo=UTC) + timedelta(minutes=m)
        for d in trading_dates
        for m in range(BARS_PER_DAY)
    ]
    all_opens = day_opens * NUM_INSTRUMENTS
    all_closes = [t + timedelta(minutes=1) for t in all_opens]
    ingest_ts = datetime(2026, 4, 1, 0, 0, tzinfo=UTC)

    inst_ids: list[str] = []
    for idx in range(NUM_INSTRUMENTS):
        sym = f"NSE:EQ:BENCH{idx:02d}"
        inst_ids.extend([sym] * rows_per_inst)

    base_px = rng.integers(10_000_000, 35_000_000, size=total_rows, dtype=np.int64)
    high_px = base_px + rng.integers(500, 25_000, size=total_rows, dtype=np.int64)
    low_px = base_px - rng.integers(500, 25_000, size=total_rows, dtype=np.int64)
    close_px = np.clip(
        base_px + rng.integers(-15_000, 15_000, size=total_rows, dtype=np.int64),
        low_px,
        high_px,
    )
    vols = rng.integers(100, 100_000, size=total_rows, dtype=np.int64)

    df = pl.DataFrame(
        {
            "instrument_id": pl.Series(inst_ids, dtype=pl.String()),
            "timeframe": pl.Series([Timeframe.M1.value] * total_rows, dtype=pl.String()),
            "bar_open_time": pl.Series(all_opens, dtype=pl.Datetime("us", "UTC")),
            "bar_close_time": pl.Series(all_closes, dtype=pl.Datetime("us", "UTC")),
            "event_time": pl.Series(all_closes, dtype=pl.Datetime("us", "UTC")),
            "availability_time": pl.Series(all_closes, dtype=pl.Datetime("us", "UTC")),
            "availability_source": pl.Series(
                [AvailabilitySource.ESTIMATED_RULE.value] * total_rows, dtype=pl.String()
            ),
            "ingestion_time": pl.Series([ingest_ts] * total_rows, dtype=pl.Datetime("us", "UTC")),
            "timestamp_provenance": pl.Series(
                ["synthetic_1m_benchmark"] * total_rows, dtype=pl.String()
            ),
            "open": pl.Series(base_px, dtype=pl.Int64()),
            "high": pl.Series(high_px, dtype=pl.Int64()),
            "low": pl.Series(low_px, dtype=pl.Int64()),
            "close": pl.Series(close_px, dtype=pl.Int64()),
            "volume": pl.Series(vols, dtype=pl.Int64()),
            "source": pl.Series(["synthetic_bench"] * total_rows, dtype=pl.String()),
            "adjustment_status": pl.Series(
                [AdjustmentStatus.UNVERIFIED.value] * total_rows, dtype=pl.String()
            ),
            "is_complete": pl.Series([True] * total_rows, dtype=pl.Boolean()),
            "schema_version": pl.Series([CANDLE_SCHEMA_VERSION] * total_rows, dtype=pl.String()),
            "quality_flags": pl.Series([[] for _ in range(total_rows)], dtype=pl.List(pl.String())),
        },
        schema=CANDLE_POLARS_SCHEMA,
    )
    return df, trading_dates


def _run_mode(mode: str) -> dict[str, Any]:
    df, trading_dates = _build_synthetic_dataset()
    estimated_uncompressed_bytes = int(df.estimated_size())

    with tempfile.TemporaryDirectory(prefix=f"quantedge_wh_{mode}_") as tmp:
        root = Path(tmp) / "warehouse"
        cfg = WarehouseConfig(
            warehouse_root=root,
            catalog_path=root / "catalog.sqlite",
            compression=ParquetCompression.ZSTD,
            row_group_size=100_000,
            instrument_buckets=16,
        )
        wh = HistoricalWarehouse(cfg)
        ds = DatasetIdentity(
            dataset_id="nifty50_synth_1m",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic_bench",
            adjustment_status=AdjustmentStatus.UNVERIFIED,
        )

        published_batches: list[tuple[str, list[Any]]] = []
        total_written = 0

        gc.collect()
        tracemalloc.start()
        t0 = time.perf_counter()
        if mode == "large":
            res = wh.write_silver_candles(df, dataset=ds, write_idempotency_key="bench_large_v1")
            total_written = res.clean_rows_written
            if res.batch_id is not None:
                published_batches.append((res.batch_id, list(res.files_published)))
        elif mode == "incremental":
            day_slices = [df.filter(pl.col("bar_open_time").dt.date() == d) for d in trading_dates]
            for d_idx, day_df in enumerate(day_slices):
                res = wh.write_silver_candles(
                    day_df, dataset=ds, write_idempotency_key=f"bench_inc_day_{d_idx:03d}"
                )
                total_written += res.clean_rows_written
                if res.batch_id is not None:
                    published_batches.append((res.batch_id, list(res.files_published)))
        else:
            raise ValueError(f"Unsupported mode: {mode}")

        snap = wh.seal_dataset(dataset_id="nifty50_synth_1m", dataset_version="v1")
        write_elapsed_s = time.perf_counter() - t0
        _, write_heap_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        parquet_files = sorted((root / "silver").rglob("*.parquet"))
        total_parquet_bytes = sum(p.stat().st_size for p in parquet_files)
        catalog_bytes = cfg.catalog_path.stat().st_size

        t1 = time.perf_counter()
        single_res = wh.query_candles(
            CandleQuery(
                dataset_id="nifty50_synth_1m",
                dataset_version="v1",
                instrument_ids=("NSE:EQ:BENCH07",),
                timeframe=Timeframe.M1,
                adjustment_status=AdjustmentStatus.UNVERIFIED,
                require_sealed=True,
            )
        )
        single_query_s = time.perf_counter() - t1

        multi_ids = tuple(f"NSE:EQ:BENCH{i:02d}" for i in range(10))
        t2 = time.perf_counter()
        multi_res = wh.query_candles(
            CandleQuery(
                dataset_id="nifty50_synth_1m",
                dataset_version="v1",
                instrument_ids=multi_ids,
                timeframe=Timeframe.M1,
                start_time_utc=datetime(2026, 2, 1, 0, 0, tzinfo=UTC),
                end_time_utc=datetime(2026, 2, 28, 23, 59, tzinfo=UTC),
                adjustment_status=AdjustmentStatus.UNVERIFIED,
                require_sealed=True,
            )
        )
        multi_query_s = time.perf_counter() - t2

        t3 = time.perf_counter()
        integrity = wh.verify_integrity()
        integrity_s = time.perf_counter() - t3

        # Measure pure SQLite catalog registration overhead for the emitted batches/manifests
        cat_only_cfg = WarehouseConfig(
            warehouse_root=Path(tmp) / "wh_cat_only",
            catalog_path=Path(tmp) / "wh_cat_only" / "catalog.sqlite",
            instrument_buckets=cfg.instrument_buckets,
        )
        cat_only = WarehouseCatalog(cat_only_cfg)
        cat_only.initialize()
        t4 = time.perf_counter()
        cat_only.ensure_dataset_registered(dataset=ds, now_utc=snap.created_at_utc)
        for batch_id, manifests in published_batches:
            cat_only.register_staging_batch(
                PublicationBatchRecord(
                    batch_id=batch_id,
                    dataset_id=ds.dataset_id,
                    dataset_version=ds.dataset_version,
                    write_idempotency_key=None,
                    batch_content_digest="a" * 64,
                    expected_file_count=len(manifests),
                    status=PublicationState.STAGING,
                    created_at_utc=snap.created_at_utc,
                )
            )
            stats_arg = []
            for m in manifests:
                parts = m.partition_key.split("/")
                pkey = PartitionKey(
                    layer=m.layer,
                    dataset_id=m.dataset_id,
                    dataset_version=m.dataset_version,
                    timeframe=m.timeframe,
                    adjustment_status=m.adjustment_status,
                    period=parts[5],
                    bucket_id=int(parts[6][1:]),
                )
                cat_only.ensure_partition(partition=pkey)
                cat_only.register_staging_manifest(
                    m.model_copy(
                        update={
                            "publication_state": PublicationState.STAGING,
                            "published_at_utc": None,
                        }
                    )
                )
                stats_arg.append(
                    (
                        m.file_id,
                        [("NSE:EQ:SYNTH", 1000, m.min_bar_open_utc, m.max_bar_open_utc)],
                    )
                )
            cat_only.commit_batch(
                batch_id=batch_id,
                published_at_utc=snap.sealed_at_utc or snap.created_at_utc,
                per_file_instrument_stats=stats_arg,
            )
        catalog_reg_s = time.perf_counter() - t4

        if total_written != df.height:
            raise RuntimeError(f"Expected {df.height} written rows, got {total_written}.")
        if not integrity.is_healthy:
            raise RuntimeError("Benchmark warehouse failed integrity check.")

        return {
            "mode": mode,
            "batches": len(published_batches),
            "platform": {
                "machine": platform.machine(),
                "python": platform.python_version(),
                "rss_peak_mib": round(_rss_mib(), 2),
                "write_py_heap_peak_mib": round(write_heap_peak / (1024 * 1024), 2),
            },
            "dataset": {
                "rows": df.height,
                "instruments": NUM_INSTRUMENTS,
                "trading_days": NUM_TRADING_DAYS,
                "instrument_buckets": cfg.instrument_buckets,
                "in_memory_mib": round(estimated_uncompressed_bytes / (1024 * 1024), 2),
            },
            "write_metrics": {
                "total_publish_and_seal_s": round(write_elapsed_s, 4),
                "catalog_registration_s": round(catalog_reg_s, 4),
                "parquet_files_generated": len(parquet_files),
                "total_parquet_bytes": total_parquet_bytes,
                "total_parquet_mib": round(total_parquet_bytes / (1024 * 1024), 2),
                "avg_file_kib": round((total_parquet_bytes / len(parquet_files)) / 1024, 2),
                "compression_ratio_vs_polars": round(
                    estimated_uncompressed_bytes / total_parquet_bytes, 2
                ),
                "catalog_sqlite_kib": round(catalog_bytes / 1024, 2),
            },
            "query_metrics": {
                "single_instrument_files_scanned": single_res.metadata.files_scanned,
                "single_instrument_rows": single_res.metadata.row_count,
                "single_instrument_checksum_query_s": round(single_query_s, 4),
                "multi_10_inst_1m_files_scanned": multi_res.metadata.files_scanned,
                "multi_10_inst_1m_rows": multi_res.metadata.row_count,
                "multi_10_inst_1m_checksum_query_s": round(multi_query_s, 4),
            },
            "integrity_metrics": {
                "committed_files_checked": integrity.committed_files_checked,
                "is_healthy": integrity.is_healthy,
                "verify_integrity_s": round(integrity_s, 4),
            },
        }


def _worker_queue(mode: str, queue: Any) -> None:
    queue.put(_run_mode(mode))


def _run_in_fresh_process(mode: str) -> dict[str, Any]:
    ctx = mp.get_context("spawn")
    queue: mp.Queue[dict[str, Any]] = ctx.Queue()
    proc = ctx.Process(target=_worker_queue, args=(mode, queue))
    proc.start()
    result = queue.get()
    proc.join()
    if proc.exitcode != 0:
        raise RuntimeError(f"Benchmark worker failed for mode={mode!r} (exit={proc.exitcode}).")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="QuantEdge Phase 1C.1 Warehouse Benchmark")
    parser.add_argument("--mode", choices=("both", "large", "incremental"), default="both")
    args = parser.parse_args()

    if args.mode in ("large", "incremental"):
        print(json.dumps(_run_mode(args.mode), indent=2))
        return

    combined = {
        "large_write": _run_in_fresh_process("large"),
        "incremental_54_daily_writes": _run_in_fresh_process("incremental"),
    }
    print(json.dumps(combined, indent=2))


if __name__ == "__main__":
    main()
