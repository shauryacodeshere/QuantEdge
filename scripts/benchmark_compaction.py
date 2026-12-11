"""Bounded-memory ~1M-row Silver Parquet compaction benchmark (Phase 1C.5A)."""

from __future__ import annotations

import json
import platform
import resource
import sys
import tempfile
import time as pytime
import tracemalloc
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import polars as pl

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    IST,
    AdjustmentStatus,
    Timeframe,
)
from quantedge.storage import (
    CandleQuery,
    CompactionPolicyConfig,
    DatasetIdentity,
    HistoricalWarehouse,
    IntegrityCheckMode,
    PublicationState,
    WarehouseConfig,
    WarehouseLayer,
    compact_sealed_dataset,
)
from quantedge.storage.warehouse import _sha256_file, resolve_safe_path


def _peak_rss_mib() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / (1024.0 * 1024.0) if sys.platform == "darwin" else raw / 1024.0


def _generate_day_chunk(
    *,
    inst_ids: list[str],
    trading_days: list[date],
    ingested_utc: datetime,
) -> pl.DataFrame:
    """Generate clean canonical 1m synthetic OHLCV rows for a small batch of trading days."""
    n_inst = len(inst_ids)
    n_days = len(trading_days)
    mins_per_day = 375
    n_rows = n_inst * n_days * mins_per_day

    base_opens: list[int] = [
        int(datetime.combine(d, time(9, 15), tzinfo=IST).astimezone(UTC).timestamp() * 1_000_000)
        for d in trading_days
    ]
    day_arr = np.repeat(np.array(base_opens, dtype=np.int64), mins_per_day)
    min_arr = np.tile(np.arange(mins_per_day, dtype=np.int64) * 60_000_000, n_days)
    per_inst_open = day_arr + min_arr
    open_us = np.tile(per_inst_open, n_inst)
    close_us = open_us + 60_000_000

    inst_col = np.repeat(np.array(inst_ids, dtype=object), n_days * mins_per_day)
    base_px = np.linspace(1000.0, 2500.0, n_inst, dtype=np.float64)
    p_open = np.round(np.repeat(base_px, n_days * mins_per_day) * 10_000).astype(np.int64)
    p_open = p_open + (np.arange(n_rows, dtype=np.int64) % 100) * 100
    p_high = p_open + 15_000
    p_low = p_open - 12_000
    p_close = p_open + 5_000
    vol = 1_000 + (np.arange(n_rows, dtype=np.int64) % 500) * 10

    ingest_us = int(ingested_utc.timestamp() * 1_000_000)

    df = pl.DataFrame(
        {
            "instrument_id": pl.Series(inst_col, dtype=pl.String),
            "timeframe": pl.Series(["1m"] * n_rows, dtype=pl.String),
            "bar_open_time": pl.Series(open_us, dtype=pl.Datetime("us", "UTC")),
            "bar_close_time": pl.Series(close_us, dtype=pl.Datetime("us", "UTC")),
            "event_time": pl.Series(close_us, dtype=pl.Datetime("us", "UTC")),
            "availability_time": pl.Series(close_us, dtype=pl.Datetime("us", "UTC")),
            "availability_source": pl.Series(["ESTIMATED_RULE"] * n_rows, dtype=pl.String),
            "ingestion_time": pl.Series(
                np.full(n_rows, ingest_us, dtype=np.int64), dtype=pl.Datetime("us", "UTC")
            ),
            "timestamp_provenance": pl.Series(["synthetic:bench_1m"] * n_rows, dtype=pl.String),
            "open": pl.Series(p_open, dtype=pl.Int64),
            "high": pl.Series(p_high, dtype=pl.Int64),
            "low": pl.Series(p_low, dtype=pl.Int64),
            "close": pl.Series(p_close, dtype=pl.Int64),
            "volume": pl.Series(vol, dtype=pl.Int64),
            "source": pl.Series(["synthetic"] * n_rows, dtype=pl.String),
            "adjustment_status": pl.Series(
                [AdjustmentStatus.UNVERIFIED.value] * n_rows, dtype=pl.String
            ),
            "is_complete": pl.Series(np.ones(n_rows, dtype=bool), dtype=pl.Boolean),
            "schema_version": pl.Series([CANDLE_SCHEMA_VERSION] * n_rows, dtype=pl.String),
            "quality_flags": pl.Series([[]] * n_rows, dtype=pl.List(pl.String)),
        },
        schema=CANDLE_POLARS_SCHEMA,
    )
    return df


def _verify_version_manifests(warehouse: HistoricalWarehouse, ds_id: str, ds_ver: str) -> float:
    t0 = pytime.perf_counter()
    manifests = warehouse.catalog.list_manifests(
        dataset_id=ds_id,
        dataset_version=ds_ver,
        publication_states=(PublicationState.COMMITTED,),
    )
    root = warehouse.config.warehouse_root.resolve()
    for m in manifests:
        target = resolve_safe_path(root, *m.relative_path.split("/"))
        _ = target.stat().st_size == m.file_size_bytes and _sha256_file(target) == m.sha256_checksum
    return pytime.perf_counter() - t0


def run_benchmark() -> dict[str, object]:
    num_instruments = 50
    num_days = 54  # 50 * 54 * 375 = 1,012,500 rows
    days_per_write_batch = 2  # 27 incremental batches -> ~27 * 16 = 432-864 small files
    inst_ids = [f"NSE:EQ:SYNTH_{i:03d}" for i in range(1, num_instruments + 1)]
    ingested_utc = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)

    trading_days: list[date] = []
    cur = date(2025, 1, 1)
    while len(trading_days) < num_days:
        if cur.weekday() < 5:
            trading_days.append(cur)
        cur += timedelta(days=1)

    with tempfile.TemporaryDirectory(prefix="qe_bench_compact_") as tmp:
        wh_root = Path(tmp) / "wh"
        wh = HistoricalWarehouse(
            WarehouseConfig(
                warehouse_root=wh_root,
                catalog_path=wh_root / "catalog.sqlite",
                instrument_buckets=16,
            )
        )
        ds_src = DatasetIdentity(
            dataset_id="bench_compact_m1",
            dataset_version="v1_small",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
            adjustment_status=AdjustmentStatus.UNVERIFIED,
        )

        # Incremental small-batch writes spanning 2+ months
        t_ingest_0 = pytime.perf_counter()
        for start_idx in range(0, len(trading_days), days_per_write_batch):
            chunk_days = trading_days[start_idx : start_idx + days_per_write_batch]
            chunk_df = _generate_day_chunk(
                inst_ids=inst_ids, trading_days=chunk_days, ingested_utc=ingested_utc
            )
            wh.write_silver_candles(chunk_df, dataset=ds_src)
        wh.seal_dataset(dataset_id="bench_compact_m1", dataset_version="v1_small")
        ingest_elapsed = pytime.perf_counter() - t_ingest_0

        t_int_before_0 = pytime.perf_counter()
        int_before = wh.verify_integrity()
        verify_integrity_before_s = pytime.perf_counter() - t_int_before_0
        ver_scan_before_s = _verify_version_manifests(wh, "bench_compact_m1", "v1_small")

        # Baseline query latencies before compaction
        q_single_src = CandleQuery(
            dataset_id="bench_compact_m1",
            dataset_version="v1_small",
            timeframe=Timeframe.M1,
            instrument_ids=("NSE:EQ:SYNTH_001",),
            adjustment_status=AdjustmentStatus.UNVERIFIED,
            integrity_mode=IntegrityCheckMode.FAST_STAT,
            require_sealed=True,
        )
        q_multi_src = CandleQuery(
            dataset_id="bench_compact_m1",
            dataset_version="v1_small",
            timeframe=Timeframe.M1,
            instrument_ids=tuple(inst_ids[:10]),
            adjustment_status=AdjustmentStatus.UNVERIFIED,
            integrity_mode=IntegrityCheckMode.FAST_STAT,
            require_sealed=True,
        )
        t0 = pytime.perf_counter()
        res_s_before = wh.query_candles(q_single_src)
        single_query_before_s = pytime.perf_counter() - t0
        t0 = pytime.perf_counter()
        res_m_before = wh.query_candles(q_multi_src)
        multi_query_before_s = pytime.perf_counter() - t0

        # Measure bounded compaction runtime and peak traced Python allocations
        rss_before_compaction_mib = _peak_rss_mib()
        tracemalloc.start()
        t_comp_0 = pytime.perf_counter()
        comp_res = compact_sealed_dataset(
            wh,
            dataset_id="bench_compact_m1",
            source_version="v1_small",
            destination_version="v1_compacted",
            policy=CompactionPolicyConfig(
                target_file_size_bytes=32 * 1024 * 1024,
                min_eligible_file_count=2,
                max_input_batch_bytes=128 * 1024 * 1024,
                max_memory_budget_bytes=512 * 1024 * 1024,
            ),
        )
        compaction_elapsed = pytime.perf_counter() - t_comp_0
        _, python_peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        rss_after_compaction_mib = _peak_rss_mib()

        ver_scan_after_s = _verify_version_manifests(wh, "bench_compact_m1", "v1_compacted")
        t_int_both_0 = pytime.perf_counter()
        int_after_all = wh.verify_integrity()
        verify_integrity_warehouse_total_s = pytime.perf_counter() - t_int_both_0

        q_single_dst = q_single_src.model_copy(update={"dataset_version": "v1_compacted"})
        q_multi_dst = q_multi_src.model_copy(update={"dataset_version": "v1_compacted"})
        t0 = pytime.perf_counter()
        res_s_after = wh.query_candles(q_single_dst)
        single_query_after_s = pytime.perf_counter() - t0
        t0 = pytime.perf_counter()
        res_m_after = wh.query_candles(q_multi_dst)
        multi_query_after_s = pytime.perf_counter() - t0

        equiv = comp_res.equivalence_report
        return {
            "hardware": {
                "platform": platform.platform(),
                "machine": platform.machine(),
                "python": platform.python_version(),
            },
            "dataset_scale": {
                "instruments": num_instruments,
                "trading_days": num_days,
                "total_rows": comp_res.plan.total_rows,
                "incremental_write_batches": len(range(0, len(trading_days), days_per_write_batch)),
                "incremental_ingest_s": round(ingest_elapsed, 3),
            },
            "compaction": {
                "outcome": comp_res.outcome.value,
                "input_file_count": comp_res.measured_files_before,
                "output_file_count": comp_res.measured_files_after,
                "input_total_bytes": comp_res.measured_bytes_before,
                "output_total_bytes": comp_res.measured_bytes_after,
                "compaction_plus_equivalence_runtime_s": round(compaction_elapsed, 3),
                "python_tracemalloc_peak_mib": round(python_peak_bytes / (1024 * 1024), 2),
                "process_rss_before_compaction_mib": round(rss_before_compaction_mib, 2),
                "process_rss_after_compaction_mib": round(rss_after_compaction_mib, 2),
            },
            "queries": {
                "single_instrument_rows": res_s_before.candles.height,
                "single_instrument_rows_after": res_s_after.candles.height,
                "single_instrument_before_s": round(single_query_before_s, 4),
                "single_instrument_after_s": round(single_query_after_s, 4),
                "multi_instrument_10_rows": res_m_before.candles.height,
                "multi_instrument_10_rows_after": res_m_after.candles.height,
                "multi_instrument_10_before_s": round(multi_query_before_s, 4),
                "multi_instrument_10_after_s": round(multi_query_after_s, 4),
            },
            "integrity": {
                "verify_integrity_source_only_s": round(verify_integrity_before_s, 4),
                "verify_integrity_source_healthy": int_before.is_healthy,
                "verify_integrity_both_versions_s": round(verify_integrity_warehouse_total_s, 4),
                "verify_integrity_both_healthy": int_after_all.is_healthy,
                "per_version_sha256_before_s": round(ver_scan_before_s, 4),
                "per_version_sha256_after_s": round(ver_scan_after_s, 4),
            },
            "equivalence": {
                "equivalent": equiv.equivalent if equiv else False,
                "source_row_count": equiv.source_row_count if equiv else 0,
                "target_row_count": equiv.target_row_count if equiv else 0,
                "source_duplicate_keys": equiv.source_duplicate_keys if equiv else -1,
                "target_duplicate_keys": equiv.target_duplicate_keys if equiv else -1,
                "multiset_diff_row_count": equiv.multiset_diff_row_count if equiv else -1,
                "source_logical_digest": equiv.source_logical_digest if equiv else "",
                "target_logical_digest": equiv.target_logical_digest if equiv else "",
            },
            "limitations": [
                (
                    "process_rss captures OS process lifetime high-water mark (ru_maxrss), "
                    "including prior data generation phase."
                ),
                (
                    "tracemalloc captures Python heap allocations during compaction+equivalence, "
                    "excluding native C++/Rust Polars/DuckDB arenas."
                ),
                (
                    "Single-run synthetic benchmark; actual runtime varies with OS disk cache "
                    "warmth and data distribution."
                ),
            ],
        }


if __name__ == "__main__":
    print(json.dumps(run_benchmark(), indent=2))
