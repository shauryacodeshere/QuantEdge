"""Bounded-memory ~1M-row Phase 2B replay vs execution simulation benchmark."""

from __future__ import annotations

import json
import platform
import resource
import sys
import tempfile
import time as pytime
import tracemalloc
from datetime import UTC, datetime, time
from decimal import Decimal
from pathlib import Path

from scripts.benchmark_backtest_replay import _build_universe_and_calendar, _generate_day_chunk

from quantedge.backtesting import (
    BacktestConfig,
    BacktestSimulationPolicy,
    FixedBpsSlippageModel,
    FixedLotSyntheticIntentProposer,
    LiquidityPolicy,
    ResearchRunMode,
    SessionFilterPolicy,
    SimulationExecutionPolicy,
    run_backtest_replay,
)
from quantedge.market_data import IST, AdjustmentStatus, Timeframe
from quantedge.storage import (
    DatasetIdentity,
    HistoricalWarehouse,
    IntegrityCheckMode,
    WarehouseConfig,
    WarehouseLayer,
)
from quantedge.strategies import BarCountProbeStrategy


def _peak_rss_mib() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / (1024.0 * 1024.0) if sys.platform == "darwin" else raw / 1024.0


def run_benchmark() -> dict[str, object]:
    """Compare replay-only vs replay+execution on 1,012,500 synthetic 1m bars."""
    num_instruments = 50
    num_days = 54  # 50 * 54 * 375 = 1,012,500 rows
    reg, cal, inst_ids, trading_days = _build_universe_and_calendar(
        num_instruments=num_instruments, num_days=num_days
    )
    ingested_utc = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)

    with tempfile.TemporaryDirectory(prefix="qe_bench_exec_p2b_") as tmp:
        wh_root = Path(tmp) / "wh"
        wh = HistoricalWarehouse(
            WarehouseConfig(
                warehouse_root=wh_root,
                catalog_path=wh_root / "catalog.sqlite",
                instrument_buckets=16,
            )
        )
        ds = DatasetIdentity(
            dataset_id="bench_exec_p2b_m1",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
            adjustment_status=AdjustmentStatus.UNVERIFIED,
        )
        for i in range(0, len(trading_days), 6):
            chunk_days = trading_days[i : i + 6]
            df_chunk = _generate_day_chunk(
                inst_ids=inst_ids, trading_days=chunk_days, ingested_utc=ingested_utc
            )
            wh.write_silver_candles(df_chunk, dataset=ds)
        wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

        start_utc = datetime.combine(trading_days[0], time(9, 15), tzinfo=IST).astimezone(UTC)
        end_utc = datetime.combine(trading_days[-1], time(15, 30), tzinfo=IST).astimezone(UTC)

        base_cfg = BacktestConfig(
            strategy_id="test_bar_count_probe_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.UNVERIFIED,
            instrument_ids=tuple(inst_ids),
            timeframes=(Timeframe.M1,),
            start_time_utc=start_utc,
            end_time_utc=end_utc,
            run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
            allow_synthetic_data=True,
            warmup_bars=375,
            replay_batch_size=50_000,
            max_history_window=500,
            duckdb_memory_limit_mb=512,
            integrity_mode=IntegrityCheckMode.FAST_STAT,
            simulation_policy=BacktestSimulationPolicy(
                session_filter_policy=SessionFilterPolicy.VERIFIED_REGULAR_ONLY,
                require_verified_calendar=True,
            ),
            collect_signals=False,
        )

        # 1. Profiled Replay-Only baseline
        tracemalloc.start()
        t0 = pytime.perf_counter()
        res_replay = run_backtest_replay(
            warehouse=wh,
            config=base_cfg,
            strategy=BarCountProbeStrategy(
                strategy_id="test_bar_count_probe_v1",
                target_instrument_id=inst_ids[0],
                timeframe=Timeframe.M1,
                emit_every_n_bars=250,
                record_observations=False,
                lookback_window_check=20,
            ),
            registry=reg,
            calendar=cal,
            persist_run=False,
        )
        replay_profiled_s = pytime.perf_counter() - t0
        _, replay_heap_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        # 2. Profiled Replay + Phase 2B OHLC Execution
        exec_pol = SimulationExecutionPolicy(
            liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.10")),
            slippage_model=FixedBpsSlippageModel(bps=Decimal("5")),
        )
        exec_cfg = base_cfg.model_copy(update={"execution_policy": exec_pol})
        tracemalloc.start()
        t1 = pytime.perf_counter()
        res_exec = run_backtest_replay(
            warehouse=wh,
            config=exec_cfg,
            strategy=BarCountProbeStrategy(
                strategy_id="test_bar_count_probe_v1",
                target_instrument_id=inst_ids[0],
                timeframe=Timeframe.M1,
                emit_every_n_bars=250,
                record_observations=False,
                lookback_window_check=20,
            ),
            registry=reg,
            calendar=cal,
            order_proposer=FixedLotSyntheticIntentProposer(quantity_per_signal=200),
            persist_run=False,
        )
        exec_profiled_s = pytime.perf_counter() - t1
        _, exec_heap_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        rss_after_profiled = _peak_rss_mib()

        # 3. Unprofiled Replay + Execution timing (also checks determinism vs run #2)
        t2 = pytime.perf_counter()
        res_exec_unprof = run_backtest_replay(
            warehouse=wh,
            config=exec_cfg,
            strategy=BarCountProbeStrategy(
                strategy_id="test_bar_count_probe_v1",
                target_instrument_id=inst_ids[0],
                timeframe=Timeframe.M1,
                emit_every_n_bars=250,
                record_observations=False,
                lookback_window_check=20,
            ),
            registry=reg,
            calendar=cal,
            order_proposer=FixedLotSyntheticIntentProposer(quantity_per_signal=200),
            persist_run=False,
        )
        exec_unprofiled_s = pytime.perf_counter() - t2
        rss_final = _peak_rss_mib()

        report = res_exec.execution_report
        diag = report.diagnostics if report is not None else None
        total_candles = res_exec.diagnostics.observations_dispatched
        return {
            "hardware": {
                "platform": platform.platform(),
                "machine": platform.machine(),
                "python": platform.python_version(),
            },
            "workload": {
                "candles": total_candles,
                "instruments": num_instruments,
                "trading_days": num_days,
                "signals_emitted": res_exec.diagnostics.signals_emitted,
            },
            "execution_diagnostics": diag.model_dump(mode="json") if diag is not None else None,
            "performance": {
                "replay_only_profiled_s": round(replay_profiled_s, 3),
                "replay_only_profiled_cps": round(total_candles / replay_profiled_s, 1),
                "replay_only_heap_mib": round(replay_heap_bytes / (1024 * 1024), 2),
                "replay_plus_exec_profiled_s": round(exec_profiled_s, 3),
                "replay_plus_exec_profiled_cps": round(total_candles / exec_profiled_s, 1),
                "replay_plus_exec_heap_mib": round(exec_heap_bytes / (1024 * 1024), 2),
                "replay_plus_exec_unprofiled_s": round(exec_unprofiled_s, 3),
                "replay_plus_exec_unprofiled_cps": round(total_candles / exec_unprofiled_s, 1),
                "peak_process_rss_mib": round(max(rss_after_profiled, rss_final), 2),
            },
            "reproducibility": {
                "execution_fingerprint_1": res_exec.execution_fingerprint_sha256,
                "execution_fingerprint_2": res_exec_unprof.execution_fingerprint_sha256,
                "execution_fingerprints_match": (
                    res_exec.execution_fingerprint_sha256
                    == res_exec_unprof.execution_fingerprint_sha256
                ),
                "result_fingerprint_replay_only": res_replay.identity.result_fingerprint_sha256,
                "result_fingerprint_exec_1": res_exec.identity.result_fingerprint_sha256,
                "result_fingerprint_exec_2": res_exec_unprof.identity.result_fingerprint_sha256,
                "result_fingerprints_match": (
                    res_exec.identity.result_fingerprint_sha256
                    == res_exec_unprof.identity.result_fingerprint_sha256
                ),
            },
        }


if __name__ == "__main__":
    print(json.dumps(run_benchmark(), indent=2))
