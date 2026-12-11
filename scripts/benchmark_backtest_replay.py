"""Bounded-memory ~1M-row deterministic backtest replay benchmark (Phase 2A)."""

from __future__ import annotations

import json
import platform
import resource
import sys
import tempfile
import time as pytime
import tracemalloc
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl

from quantedge.backtesting import (
    BacktestConfig,
    BacktestSimulationPolicy,
    ResearchRunMode,
    SessionFilterPolicy,
    run_backtest_replay,
)
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    IST,
    AdjustmentStatus,
    CalendarDayStatus,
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
)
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


def _build_universe_and_calendar(
    *, num_instruments: int, num_days: int
) -> tuple[InstrumentRegistry, ExchangeCalendar, list[str], list[date]]:
    insts: list[Instrument] = []
    inst_ids: list[str] = []
    for i in range(1, num_instruments + 1):
        iid = f"NSE:EQ:SYNTH_{i:03d}"
        inst_ids.append(iid)
        insts.append(
            Instrument(
                instrument_id=iid,
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol=f"SYNTH_{i:03d}",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"synthetic": iid},
                    ),
                ),
            )
        )
    sched = SessionSchedule()
    entries: list[TradingDayEntry] = []
    trading_days: list[date] = []
    cur = date(2025, 1, 1)
    while len(trading_days) < num_days:
        if cur.weekday() >= 5:
            entries.append(
                TradingDayEntry(
                    trading_date=cur,
                    is_trading_day=False,
                    day_status=CalendarDayStatus.KNOWN_CLOSED_WEEKEND,
                    note="Weekend",
                )
            )
        else:
            entries.append(
                TradingDayEntry(
                    trading_date=cur,
                    is_trading_day=True,
                    day_status=CalendarDayStatus.VERIFIED_TRADING,
                    session=sched,
                )
            )
            trading_days.append(cur)
        cur += timedelta(days=1)
    return (
        InstrumentRegistry.from_instruments(insts),
        ExchangeCalendar.from_entries(entries),
        inst_ids,
        trading_days,
    )


def _generate_day_chunk(
    *, inst_ids: list[str], trading_days: list[date], ingested_utc: datetime
) -> pl.DataFrame:
    n_inst = len(inst_ids)
    n_days = len(trading_days)
    mins_per_day = 375
    n_rows = n_inst * n_days * mins_per_day

    base_opens = [
        int(datetime.combine(d, time(9, 15), tzinfo=IST).astimezone(UTC).timestamp() * 1_000_000)
        for d in trading_days
    ]
    day_arr = np.repeat(np.array(base_opens, dtype=np.int64), mins_per_day)
    min_arr = np.tile(np.arange(mins_per_day, dtype=np.int64) * 60_000_000, n_days)
    open_us = np.tile(day_arr + min_arr, n_inst)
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

    return pl.DataFrame(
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
            "timestamp_provenance": pl.Series(["synthetic:bench_replay"] * n_rows, dtype=pl.String),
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


def run_benchmark() -> dict[str, object]:
    num_instruments = 50
    num_days = 54  # 50 * 54 * 375 = 1,012,500 rows
    reg, cal, inst_ids, trading_days = _build_universe_and_calendar(
        num_instruments=num_instruments, num_days=num_days
    )
    ingested_utc = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)

    with tempfile.TemporaryDirectory(prefix="qe_bench_replay_") as tmp:
        wh_root = Path(tmp) / "wh"
        wh = HistoricalWarehouse(
            WarehouseConfig(
                warehouse_root=wh_root,
                catalog_path=wh_root / "catalog.sqlite",
                instrument_buckets=16,
            )
        )
        ds = DatasetIdentity(
            dataset_id="bench_replay_m1",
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

        replay_cfg = BacktestConfig(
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
        )
        strat = BarCountProbeStrategy(
            strategy_id="test_bar_count_probe_v1",
            target_instrument_id=inst_ids[0],
            timeframe=Timeframe.M1,
            emit_every_n_bars=500,
            record_observations=False,
            lookback_window_check=20,
        )

        rss_before = _peak_rss_mib()
        tracemalloc.start()
        t0 = pytime.perf_counter()
        res = run_backtest_replay(
            warehouse=wh,
            config=replay_cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            persist_run=False,
        )
        replay_elapsed = pytime.perf_counter() - t0
        _, py_peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        rss_after = _peak_rss_mib()

        # Verify deterministic reproducibility on a 2nd run
        strat2 = BarCountProbeStrategy(
            strategy_id="test_bar_count_probe_v1",
            target_instrument_id=inst_ids[0],
            timeframe=Timeframe.M1,
            emit_every_n_bars=500,
            record_observations=False,
            lookback_window_check=20,
        )
        res2 = run_backtest_replay(
            warehouse=wh,
            config=replay_cfg,
            strategy=strat2,
            registry=reg,
            calendar=cal,
            persist_run=False,
        )

        total_candles = res.diagnostics.observations_dispatched
        return {
            "hardware": {
                "platform": platform.platform(),
                "machine": platform.machine(),
                "python": platform.python_version(),
            },
            "dataset_scale": {
                "instruments": num_instruments,
                "trading_days": num_days,
                "candles_dispatched": total_candles,
                "decision_ticks": res.diagnostics.total_decision_ticks,
                "warmup_ticks": res.diagnostics.warmup_batches,
                "active_ticks": res.diagnostics.active_batches,
                "signals_emitted": res.diagnostics.signals_emitted,
            },
            "performance": {
                "replay_batch_size": replay_cfg.replay_batch_size,
                "max_history_window": replay_cfg.max_history_window,
                "peak_history_buffer_items": res.diagnostics.peak_history_buffer_items,
                "total_replay_runtime_s": round(replay_elapsed, 3),
                "candles_per_second": round(total_candles / replay_elapsed, 1),
                "python_tracemalloc_peak_mib": round(py_peak_bytes / (1024 * 1024), 2),
                "process_rss_before_replay_mib": round(rss_before, 2),
                "process_rss_after_replay_mib": round(rss_after, 2),
            },
            "reproducibility": {
                "run_id_1": res.identity.run_id,
                "run_id_2": res2.identity.run_id,
                "fingerprint_1": res.identity.result_fingerprint_sha256,
                "fingerprint_2": res2.identity.result_fingerprint_sha256,
                "fingerprints_identical": (
                    res.identity.result_fingerprint_sha256
                    == res2.identity.result_fingerprint_sha256
                ),
            },
            "limitations": [
                (
                    "process_rss captures OS lifetime high-water mark (ru_maxrss), including "
                    "preceding 1M-row Polars generation and Parquet ingestion."
                ),
                (
                    "tracemalloc captures Python heap allocations during replay, excluding native "
                    "DuckDB/PyArrow C++ sort/stream arenas (capped via SET memory_limit = '512MB')."
                ),
                (
                    "Probe strategy sets record_observations=False and bounded deque "
                    "(max_history_window=500); stateful strategies accumulating long histories "
                    "scale linearly with window length."
                ),
            ],
        }


if __name__ == "__main__":
    print(json.dumps(run_benchmark(), indent=2))
