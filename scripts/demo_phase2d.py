"""Create and evaluate a new three-session synthetic warehouse, entirely offline."""

import argparse
import json
from datetime import UTC, datetime, time
from pathlib import Path

import polars as pl
from scripts.benchmark_backtest_replay import _build_universe_and_calendar, _generate_day_chunk
from scripts.benchmark_phase2d_analytics import synthetic_index

from quantedge.analytics import AnalyticsConfig, ReportStore, evaluate
from quantedge.backtesting import (
    BacktestConfig,
    ResearchRunMode,
    SimulationExecutionPolicy,
    SizedSyntheticIntentProposer,
    run_backtest_replay,
)
from quantedge.market_data import IST, AdjustmentStatus, Timeframe
from quantedge.portfolio import AccountingPolicy, build_synthetic_nse_equity_fee_schedule
from quantedge.storage import DatasetIdentity, HistoricalWarehouse, WarehouseConfig, WarehouseLayer
from quantedge.strategies import BarCountProbeStrategy


def demo(root: Path) -> dict[str, str]:
    root.mkdir(parents=True, exist_ok=False)
    wh = HistoricalWarehouse(
        WarehouseConfig(warehouse_root=root, catalog_path=root / "catalog.sqlite")
    )
    reg, cal, ids, days = _build_universe_and_calendar(num_instruments=1, num_days=3)
    ds = DatasetIdentity(
        dataset_id="phase2d_demo",
        dataset_version="v1",
        source="synthetic",
        layer=WarehouseLayer.SILVER,
        adjustment_status=AdjustmentStatus.RAW,
    )
    frame = _generate_day_chunk(
        inst_ids=ids, trading_days=days, ingested_utc=datetime(2026, 3, 1, tzinfo=UTC)
    ).with_columns(pl.lit("RAW").alias("adjustment_status"))
    wh.write_silver_candles(frame, dataset=ds)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version=ds.dataset_version)
    probe = BarCountProbeStrategy(
        target_instrument_id=ids[0], emit_every_n_bars=40, record_observations=False
    )
    config = BacktestConfig(
        strategy_id=probe.strategy_id,
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=tuple(ids),
        timeframes=(Timeframe.M1,),
        start_time_utc=datetime.combine(days[0], time(9, 15), IST).astimezone(UTC),
        end_time_utc=datetime.combine(days[-1], time(15, 30), IST).astimezone(UTC),
        allow_synthetic_data=True,
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(max_retained_equity_snapshots=5),
        fee_schedules=(build_synthetic_nse_equity_fee_schedule(),),
    )
    run = run_backtest_replay(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        config=config,
        strategy=probe,
        order_proposer=SizedSyntheticIntentProposer(registry=reg),
        persist_run=True,
    )
    benchmark = synthetic_index(run)
    (root / "benchmark.json").write_text(benchmark.model_dump_json(indent=2), encoding="utf-8")
    report = evaluate(root, run.identity.run_id, AnalyticsConfig(), benchmark)
    return {
        "warehouse_root": str(root),
        "run_id": run.identity.run_id,
        "report_id": ReportStore(root).save(report),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("new_warehouse", type=Path)
    print(json.dumps(demo(parser.parse_args().new_warehouse)))
