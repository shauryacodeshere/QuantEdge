"""Measure the three baseline strategies with integrated replay and analytics."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from scripts.benchmark_backtest_replay import _peak_rss_mib
from tests.integration.phase3d_fixture import fixture, scenarios

from quantedge.analytics import AnalyticsConfig, evaluate
from quantedge.backtesting import run_backtest_replay


def main():
    started = perf_counter()
    results = []
    with TemporaryDirectory(prefix="qe-phase3d-") as temporary:
        for i, (strategy, bars) in enumerate(scenarios()):
            root = Path(temporary) / f"strategy_{i}"
            warehouse, registry, calendar, config = fixture(
                root, strategy, bars, instruments=12, sessions=20
            )
            t = perf_counter()
            run = run_backtest_replay(
                warehouse=warehouse,
                config=config,
                strategy=strategy,
                registry=registry,
                calendar=calendar,
                persist_run=True,
            )
            replay_seconds = perf_counter() - t
            t = perf_counter()
            report = evaluate(root, run.identity.run_id, AnalyticsConfig())
            analytics_seconds = perf_counter() - t
            results.append(
                {
                    "strategy": strategy.strategy_id,
                    "candles": run.diagnostics.observations_dispatched,
                    "trades": report.trades.completed.value,
                    "fills": report.trades.fills.value,
                    "gross_pnl_inr": report.returns.gross_trading_pnl.value,
                    "net_pnl_inr": report.returns.net_pnl.value,
                    "charges_inr": report.costs.transaction_costs.value,
                    "drawdown_inr": report.drawdown.maximum_inr.value,
                    "drawdown_fraction": report.drawdown.maximum_fraction.value,
                    "result_sha256": run.identity.result_fingerprint_sha256,
                    "accounting_sha256": run.accounting_fingerprint_sha256,
                    "execution_sha256": run.execution_fingerprint_sha256,
                    "analytics_sha256": report.identity.logical_sha256,
                    "replay_seconds": replay_seconds,
                    "analytics_seconds": analytics_seconds,
                }
            )
    elapsed = perf_counter() - started
    print(
        json.dumps(
            {
                "workloads": results,
                "combined_seconds": elapsed,
                "peak_rss_mib": _peak_rss_mib(),
            },
            indent=2,
            default=str,
        )
    )


if __name__ == "__main__":
    main()
