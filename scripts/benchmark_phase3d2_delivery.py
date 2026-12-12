"""Run the swing plugins and passive baselines on one comparable synthetic dataset."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from scripts.benchmark_backtest_replay import _peak_rss_mib
from tests.integration.phase3d2_fixture import BENCHMARK, market, paths, strategies

from quantedge.analytics import AnalyticsConfig, evaluate


def main() -> None:
    started = perf_counter()
    output = []
    with TemporaryDirectory(prefix="qe-phase3d2-") as directory:
        root = Path(directory)
        daily_paths = paths(count=12, days=36)
        instruments = tuple(name for name in sorted(daily_paths) if name != BENCHMARK)
        fixture = market(root, daily_paths, minute_count=12)
        fixture_seconds = perf_counter() - started
        for strategy in strategies(instruments):
            start = perf_counter()
            run = fixture.run(strategy, persist=True)
            replay_seconds = perf_counter() - start
            start = perf_counter()
            analytics = evaluate(root, run.identity.run_id, AnalyticsConfig())
            analytics_seconds = perf_counter() - start
            accounting = run.accounting_report
            terminal = accounting.final_equity_snapshot
            output.append(
                {
                    "strategy": strategy.strategy_id,
                    "candles": run.diagnostics.observations_dispatched,
                    "initial_capital_inr": accounting.initial_capital,
                    "terminal_equity_inr": terminal.total_equity,
                    "gross_pnl_inr": analytics.returns.gross_trading_pnl.value,
                    "net_pnl_inr": analytics.returns.net_pnl.value,
                    "gross_return_fraction": analytics.returns.gross_trading_pnl.value
                    / accounting.initial_capital,
                    "net_return_fraction": analytics.returns.total_return.value,
                    "transaction_charges_inr": analytics.costs.transaction_costs.value,
                    "maximum_drawdown_inr": analytics.drawdown.maximum_inr.value,
                    "maximum_drawdown_fraction": analytics.drawdown.maximum_fraction.value,
                    "completed_trades": analytics.trades.completed.value,
                    "open_episodes": analytics.trades.open_episodes.value,
                    "fills": analytics.trades.fills.value,
                    "terminal_exposure_inr": terminal.gross_exposure,
                    "terminal_exposure_fraction": terminal.exposure_pct,
                    "terminal_unsettled_inr": accounting.final_unsettled_cash,
                    "reconciliation": analytics.diagnostics.reconciliation,
                    "result_sha256": run.identity.result_fingerprint_sha256,
                    "execution_sha256": run.execution_fingerprint_sha256,
                    "accounting_sha256": run.accounting_fingerprint_sha256,
                    "analytics_sha256": analytics.identity.logical_sha256,
                    "replay_seconds": replay_seconds,
                    "analytics_seconds": analytics_seconds,
                }
            )
    print(
        json.dumps(
            {
                "workloads": output,
                "instruments": len(instruments),
                "analytical_indices": 1,
                "sessions": 36,
                "fixture_seconds": fixture_seconds,
                "combined_seconds": perf_counter() - started,
                "peak_rss_mib": _peak_rss_mib(),
            },
            indent=2,
            default=str,
        )
    )


if __name__ == "__main__":
    main()
