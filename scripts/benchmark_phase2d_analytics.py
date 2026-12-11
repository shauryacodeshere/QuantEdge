"""Offline analytics-only benchmark. Run as python -m scripts.benchmark_phase2d_analytics."""

import argparse
import hashlib
import json
import resource
import sys
import tempfile
import tracemalloc
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter

from quantedge.analytics.contracts import AnalyticsConfig, BenchmarkInput, BenchmarkPoint, digest
from quantedge.analytics.engine import _evaluate_verified_history, evaluate
from quantedge.analytics.metrics import Drawdowns
from quantedge.analytics.report_store import ReportStore
from quantedge.backtesting.contracts import BacktestReplayResult
from quantedge.backtesting.run_store import BacktestRunStore
from quantedge.market_data import IST
from quantedge.portfolio import PortfolioEquitySnapshot, iter_equity_history_parquet
from quantedge.portfolio.equity_history import (
    EquityHistoryStreamWriter,
    canonical_equity_snapshot_bytes,
)


def scale(count: int) -> dict[str, object]:
    """Measure one million observed equity updates without constructing a fictitious backtest."""
    first = datetime(2020, 1, 1, tzinfo=UTC)
    analyzer = Drawdowns(first, Decimal(10000), False)
    zero = Decimal("0.00")
    equity = Decimal("10000.00")
    template = PortfolioEquitySnapshot(
        portfolio_id="synthetic_scale_fixture",
        snapshot_time_utc=first,
        cash_balance=zero,
        reserved_cash=zero,
        unsettled_cash=zero,
        available_cash=zero,
        positions_market_value=equity,
        total_equity=equity,
        gross_realized_pnl=zero,
        net_realized_pnl=zero,
        gross_unrealized_pnl=zero,
        net_unrealized_pnl=zero,
        cumulative_transaction_costs=zero,
        gross_exposure=equity,
        exposure_pct=Decimal("1.0000"),
        open_positions_count=1,
        valuation_complete=True,
    )
    content = hashlib.sha256()
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "scale.parquet"
        writer = EquityHistoryStreamWriter()
        try:
            for i in range(count):
                change = zero + (i % 500 - i % 93)
                row = template.model_copy(
                    update={
                        "snapshot_time_utc": first + timedelta(minutes=i),
                        "positions_market_value": equity + change,
                        "total_equity": equity + change,
                        "gross_exposure": equity + change,
                        "gross_unrealized_pnl": change,
                        "net_unrealized_pnl": change,
                    }
                )
                writer.append(row)
                content.update(canonical_equity_snapshot_bytes(row))
            ref = writer.export_parquet(path, content_sha256=content.hexdigest())
        finally:
            writer.close()
        started = perf_counter()
        seen = 0
        for row in iter_equity_history_parquet(
            path,
            expected_file_sha256=ref.sha256_checksum,
            expected_content_sha256=ref.content_sha256,
            expected_row_count=count,
        ):
            if row.total_equity is None:
                raise ValueError("Incomplete scale fixture")
            analyzer.update(row.snapshot_time_utc, row.total_equity)
            seen += 1
        return {
            "scope": "isolated verified synthetic Parquet stream and observed drawdown",
            "observations": seen,
            "seconds": perf_counter() - started,
            "artifact_bytes": path.stat().st_size,
            "drawdown": analyzer.report().model_dump(mode="json"),
        }


def synthetic_index(run: BacktestReplayResult) -> BenchmarkInput:
    """Generate an offline price-return fixture on the replay's persisted session endpoints."""
    times = sorted({run.config.start_time_utc, *(end for _, end in run.session_bounds or ())})
    points = tuple(
        BenchmarkPoint(
            session=t.astimezone(IST).date(),
            timestamp=t,
            available_at=t,
            level=Decimal(10000 + i * 11 + (i % 5) * 17),
        )
        for i, t in enumerate(times)
    )
    return BenchmarkInput(
        identifier="SYNTHETIC-INDEX",
        source="deterministic_fixture",
        dataset_version="1",
        convention="price_return",
        points=points,
        points_sha256=digest([p.model_dump(mode="json") for p in points]),
    )


def benchmark(root: Path, run_id: str, scaled_rows: int) -> dict[str, object]:
    store = BacktestRunStore(root)
    run = store.load_run(run_id)
    index = synthetic_index(run)
    cfg = AnalyticsConfig()
    load_time = 0.0

    def timed_history() -> Iterator[PortfolioEquitySnapshot]:
        nonlocal load_time
        stream = store.iter_verified_equity_history(run)
        while True:
            started = perf_counter()
            row = next(stream, None)
            load_time += perf_counter() - started
            if row is None:
                break
            yield row

    tracemalloc.start()
    start = perf_counter()
    run = store.load_run(run_id)
    loaded = perf_counter()
    report = _evaluate_verified_history(run, timed_history(), cfg, index)
    computed = perf_counter()
    with tempfile.TemporaryDirectory() as folder:
        output = ReportStore(Path(folder))
        report_id = output.save(report)
        end = perf_counter()
        size = output.path(report_id).stat().st_size
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        restored = output.load(report_id)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    repeat = evaluate(root, run_id, cfg, index)
    if report != restored or repeat != report:
        raise ValueError("Analytics benchmark fingerprint mismatch.")
    sections = (
        "returns",
        "risk",
        "drawdown",
        "session_drawdown",
        "trades",
        "costs",
        "benchmark",
        "exposure",
    )
    metrics = [
        v
        for k in sections
        for v in getattr(report, k).model_dump().values()
        if isinstance(v, dict) and "status" in v
    ]
    return {
        "rows": report.diagnostics.rows,
        "sessions": report.diagnostics.sessions,
        "daily_returns": len(report.sessions),
        "benchmark_points": len(index.points),
        "orders": report.trades.orders_submitted.value,
        "fills": report.trades.fills.value,
        "episodes": report.trades.completed.value,
        "metrics_valid": sum(v["status"] == "valid" for v in metrics),
        "metrics_unavailable": sum(v["status"] != "valid" for v in metrics),
        "load_and_verify_s": loaded - start + load_time,
        "computation_s": computed - loaded - load_time,
        "persistence_s": end - computed,
        "total_profiled_s": end - start,
        "report_bytes": size,
        "peak_python_heap_bytes": peak,
        "process_peak_rss_mib": rss / (1024**2 if sys.platform == "darwin" else 1024),
        "reconciliation": report.diagnostics.reconciliation,
        "fingerprint": report.identity.logical_sha256,
        "repeat_and_reload_equal": True,
        "scale": scale(scaled_rows) if scaled_rows else None,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("warehouse", type=Path)
    parser.add_argument("run_id")
    parser.add_argument("--scaled-rows", type=int, default=1000000)
    args = parser.parse_args()
    print(
        json.dumps(benchmark(args.warehouse, args.run_id, args.scaled_rows), indent=2, default=str)
    )
