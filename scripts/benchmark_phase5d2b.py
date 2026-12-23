"""Repeat owner-selective partial exit and owner-specific recovery scenarios."""

from __future__ import annotations

import json
import resource
import sys
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pydantic import BaseModel
from scripts.benchmark_phase5d1d import verify_accounting
from tests.unit.test_governed_replay import NOW, SYMBOL, concentration, order
from tests.unit.test_owner_selective_lots import book_fixture, carried_sell, fail_second_stop, tape

from quantedge.backtesting.governed_replay import run_governed_replay
from quantedge.backtesting.orders import OrderExecutionError
from quantedge.portfolio import OrderType
from quantedge.risk import fingerprint


def run(path: Path, *, recovery: bool) -> dict[str, object]:
    fixture = book_fixture(path, hook=fail_second_stop() if recovery else None)
    sim, book, monitor, registry, refs, calendar = fixture
    if recovery:
        batches = (
            tape(0, 100, 99, 100),
            tape(1, 100, 96, 120),
            tape(2, 120, 118, 120),
            tape(3, 120, 118, 120),
            tape(4, 119, 117, 119),
        )
    else:
        batches = (
            tape(0, 100, 99, 100),
            tape(1, 100, 96, 120),
            tape(2, 120, 118, 120),
            tape(3, 120, 114, 119, volume=50),
            tape(4, 119, 118, 119),
        )
    rejected: list[str] = []
    checkpoints: list[dict[str, object]] = []

    def propose(observed):
        at = observed.decision_time_utc
        if at == NOW:
            return (order(quantity=5),)
        if at == NOW + timedelta(minutes=1):
            return (order(SYMBOL, "other", key="second-owner", at=at, quantity=10, stop="115"),)
        if at == NOW + timedelta(minutes=2):
            try:
                sim.submit_intent(carried_sell("foreign", 5, at=at), registry=registry)
            except OrderExecutionError as exc:
                rejected.append(str(exc))
            else:
                raise AssertionError("Benchmark foreign exit was admitted.")
        accounting = book.build_report(final_as_of_utc=at)
        rows = accounting.owner_positions
        mark = observed.observations[0].close_decimal()
        stops = sim.active_orders_snapshot(SYMBOL)
        planned = []
        for row in rows:
            if not row.quantity:
                planned.append((row.strategy_id, Decimal(0)))
                continue
            stop = next(
                (
                    stop
                    for stop in stops
                    if stop.strategy_id == row.strategy_id
                    and stop.order_type == OrderType.STOP_MARKET
                    and not stop.stop_triggered
                    and stop.earliest_executable_time_utc <= at
                    and stop.remaining_quantity == row.quantity
                ),
                None,
            )
            planned.append(
                (
                    row.strategy_id,
                    None
                    if stop is None or stop.stop_price is None
                    else max(Decimal(0), mark - stop.stop_price) * row.quantity,
                )
            )
        checkpoints.append(
            {
                "at": at,
                "owners": rows,
                "planned_risk": planned,
                "equity": accounting.final_equity_snapshot,
                "orders": stops,
            }
        )
        return ()

    try:
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=refs,
            loss_monitor=monitor,
            batches=batches,
            propose=propose,
            concentration=concentration,
        )
        accounting = book.build_report(final_as_of_utc=batches[-1].decision_time_utc)
        verify_accounting(result, accounting)
        return {
            "scenario": "protection_failure" if recovery else "partial_then_full_exit",
            "schema": result.schema_version,
            "fingerprints": [
                result.replay_sha256,
                fingerprint(result.execution),
                fingerprint(accounting),
            ],
            "approval": [(decision.status, decision.quantity) for decision in result.decisions],
            "rejected_cross_owner_exit": rejected,
            "owners": accounting.owner_positions,
            "checkpoints": checkpoints,
            "orders": result.execution.final_orders,
            "fills": result.execution.fills,
            "protection_failures": result.execution.protection_failures,
            "loss_state": result.final_loss,
            "equity": accounting.final_equity_snapshot,
            "peak_exposure": result.peak_held_and_pending_inr,
            "peak_planned_risk": result.peak_planned_risk_inr,
        }
    finally:
        book.close()


def main() -> None:
    runs = []
    with TemporaryDirectory(prefix="qe-5d2b-") as directory:
        for recovery in (False, True):
            timings = []
            evidence = []
            for repeat in range(2):
                started = perf_counter()
                evidence.append(
                    run(Path(directory) / f"case-{recovery}-{repeat}.sqlite", recovery=recovery)
                )
                timings.append(perf_counter() - started)
            if evidence[0] != evidence[1]:
                raise ValueError("Owner-selective benchmark evidence diverged.")
            runs.append(evidence[0] | {"seconds": timings})
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(
        json.dumps(
            {
                "benchmark_schema": "5D.2B.1",
                "peak_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
                "scenarios": runs,
            },
            default=lambda obj: (
                obj.model_dump(mode="json") if isinstance(obj, BaseModel) else str(obj)
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
