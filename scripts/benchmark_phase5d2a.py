"""Repeat local synthetic causal-session and protection benchmark scenarios."""

from __future__ import annotations

import json
import resource
import sys
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from scripts.benchmark_phase5d1d import protection_timelines, verify_accounting
from tests.unit.test_causal_session_governance import causal_fixture, delay
from tests.unit.test_governed_replay import (
    CLOSE,
    NOW,
    PEER,
    SYMBOL,
    StressScenario,
    concentration,
    order,
    stress_observations,
)

from quantedge.backtesting.governed_replay import run_governed_replay
from quantedge.risk import fingerprint


class Scenario(StrEnum):
    ON_TIME_CLOSE = "on_time_close"
    DELAYED_CLOSE = "delayed_close_1s"
    EXPIRED_CLOSE = "expired_close_6s"
    DENSE_ZERO = "dense_zero_processing"
    DENSE_POSITIVE = "dense_positive_processing_1s"
    SPARSE = "sparse_protection"


def scenario_batches(scenario: Scenario):
    dense = stress_observations(StressScenario.INTERMEDIATE)
    if scenario == Scenario.SPARSE:
        return stress_observations(StressScenario.SPARSE)
    if scenario == Scenario.DENSE_ZERO:
        return dense
    if scenario == Scenario.DENSE_POSITIVE:
        return (dense[0], delay(dense[1], process=1), *dense[2:])
    lag = {Scenario.ON_TIME_CLOSE: 0, Scenario.DELAYED_CLOSE: 1, Scenario.EXPIRED_CLOSE: 6}[
        scenario
    ]
    return (*dense[:3], delay(dense[-2], seconds=lag), dense[-1])


def run(path: Path, scenario: Scenario) -> dict[str, object]:
    sim, book, monitor, registry, instruments, calendar = causal_fixture(path)
    batches = scenario_batches(scenario)

    def propose(observed):
        if observed.decision_time_utc == NOW:
            return order(), order(PEER, "other", key="peer", quantity=20)
        if observed is batches[-1]:
            return (
                order(
                    SYMBOL, key="next-session", at=observed.decision_time_utc, quantity=5, stop="45"
                ),
            )
        return ()

    try:
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=instruments,
            loss_monitor=monitor,
            batches=batches,
            propose=propose,
            concentration=concentration,
        )
        accounting = book.build_report(final_as_of_utc=batches[-1].decision_time_utc)
        verify_accounting(result, accounting)
        report = result.execution
        observations = tuple(row for batch in batches for row in batch.observations)
        close = batches[-2]
        return {
            "scenario": scenario,
            "schema": result.schema_version,
            "grace_seconds": monitor.limits.closing_grace_seconds,
            "batches": result.batches,
            "scheduled_close": CLOSE,
            "closing_bar_availability": close.observations[0].effective_availability_time_utc,
            "closing_processing_at": close.decision_time_utc,
            "next_session_cutoff": batches[-1].decision_time_utc,
            "admission": [
                (d.decided_at_utc, d.status, d.quantity, d.checks[-1].reason)
                for d in result.decisions
            ],
            "loss_evidence": [
                [
                    row.evaluated_at_utc,
                    row.status,
                    row.reason,
                    row.last_good.closing,
                    row.day_baseline.marked_at_utc,
                ]
                for row in result.loss_transitions
            ],
            "timelines": protection_timelines(result, observations, sim.policy.liquidity_policy),
            "protection": report.protection,
            "working_orders": [
                (row.side, row.remaining_quantity, row.status) for row in report.final_orders
            ],
            "equity": result.final_equity,
            "positions": [
                (p.instrument_id, p.quantity, p.reserved_sell_quantity)
                for p in accounting.final_positions
            ],
            "fingerprints": [result.replay_sha256, fingerprint(report), fingerprint(accounting)],
        }
    finally:
        book.close()


def main() -> None:
    with TemporaryDirectory(prefix="qe-5d2a-") as directory:
        results = []
        for scenario in Scenario:
            started = perf_counter()
            first = run(Path(directory) / f"{scenario}-1.sqlite", scenario)
            first_seconds = perf_counter() - started
            started = perf_counter()
            second = run(Path(directory) / f"{scenario}-2.sqlite", scenario)
            if first != second:
                raise ValueError(f"Benchmark evidence diverged for {scenario}.")
            results.append(first | {"seconds": [first_seconds, perf_counter() - started]})
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(
        json.dumps(
            {
                "benchmark_schema": "5D.2A.1",
                "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
                "scenarios": results,
            },
            indent=2,
            default=lambda value: (
                value.model_dump(mode="json") if hasattr(value, "model_dump") else str(value)
            ),
        )
    )


if __name__ == "__main__":
    main()
