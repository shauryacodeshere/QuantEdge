"""Bounded recovery benchmark over a sealed synthetic warehouse."""

import json
import resource
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.integration.test_governed_warehouse import MINUTE, OPEN
from tests.integration.test_warehouse_recovery import (
    BROKER,
    capture_reference,
    emergency,
    pause_after_checkpoint,
    warehouse_fixture,
)

from quantedge.research.warehouse_recovery import WarehouseDurability

SESSIONS = 6


def run(path: Path) -> dict[str, object]:
    fixture = warehouse_fixture(path / "warehouse", sessions=SESSIONS)
    started = perf_counter()
    args = {"emergency_commands": (emergency(),)}
    expected, snapshots = capture_reference(fixture, path / "uninterrupted.sqlite", **args)
    uninterrupted = perf_counter() - started

    cutoff = OPEN + 6 * MINUTE
    journal = path / "recovered.sqlite"
    pause_after_checkpoint(fixture, journal, cutoff, **args)
    start = perf_counter()
    actual = fixture.run(durability=WarehouseDurability(journal, BROKER, snapshots[cutoff]), **args)
    resumed = perf_counter() - start
    if actual != expected:
        raise RuntimeError("Resumed warehouse evidence differs from uninterrupted execution.")
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "synthetic_sessions": SESSIONS,
        "candles_dispatched": actual.coverage.observations_dispatched,
        "decision_cutoffs": actual.replay.batches,
        "checkpoint_at_utc": cutoff.isoformat(),
        "uninterrupted_seconds": uninterrupted,
        "recovery_and_continuation_seconds": resumed,
        "primary_journal_bytes": journal.stat().st_size,
        "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
        "fill_count": len(actual.replay.execution.fills),
        "charges_inr": str(actual.replay.final_equity.cumulative_transaction_costs),
        "equity_inr": str(actual.replay.final_equity.total_equity),
        "replay_sha256": actual.replay_sha256,
        "execution_sha256": actual.execution_sha256,
        "accounting_sha256": actual.accounting_sha256,
        "result_sha256": actual.result_sha256,
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="qe-5d6c-benchmark-") as directory:
        print(json.dumps(run(Path(directory)), indent=2))
