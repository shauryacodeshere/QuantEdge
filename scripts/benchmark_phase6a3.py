"""Compare durable governed warehouse replay with and without operational safeguards."""

import json
import resource
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.integration.test_warehouse_operations import operational_options
from tests.integration.test_warehouse_recovery import BROKER, capture_reference, warehouse_fixture

from quantedge.monitoring.alerts import AlertStore
from quantedge.research.warehouse_recovery import WarehouseDurability


def run(root: Path) -> dict[str, object]:
    fixture = warehouse_fixture(root / "warehouse", sessions=4)
    baseline_path = root / "baseline.sqlite"
    guarded_path = root / "guarded.sqlite"
    started = perf_counter()
    baseline, snapshots = capture_reference(fixture, baseline_path)
    baseline_s = perf_counter() - started
    options = operational_options(root / "alerts.sqlite", snapshots)
    started = perf_counter()
    guarded = fixture.run(durability=WarehouseDurability(guarded_path, BROKER, operational=options))
    guarded_s = perf_counter() - started
    if (guarded.accounting_sha256, guarded.execution_sha256) != (
        baseline.accounting_sha256,
        baseline.execution_sha256,
    ):
        raise RuntimeError("Healthy operational safeguards changed the financial outcome.")
    started = perf_counter()
    status = AlertStore(options.alert_path).operational_status()
    status_s = perf_counter() - started
    return {
        "sessions": 4,
        "candles": guarded.coverage.observations_dispatched,
        "decision_cutoffs": guarded.replay.batches,
        "baseline_seconds": baseline_s,
        "guarded_seconds": guarded_s,
        "status_read_seconds": status_s,
        "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        / (2**20 if sys.platform == "darwin" else 2**10),
        "journal_bytes": guarded_path.stat().st_size,
        "baseline_journal_bytes": baseline_path.stat().st_size,
        "alert_bytes": options.alert_path.stat().st_size,
        "last_projection_sequence": status["last_projected_journal_sequence"],
        "fills": len(guarded.replay.execution.fills),
        "equity_inr": str(guarded.replay.final_equity.total_equity),
        "charges_inr": str(guarded.replay.final_equity.cumulative_transaction_costs),
        "execution_sha256": guarded.execution_sha256,
        "accounting_sha256": guarded.accounting_sha256,
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="qe-6a3-") as path:
        print(json.dumps(run(Path(path)), indent=2))
