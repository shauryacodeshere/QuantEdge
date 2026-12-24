"""Bounded synthetic downtime reconciliation and journal recovery benchmark."""

import json
import resource
import sys
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.unit.test_broker_reconciliation import assess, bound_settings, open_pair, snap
from tests.unit.test_execution_journal import observation, partial, settings
from tests.unit.test_governed_replay import NOW

from quantedge.backtesting.execution_journal import ExecutionJournal
from quantedge.backtesting.execution_recovery import RecoverBrokerExecution

DOWNTIME_BARS = 100


def run(root: Path) -> dict[str, object]:
    local_path = root / "local.sqlite"
    config = bound_settings()
    commands = (
        partial(),
        *(observation(NOW + timedelta(minutes=index)) for index in range(2, DOWNTIME_BARS)),
        observation(NOW + timedelta(minutes=DOWNTIME_BARS), low=93, close=94),
    )
    with closing(ExecutionJournal.initialize(root / "broker.sqlite", settings())) as remote:
        with closing(ExecutionJournal.initialize(local_path, config)) as local:
            local.append(open_pair(local, remote))
        for command in commands:
            remote.append(command)
        snapshot = snap(remote, 2, page_size=1)
        expected = remote.state()

    with closing(ExecutionJournal.recover(local_path, config)) as local:
        begin = perf_counter()
        discrepancy = assess(local, snapshot)
        reported = perf_counter()
        recovery = RecoverBrokerExecution(
            checked_at_utc=snapshot.observed_at_utc,
            snapshot=snapshot,
            batches=tuple(command.batch for command in commands),
        )
        receipt = local.append(recovery)
        committed = perf_counter()
    with closing(ExecutionJournal.recover(local_path, config)) as local:
        verified = perf_counter()
        actual = local.state()
        if (
            actual.execution != expected.execution
            or actual.equity != expected.equity
            or actual.positions != expected.positions
            or actual.reservations != expected.reservations
            or actual.charges != expected.charges
            or local.append(recovery) != receipt
        ):
            raise RuntimeError(
                "Recovered execution differs from the uninterrupted synthetic broker."
            )
    if receipt.reconciliation is None:
        raise RuntimeError("Broker reconciliation receipt is missing.")

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "synthetic_downtime_bars": len(commands),
        "snapshot_pages": snapshot.page_count,
        "broker_orders": snapshot.order_count,
        "broker_fills": snapshot.fill_count,
        "missed_fills_reported": len(discrepancy.missed_fill_ids),
        "snapshot_assessment_seconds": reported - begin,
        "verified_recovery_commit_seconds": committed - reported,
        "journal_reverification_seconds": verified - committed,
        "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
        "local_journal_bytes": local_path.stat().st_size,
        "final_equity_inr": str(actual.equity.total_equity),
        "verified_report_sha256": receipt.reconciliation.fingerprint_sha256,
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="qe-5d6b-benchmark-") as directory:
        print(json.dumps(run(Path(directory)), indent=2))
