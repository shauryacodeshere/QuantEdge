"""Bounded synthetic journal append and recovery benchmark."""

import json
import resource
import sqlite3
import sys
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.unit.test_execution_journal import admission, observation, partial, settings
from tests.unit.test_governed_replay import NOW

from quantedge.backtesting.execution_journal import ExecutionJournal
from quantedge.backtesting.fingerprints import execution_digest

OBSERVATIONS = 250


def run(directory: Path) -> dict[str, object]:
    path = directory / "benchmark.sqlite"
    config = settings()
    marked_at = NOW + timedelta(minutes=OBSERVATIONS - 1)
    final_observation = observation(marked_at, low=93, close=94)
    started = perf_counter()
    with closing(ExecutionJournal.initialize(path, config)) as journal:
        journal.append(observation(NOW))
        journal.append(admission())
        journal.append(partial())
        for index in range(2, OBSERVATIONS - 1):
            journal.append(observation(NOW + timedelta(minutes=index)))
        before = journal.state()
    persisted = perf_counter()
    with closing(ExecutionJournal.recover(path, config)) as journal:
        after = journal.state()
        restored = perf_counter()
        if before != after or sum(row.reserved_shares for row in after.reservations) != 5:
            raise RuntimeError("Recovered benchmark state differs from the committed state.")
        exit_receipt = journal.append(final_observation)
        terminal = journal.state()

    with closing(ExecutionJournal.recover(path, config)) as journal:
        if journal.state() != terminal or journal.append(final_observation) != exit_receipt:
            raise RuntimeError("Recovered benchmark exit is not idempotent.")
    if len(terminal.execution.fills) != 2 or terminal.equity.total_equity is None:
        raise RuntimeError("Expected entry and protective exit in the synthetic benchmark.")
    with closing(sqlite3.connect(path)) as db:
        count = db.execute("SELECT COUNT(*) FROM execution_events").fetchone()[0]
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "observations": OBSERVATIONS,
        "events_recovered_with_open_inventory": count - 1,
        "events_after_exit": count,
        "persist_seconds": persisted - started,
        "recover_and_verify_seconds": restored - persisted,
        "recover_events_per_second": (count - 1) / (restored - persisted),
        "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
        "journal_bytes": path.stat().st_size,
        "recovered_stop_shares": 5,
        "fill_count_after_exit": len(terminal.execution.fills),
        "final_equity_inr": str(terminal.equity.total_equity),
        "execution_sha256": execution_digest(terminal.execution, config.execution.policy_digest()),
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="qe-5d6a-benchmark-") as root:
        print(json.dumps(run(Path(root)), indent=2))
