"""Measure synthetic checkpoint creation and compare recovery in fresh processes."""

import json
import multiprocessing
import resource
import sys
from contextlib import closing
from datetime import timedelta
from multiprocessing.connection import Connection
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.unit.test_execution_journal import observation, partial, settings, start
from tests.unit.test_governed_replay import NOW

from quantedge.backtesting.execution_journal import ExecutionJournal
from quantedge.backtesting.fingerprints import digest, execution_digest

EVENT_COUNTS = (30, 120, 300)
SUFFIX = 8


def _run_recovery(path: Path, use_checkpoint: bool, result: Connection) -> None:
    config = settings()
    before = perf_counter()
    with closing(
        ExecutionJournal.recover(path, config, verify_full_chain=not use_checkpoint)
    ) as journal:
        state = journal.state()
        recovery_seconds = perf_counter() - before
        accounting = journal._projection.book.build_report(
            final_as_of_utc=state.equity.snapshot_time_utc,
        )
        if sum(order.reserved_shares for order in state.reservations) != 5:
            raise RuntimeError("Expected five shares reserved for protection.")
        fingerprint = digest(
            [
                accounting.model_dump(mode="json"),
                execution_digest(state.execution, config.execution.policy_digest()),
                state.loss.model_dump(mode="json"),
                [row.model_dump(mode="json") for row in state.reservations],
            ]
        )
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        result.send(
            {
                "seconds": recovery_seconds,
                "peak_rss_mib": peak / (2**20 if sys.platform == "darwin" else 2**10),
                "fingerprint": fingerprint,
                "equity_inr": str(state.equity.total_equity),
            }
        )
    result.close()


def _measure(path: Path, *, use_checkpoint: bool) -> dict[str, object]:
    ctx = multiprocessing.get_context("spawn")
    receiver, sender = ctx.Pipe(duplex=False)
    with receiver, sender:
        worker = ctx.Process(target=_run_recovery, args=(path, use_checkpoint, sender))
        worker.start()
        sender.close()
        try:
            if not receiver.poll(30):
                raise RuntimeError("Recovery worker timed out.")
            measured = receiver.recv()
            worker.join(5)
            if worker.exitcode != 0:
                raise RuntimeError("Recovery worker failed.")
        finally:
            if worker.is_alive():
                worker.kill()
                worker.join()
            worker.close()
    return measured


def run(directory: Path) -> list[dict[str, object]]:
    measurements = []
    for count in EVENT_COUNTS:
        path = directory / f"journal-{count}.sqlite"
        with closing(ExecutionJournal.initialize(path, settings())) as journal:
            start(journal)
            journal.append(partial())
            for sequence in range(4, count + 1):
                journal.append(observation(NOW + timedelta(minutes=sequence - 2)))
                if sequence == count - SUFFIX:
                    before = perf_counter()
                    checkpoint = journal.checkpoint()
                    creation_seconds = perf_counter() - before
        full = _measure(path, use_checkpoint=False)
        checked = _measure(path, use_checkpoint=True)
        if full["fingerprint"] != checked["fingerprint"]:
            raise RuntimeError("Checkpoint and full-history recovery disagree.")
        measurements.append(
            {
                "committed_events": count,
                "checkpoint_sequence": checkpoint.sequence,
                "checkpoint_payload_bytes": checkpoint.size_bytes,
                "checkpoint_creation_seconds": creation_seconds,
                "journal_bytes": path.stat().st_size,
                "full_recovery": full,
                "checkpoint_recovery": checked,
            }
        )
    return measurements


if __name__ == "__main__":
    with TemporaryDirectory(prefix="qe-5d6d-benchmark-") as root:
        print(json.dumps(run(Path(root)), indent=2))
