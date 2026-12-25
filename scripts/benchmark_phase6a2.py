"""Bounded synthetic SQLite incident and notification lifecycle benchmark."""

import json
import resource
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.unit.test_operational_alerts import inspection, moment
from tests.unit.test_operational_health import fixture

from quantedge.monitoring.alerts import (
    AlertAction,
    AlertPolicy,
    AlertStore,
    SyntheticNotificationSink,
)
from quantedge.monitoring.health import ProbeStatus

EPISODES = 30
REPEATS = 8


def run(root: Path) -> dict[str, object]:
    base = fixture(root)
    path = root / "alerts.sqlite"
    store = AlertStore.initialize(path, AlertPolicy(critical_cooldown_seconds=3))
    sink = SyntheticNotificationSink()
    start = perf_counter()
    for episode in range(EPISODES):
        offset = episode * (REPEATS + 2)
        store.record(inspection(base, offset, data=ProbeStatus.IMPAIRED))
        store.deliver_next(sink, at=moment(offset))
        for repeat in range(1, REPEATS + 1):
            at = offset + repeat
            store.record(inspection(base, at, data=ProbeStatus.FAILED))
            store.deliver_next(sink, at=moment(at))
        identity = store.active()[0].incident_id
        store.acknowledge(identity, at=moment(offset + REPEATS))
        store.resolve(identity, inspection(base, offset + REPEATS + 1))
    elapsed = perf_counter() - start
    start = perf_counter()
    restored = AlertStore(path)
    history = restored.history(limit=1000)
    reopened_seconds = perf_counter() - start
    if restored.active() or sum(row.action == AlertAction.RESOLVED for row in history) != EPISODES:
        raise RuntimeError("Persistent incident lifecycle did not reconcile.")
    return {
        "episodes": EPISODES,
        "health_evaluations": EPISODES * (REPEATS + 2),
        "events": len(history),
        "synthetic_deliveries": len(sink.delivered),
        "elapsed_seconds": elapsed,
        "history_read_seconds": reopened_seconds,
        "database_bytes": path.stat().st_size,
        "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        / (2**20 if sys.platform == "darwin" else 2**10),
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="qe-6a2-benchmark-") as directory:
        print(json.dumps(run(Path(directory)), indent=2))
