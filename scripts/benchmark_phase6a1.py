"""Benchmark bounded synthetic health evaluations and optionally emit a CLI fixture."""

import argparse
import json
import resource
import sys
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.unit.test_operational_health import fixture

from quantedge.monitoring.health import ProbeObservation, evaluate_health

SAMPLES_PER_PROBE = 120
EVALUATIONS = 300


def run(root: Path, fixture_path: Path | None) -> dict[str, object]:
    request = fixture(root)
    rows = tuple(
        row.model_copy(
            update={
                "sequence": SAMPLES_PER_PROBE - lag,
                "event_at_utc": row.event_at_utc - timedelta(seconds=lag),
                "observed_at_utc": row.observed_at_utc - timedelta(seconds=lag),
            }
        )
        for row in request.observations
        if isinstance(row, ProbeObservation)
        for lag in range(SAMPLES_PER_PROBE)
    ) + tuple(row for row in request.observations if not isinstance(row, ProbeObservation))
    request = request.model_copy(update={"observations": rows})
    if fixture_path is not None:
        with fixture_path.open("x", encoding="utf-8") as stream:
            stream.write(request.model_dump_json(indent=2) + "\n")
    expected = evaluate_health(request)
    start = perf_counter()
    for _ in range(EVALUATIONS):
        if evaluate_health(request) != expected:
            raise RuntimeError("Non-deterministic health evaluation.")
    elapsed = perf_counter() - start
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "observations_per_evaluation": len(rows),
        "evaluations": EVALUATIONS,
        "elapsed_seconds": elapsed,
        "evaluations_per_second": EVALUATIONS / elapsed,
        "observations_per_second": EVALUATIONS * len(rows) / elapsed,
        "peak_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
        "state": expected.state.value,
        "fingerprint_sha256": expected.fingerprint_sha256,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-fixture", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="qe-6a1-benchmark-") as directory:
        print(json.dumps(run(Path(directory), args.write_fixture), indent=2))
