"""Named benchmark scenarios use the same evidence in tests and reporting."""

import pytest
from scripts.benchmark_phase5d1d import measure

from tests.unit.test_governed_replay import StressScenario


@pytest.mark.parametrize(
    ("scenario", "batches", "latency", "first_open", "first_available", "replay_sha256"),
    [
        (
            StressScenario.SPARSE,
            4,
            60,
            20_640,
            20_700,
            "49bb4431fd0ecd6de418a3ce6e62cb5dba93168770306b39f113d3cebde541f0",
        ),
        (
            StressScenario.INTERMEDIATE,
            254,
            60,
            60,
            120,
            "d8b86f44035c51eaf1663e63a8a7f0dc8ba8bb8f982ebf49766f0d4d83d83291",
        ),
        (
            StressScenario.DELAYED,
            254,
            120,
            120,
            240,
            "e9c9943d1a8a3fbc3de3d7e02749f8fca84d3075424b4821b19d72f1e4d1c461",
        ),
        (
            None,
            6,
            180,
            180,
            240,
            "4d74db7804435afa4862fa6851ff70d6af3bba7f582e64094d86eaec92f8adfc",
        ),
    ],
)
def test_named_benchmarks_have_repeatable_timing_and_outcomes(
    tmp_path, scenario, batches, latency, first_open, first_available, replay_sha256
):
    evidence = measure(tmp_path, scenario)
    assert evidence["batches"] == batches
    assert evidence["fingerprints"][0] == evidence["fingerprints"][1]
    assert evidence["fingerprints"][0]["replay"] == replay_sha256
    entry, *peers = evidence["timelines"]
    assert entry["seconds_without_eligible_protection"] == latency
    assert entry["seconds_to_first_observed_eligible_open"] == first_open
    assert entry["seconds_to_observation_availability"] == first_available
    if scenario is None:
        assert not peers and entry["stop"] is None
        assert entry["recovery"]["actual_fill"] == entry["recovery"]["first_observed_eligible_open"]
        assert entry["protection_failure"]["recovery_filled_quantity"] == 5
        entry_order, recovery_order = evidence["orders"]
        assert entry_order["strategy"] == recovery_order["strategy"] == "fixture"
        assert recovery_order["side"] == "SELL" and recovery_order["filled"] == 5
        assert evidence["halt_transitions"][-1] == ("emergency_halt", "loss_system_halt")
    else:
        (peer,) = peers
        assert peer["entry_quantity"] == 10 and peer["stop"]["actual_fill"] is None
        assert entry["stop"]["first_observed_eligible_open"] < entry["stop"]["actual_fill"]
        assert evidence["halt_transitions"][-1] == ("review", "loss_drawdown_review")
