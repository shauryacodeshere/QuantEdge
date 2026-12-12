"""Repeat the integrated comparison at a compact scale on the same sealed snapshot."""

from scripts.benchmark_phase3d3b_checkpoint import checkpoint


def test_checkpoint_reconciles_and_repeats_all_seven_strategies(tmp_path):
    comparison = checkpoint(tmp_path, instruments=6, sessions=14, repeat=True)
    assert comparison["repeat_verified"]
    runs = comparison["runs"]
    assert len(runs) == 7
    assert len({run["strategy"] for run in runs}) == 7
    assert {run["analytics"]["source"]["dataset_sha256"] for run in runs} == {
        comparison["dataset_snapshot_digest"]
    }
    for run in runs:
        diagnostics = run["analytics"]["diagnostics"]
        assert diagnostics["reconciliation"] == "passed"
        assert diagnostics["aligned_intervals"] == 13
        assert "limited_risk_sample" in diagnostics["warnings"]
    assert all(run["execution"]["total_fills"] > 0 for run in runs[:6])
    assert all(run["protection"]["entry_fills"] > 0 for run in runs[:5])
    assert all(run["protection"] is None for run in runs[5:])
    cash = runs[-1]["analytics"]
    assert cash["returns"]["total_return"]["value"] in ("0", "0.00")
    assert cash["risk"]["sharpe"]["value"] is None
    assert cash["trades"]["expectancy"]["value"] is None
