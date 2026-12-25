"""End-to-end read-only integration tests for Phase 8A.3 API endpoints."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from quantedge.analytics import ReportStore  # noqa: E402
from quantedge.api.app import create_app  # noqa: E402
from quantedge.backtesting import BacktestRunStore, resolve_source_identity  # noqa: E402
from quantedge.backtesting.fingerprints import digest  # noqa: E402
from quantedge.core.config import AppSettings  # noqa: E402
from quantedge.reference_data import CorporateActionLedger  # noqa: E402
from quantedge.research.contracts import (  # noqa: E402
    Axis,
    Budget,
    ExperimentSpec,
    HardConstraint,
    Objective,
    SearchSpace,
)
from quantedge.research.ml_training import trainer  # noqa: E402
from quantedge.research.model_registry.contracts import Trust  # noqa: E402
from quantedge.research.model_registry.registry import Registry  # noqa: E402
from quantedge.research.runner import ReplayInputs, execute  # noqa: E402
from quantedge.research.walk_forward import (  # noqa: E402
    WalkForwardSpec,
    WindowPolicy,
    calendar_digest,
    calendar_evidence,
)
from quantedge.research.walk_registry import WalkRegistry  # noqa: E402
from quantedge.research.walk_runner import run_walk  # noqa: E402
from quantedge.strategies import EmaSwingTrendFollowing  # noqa: E402
from tests.integration.phase3d2_fixture import KNOWN, market, paths, strategies  # noqa: E402
from tests.integration.test_phase4a1b_training import config as ml_config  # noqa: E402
from tests.integration.test_phase4a1b_training import synthetic as ml_synthetic  # noqa: E402


def _tree_hashes(root: Path) -> dict[str, str]:
    hashes: dict[str, str] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file() and not p.name.endswith(("-wal", "-shm", ".lock", ".walk.lock")):
            hashes[str(p.relative_to(root))] = hashlib.sha256(p.read_bytes()).hexdigest()
    return hashes


def _build_env(tmp_path: Path):
    data_dir = tmp_path / "data"
    warehouse_root = data_dir / "warehouse"
    data = paths(days=12)
    data["EQ00"][7:] = [125, 130, 110, 140, 145]
    fixture = market(warehouse_root, data)
    strategy = strategies(("EQ00", "EQ01"))[0]
    replay = fixture.config(strategy)
    snapshot = fixture.warehouse.catalog.get_dataset_snapshot(
        replay.dataset_id, replay.dataset_version
    )
    assert snapshot is not None and snapshot.snapshot_digest is not None
    inputs = ReplayInputs(
        fixture.warehouse,
        fixture.registry,
        fixture.calendar,
        settlement=fixture.settlement,
        actions=CorporateActionLedger(),
        action_coverage=fixture.coverage,
    )
    exp_spec = ExperimentSpec(
        name="api-exp",
        algorithm="grid",
        budget=Budget(max_trials=2),
        space=SearchSpace(axes=(Axis(name="max_holding_days", kind="integer", values=(2, 4)),)),
        objectives=(Objective(metric="net_return", direction="maximize"),),
        constraints=(HardConstraint(metric="closed_trades", operator="at_least", threshold=0),),
        replay=replay,
        dataset_sha256=snapshot.snapshot_digest,
        implementation=resolve_source_identity(),
        base_parameters_sha256=digest(strategy.config.model_dump(mode="json")),
        replay_inputs_sha256="0" * 64,
    )
    exp_spec = exp_spec.model_copy(update={"replay_inputs_sha256": inputs.fingerprint(exp_spec)})
    reg_path = tmp_path / "research.sqlite"
    walk_reg = WalkRegistry(reg_path)
    list(execute(walk_reg, exp_spec, inputs, strategy.config, EmaSwingTrendFollowing))

    policy = dict(
        mode="expanding",
        train_sessions=6,
        test_sessions=2,
        step_sessions=2,
        gap_sessions=1,
        warmup_sessions=2,
        max_folds=2,
        incomplete="record",
        calendar_known_at=KNOWN,
        selection="pareto_lexicographic_parameters_v1",
        calendar_sha256=calendar_digest(calendar_evidence(exp_spec, inputs.calendar, KNOWN)),
    )
    walk_spec = WalkForwardSpec(experiment=exp_spec, windows=WindowPolicy(**policy))
    run_walk(walk_reg, walk_spec, inputs, strategy.config, EmaSwingTrendFollowing)

    # Also register one synthetic ML model (classification).
    ds_dir, ds_manifest = ml_synthetic(tmp_path / "ml_ds")
    model_dir = tmp_path / "model_registry"
    model_reg = Registry(model_dir)
    tr_path, tr_result = trainer.train(
        ds_dir, ml_config(ds_manifest, "classification"), model_reg.root / "training"
    )
    assert tr_result.selected_sha256 is not None
    trust = Trust(
        model_sha256=tr_result.selected_sha256,
        locally_generated=True,
        simulated_available_at=tr_result.partitions[1].window.end,
    )
    model_id = model_reg.register(tr_path.name, ds_dir, trust)

    settings = AppSettings(data_dir=data_dir, _env_file=None)
    app = create_app(
        settings,
        experiment_registry=reg_path,
        model_registry=model_dir,
        clock=lambda: datetime(2026, 12, 25, 12, 0, tzinfo=UTC),
    )
    client = TestClient(app, base_url="http://127.0.0.1", client=("127.0.0.1", 50000))
    return (
        client,
        warehouse_root,
        reg_path,
        model_dir,
        exp_spec.experiment_id,
        walk_spec.walk_id,
        model_id,
        tr_path,
    )


@pytest.mark.integration
def test_phase8a3_end_to_end_read_only_api_and_byte_preservation(tmp_path) -> None:
    client, wh_root, reg_path, model_dir, exp_id, walk_id, model_id, _ = _build_env(tmp_path)
    before_wh = _tree_hashes(wh_root)
    before_reg = hashlib.sha256(reg_path.read_bytes()).hexdigest()
    before_ml = _tree_hashes(model_dir)

    # 1. Backtests
    runs_resp = client.get("/api/v1/backtests?limit=10&offset=0")
    assert runs_resp.status_code == 200
    runs_body = runs_resp.json()
    assert runs_body["provenance"] == "backtest_run_store"
    assert runs_body["execution_allowed"] is False
    assert runs_body["scope"] == "synthetic"
    run_items = runs_body["data"]["items"]
    assert run_items
    run_id = run_items[0]["run_id"]

    det_resp = client.get(f"/api/v1/backtests/{run_id}")
    assert det_resp.status_code == 200
    det = det_resp.json()["data"]
    assert det["run_id"] == run_id
    assert det["scope"] == "synthetic"
    assert str(tmp_path) not in det_resp.text

    eq_resp = client.get(f"/api/v1/backtests/{run_id}/equity?limit=5&offset=0")
    assert eq_resp.status_code == 200
    eq = eq_resp.json()["data"]
    assert eq["verified"] is True
    assert eq["items"]
    # Exact Decimal string serialization and drawdown consistency.
    first_pt = eq["items"][0]
    assert isinstance(first_pt["cash_balance"], str)
    if first_pt["drawdown_status"] == "valid":
        peak = Decimal(first_pt["running_peak_equity"])
        equity = Decimal(first_pt["total_equity"])
        assert Decimal(first_pt["drawdown_inr"]) == peak - equity

    tr_resp = client.get(f"/api/v1/backtests/{run_id}/trades?limit=10&offset=0")
    assert tr_resp.status_code == 200
    tr = tr_resp.json()["data"]
    assert tr["orders"] is not None
    assert tr["costs"] is not None
    assert isinstance(tr["costs"]["cumulative_transaction_costs"], str)

    dg_resp = client.get(f"/api/v1/backtests/{run_id}/diagnostics")
    assert dg_resp.status_code == 200
    dg = dg_resp.json()["data"]
    assert dg["observations_read"] > 0

    assert client.get("/api/v1/backtests/nonexistent_run").status_code == 404

    # 2. Analytics
    reps_resp = client.get("/api/v1/analytics/reports?limit=10&offset=0")
    assert reps_resp.status_code == 200
    rep_items = reps_resp.json()["data"]["items"]
    assert rep_items and all(i["integrity"] == "valid" for i in rep_items)
    rep_id = rep_items[0]["report_id"]

    rep_resp = client.get(f"/api/v1/analytics/reports/{rep_id}")
    assert rep_resp.status_code == 200
    rep = rep_resp.json()["data"]
    assert rep["payload_verified"] is True
    assert "sharpe" in rep["risk"] and "status" in rep["risk"]["sharpe"]
    assert "sortino" in rep["risk"] and "calmar" in rep["risk"]
    assert "expectancy" in rep["trades"] and "profit_factor" in rep["trades"]

    bm_resp = client.get(f"/api/v1/analytics/reports/{rep_id}/benchmark")
    assert bm_resp.status_code == 200
    assert "metrics" in bm_resp.json()["data"]
    assert client.get(f"/api/v1/analytics/reports/{'0' * 64}").status_code == 404

    # 3. Research (Experiments & Pareto)
    exps_resp = client.get("/api/v1/research/experiments")
    assert exps_resp.status_code == 200
    assert any(e["experiment_id"] == exp_id for e in exps_resp.json()["data"]["items"])

    exp_resp = client.get(f"/api/v1/research/experiments/{exp_id}")
    assert exp_resp.status_code == 200
    assert exp_resp.json()["data"]["algorithm"] == "grid"

    trials_resp = client.get(f"/api/v1/research/experiments/{exp_id}/trials?status=completed")
    assert trials_resp.status_code == 200
    assert len(trials_resp.json()["data"]["items"]) == 2

    pareto_resp = client.get(f"/api/v1/research/experiments/{exp_id}/pareto")
    assert pareto_resp.status_code == 200
    pareto = pareto_resp.json()["data"]
    assert pareto["eligible_count"] + pareto["excluded_count"] == 2
    assert str(tmp_path) not in pareto_resp.text

    # 3b. Walk-forward & parameter stability
    walks_resp = client.get("/api/v1/research/walk-forwards")
    assert walks_resp.status_code == 200
    assert any(w["walk_id"] == walk_id for w in walks_resp.json()["data"]["items"])

    folds_resp = client.get(f"/api/v1/research/walk-forwards/{walk_id}/folds")
    assert folds_resp.status_code == 200
    assert folds_resp.json()["data"]["items"]

    stab_resp = client.get(f"/api/v1/research/walk-forwards/{walk_id}/stability")
    assert stab_resp.status_code == 200
    stab = stab_resp.json()["data"]
    assert stab["total_folds"] == len(folds_resp.json()["data"]["items"])
    assert "synthetic_exploratory_only" in stab["limitations"]

    # 4. Models (holdout withheld, zero deserialization)
    models_resp = client.get("/api/v1/models?status=research_only")
    assert models_resp.status_code == 200
    assert [m["model_id"] for m in models_resp.json()["data"]["items"]] == [model_id]

    md_resp = client.get(f"/api/v1/models/{model_id}")
    assert md_resp.status_code == 200
    md = md_resp.json()["data"]
    assert md["holdout_withheld"] is True
    assert md["artifact_deserialized"] is False
    assert str(tmp_path) not in md_resp.text
    assert all(p["partition"] != "holdout" for p in md["partitions"])

    ver_resp = client.get(f"/api/v1/models/{model_id}/verification")
    assert ver_resp.status_code == 200
    ver = ver_resp.json()["data"]
    assert ver["verified"] is True
    assert ver["artifact_deserialized"] is False
    assert ver["execution_tested"] is False

    # Verify byte-for-byte preservation across all source stores!
    assert _tree_hashes(wh_root) == before_wh
    assert hashlib.sha256(reg_path.read_bytes()).hexdigest() == before_reg
    assert _tree_hashes(model_dir) == before_ml


@pytest.mark.integration
def test_corrupt_artifacts_and_tampered_model_fail_closed(tmp_path) -> None:
    client, wh_root, _, _, _, _, model_id, tr_path = _build_env(tmp_path)
    run_id = BacktestRunStore(wh_root).list_run_ids()[0]
    report_id = next((wh_root / "gold" / "analytics").glob("*.json")).stem

    # Corrupt one analytics report: list marks it corrupt, detail returns 503.
    rep_file = ReportStore(wh_root).path(report_id)
    bad = json.loads(rep_file.read_text())
    bad["sha256"] = "0" * 64
    rep_file.write_text(json.dumps(bad))
    items = client.get("/api/v1/analytics/reports").json()["data"]["items"]
    entry = next(i for i in items if i["report_id"] == report_id)
    assert entry["integrity"] == "corrupt"
    assert client.get(f"/api/v1/analytics/reports/{report_id}").status_code == 503

    # Corrupt backtest run checksum -> 503.
    sha_file = wh_root / "gold" / "backtest_runs" / f"{run_id}.sha256"
    sha_file.write_text("0" * 64)
    assert client.get(f"/api/v1/backtests/{run_id}").status_code == 503

    # Tamper model.pkl -> verification fails without unpickling!
    (tr_path / "model.pkl").write_bytes(b"NOT_A_VALID_PICKLE_PAYLOAD")
    ver = client.get(f"/api/v1/models/{model_id}/verification")
    assert ver.status_code == 200
    body = ver.json()["data"]
    assert body["verified"] is False
    assert body["checksum_valid"] is False
    assert "model_checksum_mismatch" in body["issues"]
    assert body["artifact_deserialized"] is False


@pytest.mark.integration
def test_corrupt_registry_schema_returns_503(tmp_path) -> None:
    bad_db = tmp_path / "bad.sqlite"
    with closing(sqlite3.connect(bad_db)) as conn, conn:
        conn.execute("PRAGMA user_version = 99")
    settings = AppSettings(data_dir=tmp_path, _env_file=None)
    client = TestClient(
        create_app(settings, experiment_registry=bad_db),
        base_url="http://127.0.0.1",
        client=("127.0.0.1", 50000),
    )
    resp = client.get("/api/v1/research/experiments")
    assert resp.status_code == 503
    assert resp.json() == {"error": "source_invalid"}
