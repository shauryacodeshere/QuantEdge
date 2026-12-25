"""Measure bounded Phase 8A.3 API latencies over synthetic persisted artifacts."""

from __future__ import annotations

import json
import resource
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from time import perf_counter

from fastapi.testclient import TestClient
from tests.integration.phase3d2_fixture import KNOWN, market, paths, strategies
from tests.integration.test_phase4a1b_training import config as ml_config
from tests.integration.test_phase4a1b_training import synthetic as ml_synthetic

from quantedge.api.app import create_app
from quantedge.backtesting import resolve_source_identity
from quantedge.backtesting.fingerprints import digest
from quantedge.core.config import AppSettings
from quantedge.reference_data import CorporateActionLedger
from quantedge.research.contracts import (
    Axis,
    Budget,
    ExperimentSpec,
    HardConstraint,
    Objective,
    SearchSpace,
)
from quantedge.research.ml_training import trainer
from quantedge.research.model_registry.contracts import Trust
from quantedge.research.model_registry.registry import Registry
from quantedge.research.runner import ReplayInputs, execute
from quantedge.research.walk_forward import (
    WalkForwardSpec,
    WindowPolicy,
    calendar_digest,
    calendar_evidence,
)
from quantedge.research.walk_registry import WalkRegistry
from quantedge.research.walk_runner import run_walk
from quantedge.strategies import EmaSwingTrendFollowing


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="quantedge-phase8a3-") as scratch:
        tmp = Path(scratch)
        data_dir = tmp / "data"
        wh_root = data_dir / "warehouse"
        data = paths(days=12)
        data["EQ00"][7:] = [125, 130, 110, 140, 145]
        fixture = market(wh_root, data)
        strategy = strategies(("EQ00", "EQ01"))[0]
        replay = fixture.config(strategy)
        snap = fixture.warehouse.catalog.get_dataset_snapshot(
            replay.dataset_id, replay.dataset_version
        )
        if snap is None or snap.snapshot_digest is None:
            raise RuntimeError("Expected a sealed snapshot digest.")
        inputs = ReplayInputs(
            fixture.warehouse,
            fixture.registry,
            fixture.calendar,
            settlement=fixture.settlement,
            actions=CorporateActionLedger(),
            action_coverage=fixture.coverage,
        )
        exp_spec = ExperimentSpec(
            name="bench-exp",
            algorithm="grid",
            budget=Budget(max_trials=2),
            space=SearchSpace(axes=(Axis(name="max_holding_days", kind="integer", values=(2, 4)),)),
            objectives=(Objective(metric="net_return", direction="maximize"),),
            constraints=(HardConstraint(metric="closed_trades", operator="at_least", threshold=0),),
            replay=replay,
            dataset_sha256=snap.snapshot_digest,
            implementation=resolve_source_identity(),
            base_parameters_sha256=digest(strategy.config.model_dump(mode="json")),
            replay_inputs_sha256="0" * 64,
        )
        exp_spec = exp_spec.model_copy(
            update={"replay_inputs_sha256": inputs.fingerprint(exp_spec)}
        )
        reg_path = tmp / "research.sqlite"
        reg = WalkRegistry(reg_path)
        list(execute(reg, exp_spec, inputs, strategy.config, EmaSwingTrendFollowing))
        walk_spec = WalkForwardSpec(
            experiment=exp_spec,
            windows=WindowPolicy(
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
                calendar_sha256=calendar_digest(
                    calendar_evidence(exp_spec, inputs.calendar, KNOWN)
                ),
            ),
        )
        run_walk(reg, walk_spec, inputs, strategy.config, EmaSwingTrendFollowing)

        ds_dir, ds_manifest = ml_synthetic(tmp / "ml_ds")
        model_dir = tmp / "model_registry"
        model_reg = Registry(model_dir)
        tr_path, tr_result = trainer.train(
            ds_dir, ml_config(ds_manifest, "classification"), model_reg.root / "training"
        )
        if tr_result.selected_sha256 is None:
            raise RuntimeError("Expected a selected model checksum.")
        model_id = model_reg.register(
            tr_path.name,
            ds_dir,
            Trust(
                model_sha256=tr_result.selected_sha256,
                locally_generated=True,
                simulated_available_at=tr_result.partitions[1].window.end,
            ),
        )

        settings = AppSettings(data_dir=data_dir, _env_file=None)
        client = TestClient(
            create_app(
                settings,
                experiment_registry=reg_path,
                model_registry=model_dir,
                clock=lambda: datetime(2026, 12, 25, 12, 0, tzinfo=UTC),
            ),
            base_url="http://127.0.0.1",
            client=("127.0.0.1", 43211),
        )
        run_id = client.get("/api/v1/backtests").json()["data"]["items"][0]["run_id"]
        rep_id = client.get("/api/v1/analytics/reports").json()["data"]["items"][0]["report_id"]

        routes = {
            "backtests_list": "/api/v1/backtests",
            "backtest_equity": f"/api/v1/backtests/{run_id}/equity?limit=500",
            "analytics_report": f"/api/v1/analytics/reports/{rep_id}",
            "experiment_pareto": f"/api/v1/research/experiments/{exp_spec.experiment_id}/pareto",
            "walk_stability": f"/api/v1/research/walk-forwards/{walk_spec.walk_id}/stability",
            "model_verify": f"/api/v1/models/{model_id}/verification",
        }
        measurements = {}
        for name, route in routes.items():
            samples = []
            for _ in range(7):
                t0 = perf_counter()
                resp = client.get(route)
                samples.append((perf_counter() - t0) * 1000)
                resp.raise_for_status()
            measurements[name] = {
                "first_ms": round(samples[0], 2),
                "warm_median_ms": round(median(samples[1:]), 2),
                "warm_max_ms": round(max(samples[1:]), 2),
                "response_bytes": len(resp.content),
            }
        rss_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (
            2**20 if sys.platform == "darwin" else 2**10
        )
        print(
            json.dumps(
                {
                    "peak_process_rss_mib": round(rss_mib, 1),
                    "requests": measurements,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
