"""Boundary, import-isolation, safety-gate and input-validation tests for Phase 8A.3 API."""

from __future__ import annotations

import subprocess
import sys
from datetime import UTC, datetime

import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from quantedge.api.app import create_app  # noqa: E402
from quantedge.core.config import AppSettings  # noqa: E402
from tests.unit.test_architecture_boundaries import _find_violations  # noqa: E402

_HASH = "a" * 64


def _client(tmp_path) -> TestClient:
    settings = AppSettings(data_dir=tmp_path, _env_file=None)
    app = create_app(settings, clock=lambda: datetime(2026, 12, 25, 12, 0, tzinfo=UTC))
    return TestClient(app, base_url="http://127.0.0.1", client=("127.0.0.1", 54321))


@pytest.mark.unit
@pytest.mark.parametrize(
    "source",
    [
        "from quantedge.backtesting.run_store import BacktestRunStore",
        "from quantedge.analytics.report_store import ReportStore",
        "from quantedge.research.registry import ExperimentRegistry",
        "from quantedge.research.walk_registry import WalkRegistry",
        "from quantedge.research.model_registry.registry import Registry",
        "from quantedge.research.ml_training.trainer import verify",
        "from quantedge.research.model_registry.inference import predict",
        "from quantedge.research.runner import execute",
        "from quantedge.research.walk_runner import run_walk",
        "import pickle",
        "from joblib import load",
        "import torch",
    ],
)
def test_api_boundary_blocks_write_stores_runners_and_deserialization(source: str) -> None:
    assert _find_violations(source, "api", ("quantedge", "api"))


@pytest.mark.unit
def test_api_import_does_not_load_research_ml_or_pickle() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            "import sys; import quantedge.api.app; "
            "print(*sorted(m for m in sys.modules if m.startswith("
            "('quantedge.research', 'quantedge.models', 'sklearn', 'joblib', "
            "'quantedge.backtesting.engine', 'quantedge.backtesting.execution_sim', "
            "'quantedge.backtesting.governed_replay'))))",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.stdout.strip() == ""


@pytest.mark.unit
def test_all_registered_routes_are_strictly_get_only(tmp_path) -> None:
    settings = AppSettings(data_dir=tmp_path, _env_file=None)
    app = create_app(settings)
    for route in app.routes:
        methods = getattr(route, "methods", None)
        if methods is not None:
            assert methods <= {"GET", "HEAD"}, (
                f"Unexpected non-read method on {route.path}: {methods}"
            )


@pytest.mark.unit
@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/backtests/..secret",
        "/api/v1/backtests/bad%2Fpath",
        "/api/v1/analytics/reports/not-a-sha256",
        "/api/v1/research/experiments/not-a-sha256",
        "/api/v1/research/experiments/not-a-sha256/pareto",
        "/api/v1/research/walk-forwards/not-a-sha256/folds",
        "/api/v1/research/walk-forwards/not-a-sha256/stability",
        "/api/v1/models/not-a-sha256",
        "/api/v1/models/not-a-sha256/verification",
        "/api/v1/backtests?limit=101",
        f"/api/v1/backtests/{'a' * 16}/equity?limit=2001",
        "/api/v1/backtests?offset=10001",
        "/api/v1/analytics/reports?limit=0",
        "/api/v1/models?status=production",
    ],
)
def test_invalid_identifiers_and_pagination_fail_closed(tmp_path, path: str) -> None:
    resp = _client(tmp_path).get(path)
    assert resp.status_code in (404, 422)
    assert str(tmp_path) not in resp.text


@pytest.mark.unit
@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/research/experiments",
        f"/api/v1/research/experiments/{_HASH}",
        "/api/v1/research/walk-forwards",
        "/api/v1/models",
        f"/api/v1/models/{_HASH}",
        f"/api/v1/models/{_HASH}/verification",
    ],
)
def test_unconfigured_registries_return_sanitized_503(tmp_path, path: str) -> None:
    resp = _client(tmp_path).get(path)
    assert resp.status_code == 503
    assert set(resp.json().keys()) == {"error"}
    assert str(tmp_path) not in resp.text


@pytest.mark.unit
def test_foreign_host_and_post_method_rejected(tmp_path) -> None:
    client = _client(tmp_path)
    assert client.get("/api/v1/backtests", headers={"host": "evil.example"}).status_code == 403
    assert client.post("/api/v1/backtests").status_code == 405
