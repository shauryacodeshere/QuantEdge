"""Focused regression tests for Phase 8A.5A API and dashboard audit remediation."""

from __future__ import annotations

import hashlib
import json
import threading
import tracemalloc
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from quantedge.api.admission import HeavyOpLimiter  # noqa: E402
from quantedge.api.app import create_app  # noqa: E402
from quantedge.api.data_services import InspectionError  # noqa: E402
from quantedge.api.research_services import (  # noqa: E402
    MAX_PARETO_TRIALS,
    MAX_WALK_FOLDS,
    ResearchInspection,
)
from quantedge.core.config import AppSettings  # noqa: E402
from quantedge.portfolio.accounting import PortfolioEquitySnapshot  # noqa: E402
from quantedge.portfolio.equity_history import (  # noqa: E402
    EquityHistoryStreamWriter,
    canonical_equity_snapshot_bytes,
)
from quantedge.research.model_registry.reader import ModelRegistryReader  # noqa: E402
from tests.integration.test_research_api import _build_env  # noqa: E402


def _write_deep_equity_run(
    runs_dir: Path, base_run_id: str, deep_run_id: str, total_rows: int
) -> tuple[str, str]:
    base_json = json.loads((runs_dir / f"{base_run_id}.json").read_text())
    base_snap = PortfolioEquitySnapshot.model_validate(
        base_json["accounting_report"]["final_equity_snapshot"]
    )
    eq_path = runs_dir / f"{deep_run_id}.equity.parquet"
    eq_sha_path = runs_dir / f"{deep_run_id}.equity.sha256"

    writer = EquityHistoryStreamWriter(chunk_size=1024)
    hasher = hashlib.sha256()
    t0 = datetime(2025, 1, 2, 3, 45, tzinfo=UTC)
    for i in range(total_rows):
        # Peak occurs at row 100 (105,000), drops thereafter to verify cross-page peak tracking.
        equity = Decimal("105000.00") if i == 100 else Decimal("100000.00") + Decimal(i % 100)
        snap = base_snap.model_copy(
            update={
                "snapshot_time_utc": t0 + timedelta(minutes=i),
                "cash_balance": equity,
                "available_cash": equity,
                "reserved_cash": Decimal("0.00"),
                "unsettled_cash": Decimal("0.00"),
                "positions_market_value": Decimal("0.00"),
                "total_equity": equity,
                "valuation_complete": True,
                "stale_instrument_ids": (),
            }
        )
        writer.append(snap)
        hasher.update(canonical_equity_snapshot_bytes(snap))
    content_sha = hasher.hexdigest()
    eq_ref = writer.export_parquet(eq_path, relative_path=eq_path.name, content_sha256=content_sha)
    writer.close()
    eq_sha_path.write_text(eq_ref.sha256_checksum)

    deep_json = json.loads(json.dumps(base_json))
    deep_json["identity"]["run_id"] = deep_run_id
    deep_json["accounting_report"]["equity_history_complete_persisted"] = True
    deep_json["accounting_report"]["equity_history_total_count"] = total_rows
    deep_json["accounting_report"]["equity_history_sha256"] = content_sha
    deep_json["accounting_report"]["equity_history_ref"] = eq_ref.model_dump(mode="json")
    raw = json.dumps(deep_json, indent=2, sort_keys=True).encode("utf-8")
    (runs_dir / f"{deep_run_id}.json").write_bytes(raw)
    (runs_dir / f"{deep_run_id}.sha256").write_text(hashlib.sha256(raw).hexdigest())
    return eq_ref.sha256_checksum, content_sha


@pytest.mark.unit
@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({"Origin": "null"}, 403),
        ({"Origin": "https://evil.example"}, 403),
        ({"Sec-Fetch-Site": "cross-site"}, 403),
        ({"Sec-Fetch-Site": "same-site"}, 403),
        ({"Sec-Fetch-Site": "same-origin", "Origin": "http://127.0.0.1:8000"}, 200),
        ({"Sec-Fetch-Site": "none"}, 200),
        ({}, 200),
    ],
)
def test_h1_direct_api_rejects_cross_site_and_null_origins(
    tmp_path: Path, headers: dict[str, str], expected: int
) -> None:
    app = create_app(AppSettings(data_dir=tmp_path, _env_file=None))
    client = TestClient(app, base_url="http://127.0.0.1:8000", client=("127.0.0.1", 50000))
    resp = client.get("/api/v1/system/status", headers=headers)
    assert resp.status_code == expected
    if expected == 403:
        assert resp.json() == {"error": "local_access_required"}


@pytest.mark.unit
def test_m2_heavy_op_limiter_fails_fast_and_releases_on_exception() -> None:
    limiter = HeavyOpLimiter(max_concurrent=2)
    entered = threading.Event()
    release = threading.Event()

    def hold() -> None:
        with limiter.acquire():
            entered.set()
            release.wait(timeout=5)

    t1 = threading.Thread(target=hold)
    t2 = threading.Thread(target=hold)
    t1.start()
    assert entered.wait(timeout=2)
    entered.clear()
    t2.start()
    assert entered.wait(timeout=2)

    with pytest.raises(InspectionError) as exc_info, limiter.acquire():
        pass
    assert exc_info.value.status == 503
    assert exc_info.value.code == "server_busy"

    release.set()
    t1.join(timeout=2)
    t2.join(timeout=2)

    # Permit must be released even if the guarded block raises.
    with pytest.raises(RuntimeError), limiter.acquire():
        raise RuntimeError("boom")
    with limiter.acquire():
        pass


@pytest.mark.unit
def test_l4_openapi_schema_is_byte_reproducible() -> None:
    saved_path = Path(__file__).resolve().parents[2] / "dashboard" / "openapi.json"
    schema = create_app(AppSettings(_env_file=None)).openapi()
    generated = json.dumps(schema, indent=2, sort_keys=True) + "\n"
    assert saved_path.read_text(encoding="utf-8") == generated


@pytest.mark.integration
def test_phase8a5a_h3_m1_m3_end_to_end_remediation(tmp_path: Path) -> None:
    client, wh_root, _reg_path, model_dir, _exp_id, walk_id, model_id, _ = _build_env(tmp_path)

    # H3 — Streaming SHA-256 verification avoids pre-allocating 64 MiB.
    reader = ModelRegistryReader(model_dir)
    tracemalloc.start()
    report = reader.verify_metadata(model_id)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert report.verified is True
    assert report.artifact_deserialized is False
    assert peak < 10 * 1024 * 1024, f"Expected streaming hash <10 MiB peak, got {peak}"

    # M1 — Deep pagination past 10,000 preserves exact peak/drawdown and truthful integrity flags.
    runs_dir = wh_root / "gold" / "backtest_runs"
    healthy_id = client.get("/api/v1/backtests").json()["data"]["items"][0]["run_id"]
    _write_deep_equity_run(runs_dir, healthy_id, "audit_deep_15k", 15_000)

    p_mid = client.get("/api/v1/backtests/audit_deep_15k/equity?limit=500&offset=10000")
    assert p_mid.status_code == 200
    d_mid = p_mid.json()["data"]
    assert len(d_mid["items"]) == 500
    assert d_mid["has_more"] is True
    assert d_mid["truncated"] is False
    assert d_mid["next_offset"] == 10500
    assert d_mid["content_digest_verified"] is False
    assert d_mid["integrity_check"] == "file_sha256_only"
    # Running peak set at row 100 MUST propagate accurately to row 10,000.
    assert d_mid["items"][0]["running_peak_equity"] == "105000.00"
    assert Decimal(d_mid["items"][0]["drawdown_inr"]) == Decimal("5000.00")

    p_end = client.get("/api/v1/backtests/audit_deep_15k/equity?limit=500&offset=14500")
    assert p_end.status_code == 200
    d_end = p_end.json()["data"]
    assert len(d_end["items"]) == 500
    assert d_end["has_more"] is False
    assert d_end["truncated"] is False
    assert d_end["next_offset"] is None
    assert d_end["items"][-1]["running_peak_equity"] == "105000.00"

    # Full-file single page verifies both file and streaming content digest.
    p_full = client.get(f"/api/v1/backtests/{healthy_id}/equity?limit=2000&offset=0")
    assert p_full.status_code == 200
    assert p_full.json()["data"]["content_digest_verified"] is True
    assert p_full.json()["data"]["integrity_check"] == "full_file_and_content_sha256"

    # Tampered Parquet bytes fail closed even on deep pages.
    eq_file = runs_dir / "audit_deep_15k.equity.parquet"
    buf = bytearray(eq_file.read_bytes())
    buf[-1] ^= 0xFF
    eq_file.write_bytes(bytes(buf))
    assert (
        client.get("/api/v1/backtests/audit_deep_15k/equity?limit=500&offset=10000").status_code
        == 503
    )

    # M3 — Corrupt run JSON is isolated in /backtests and rejected on /backtests/{id}.
    (runs_dir / "zzz_corrupt.json").write_text("{corrupt")
    (runs_dir / "zzz_corrupt.sha256").write_text("0" * 64)
    lst = client.get("/api/v1/backtests?limit=50&offset=0")
    assert lst.status_code == 200
    by_id = {item["run_id"]: item for item in lst.json()["data"]["items"]}
    assert by_id["zzz_corrupt"]["integrity_status"] == "corrupt"
    assert by_id[healthy_id]["integrity_status"] in ("verified", "legacy_unverified")
    assert client.get("/api/v1/backtests/zzz_corrupt").status_code == 503

    # M2 — Verify bounded constants are exported cleanly.
    assert MAX_PARETO_TRIALS == 500
    assert MAX_WALK_FOLDS == 200
    # L1 — Walk-forward folds scope matches walk-forward metadata scope.
    wf_list = client.get("/api/v1/research/walk-forwards").json()
    wf_folds = client.get(f"/api/v1/research/walk-forwards/{walk_id}/folds").json()
    assert wf_folds["scope"] == wf_list["scope"]
    assert isinstance(ResearchInspection(AppSettings(data_dir=tmp_path, _env_file=None)), object)
