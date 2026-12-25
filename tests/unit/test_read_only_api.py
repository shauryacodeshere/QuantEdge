"""Synthetic contract, custody and access tests for the local API."""

import sqlite3
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pytest

from quantedge import __version__
from quantedge.cli import main
from quantedge.core.config import AppSettings, ExecutionMode
from quantedge.monitoring.alerts import AlertStore, AlertStoreReader
from quantedge.monitoring.health import ProbeStatus, evaluate_health
from tests.unit.test_operational_alerts import inspection
from tests.unit.test_operational_health import AT, fixture

BASE = "http://127.0.0.1:8000"
STATUS = "/api/v1/system/status"
MONITOR = "/api/v1/monitoring/status"
ACTIVE = "/api/v1/monitoring/alerts/active"
HISTORY = "/api/v1/monitoring/alerts/history"


@pytest.fixture
def client_factory():
    client_type = pytest.importorskip("fastapi.testclient").TestClient
    from quantedge.api.app import create_app

    def make(path=None, *, at=AT, peer=("127.0.0.1", 43001), settings=None):
        return client_type(
            create_app(settings or AppSettings(), alert_store=path, clock=lambda: at),
            base_url=BASE,
            client=peer,
        )

    return make


def prepare_store(root, *, operative=True):
    base = fixture(root)
    path = root / "alerts.sqlite"
    store = AlertStore.initialize(path)
    for sequence, at in enumerate((0, 5), 1):
        sample = inspection(
            base,
            at,
            data=ProbeStatus.IMPAIRED if sequence == 1 else ProbeStatus.FAILED,
            mismatch=True,
        )
        if operative:
            report = evaluate_health(sample)
            store.record_execution(
                binding="sealed-fixture", sequence=sequence, admission=report, matching=report
            )
        else:
            store.record(sample)
    return path


def test_system_status_is_independent_of_store_and_does_not_expose_settings(
    client_factory, tmp_path
):
    settings = AppSettings(
        fyers_app_id="fixture-account-id",
        fyers_secret_key="fixture-sensitive-value",
        fyers_redirect_uri="https://localhost:8443/fixture-sensitive-path",
        data_dir=tmp_path / "local-sensitive-name",
    )
    missing = tmp_path / "missing.sqlite"
    client = client_factory(missing, settings=settings)
    response = client.get(STATUS)
    assert response.status_code == 200
    status = response.json()
    assert status["package_version"] == __version__
    assert status["provenance"] == "validated_local_settings"
    assert status["scope"] == "synthetic_research"
    assert status["execution_mode"] == "research"
    assert status["read_only"] and status["loopback_only"]
    assert not any(
        status[name]
        for name in (
            "paper_execution_allowed",
            "live_execution_allowed",
            "real_ingestion_allowed",
            "real_archival_allowed",
            "authoritative_execution_allowed",
            "external_notifications_enabled",
            "broker_connectivity_checked",
        )
    )
    assert response.headers["cache-control"] == "no-store"
    assert "fixture-" not in response.text and "local-sensitive-name" not in response.text
    assert not missing.exists()


@pytest.mark.parametrize(
    ("delta", "expected"), [(5, "fresh"), (125, "fresh"), (126, "stale"), (0, "future_dated")]
)
def test_monitoring_freshness_and_unknown_projection_lag(client_factory, tmp_path, delta, expected):
    path = prepare_store(tmp_path)
    response = client_factory(path, at=AT + timedelta(seconds=delta)).get(MONITOR)
    assert response.status_code == 200
    body = response.json()
    assert body["provenance"] == "sqlite_alert_projection"
    assert body["freshness"] == expected
    assert body["last_projected_journal_sequence"] == 2
    assert body["projection_lag_events"] is None
    assert body["projection_lag_status"] == "primary_head_unverified"
    assert body["age_seconds"] == delta - 5
    assert body["recommend_block_new_exposure"]
    assert "reconciliation_unresolved" in body["reason_codes"]
    assert len(body["evidence_sha256"]) == 64


def test_unprojected_and_legacy_alert_stores_preserve_history(client_factory, tmp_path):
    path = prepare_store(tmp_path, operative=False)
    client = client_factory(path)
    empty = client.get(MONITOR).json()
    assert empty["freshness"] == "unavailable"
    assert empty["decision_at_utc"] is None
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("INSERT INTO settings VALUES ('execution_sequence', '17')")
        conn.execute("INSERT INTO settings VALUES ('execution_admission','opaque invalid payload')")
    legacy = client.get(MONITOR).json()
    assert legacy["freshness"] == "rebuild_required"
    assert legacy["projection_rebuild_required"]
    assert legacy["last_projected_journal_sequence"] is None
    assert client.get(HISTORY).json()["items"]
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT value FROM settings WHERE key='execution_sequence'"
        ).fetchone() == ("17",)


@pytest.mark.parametrize(
    "condition",
    ["unconfigured", "missing", "invalid_file", "invalid_row", "incompatible", "unavailable"],
)
def test_store_errors_are_distinct_sanitized_and_non_mutating(
    condition, client_factory, tmp_path, monkeypatch
):
    path = tmp_path / "sensitive-fixture.sqlite"
    expected = "alert_store_invalid"
    if condition in ("unconfigured", "missing"):
        expected = "alert_store_missing"
        if condition == "unconfigured":
            path = None
    elif condition == "invalid_file":
        path.write_bytes(b"unrecognized fixture file")
    elif condition == "incompatible":
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute("CREATE TABLE unrelated (id INTEGER PRIMARY KEY)")
    else:
        path = prepare_store(tmp_path)
        if condition == "invalid_row":
            with closing(sqlite3.connect(path)) as conn, conn:
                conn.execute(
                    "UPDATE settings SET value='fixture-sensitive-input' "
                    "WHERE key='execution_admission'"
                )
        else:
            expected = "alert_store_unavailable"

            def unavailable(_):
                raise sqlite3.OperationalError("fixture-sensitive-lock-path")

            monkeypatch.setattr(AlertStoreReader, "projection", unavailable)
    snapshot = None if path is None or not path.exists() else path.read_bytes()
    response = client_factory(path).get(MONITOR)
    assert response.status_code == 503
    assert response.json() == {"error": expected}
    if snapshot is not None:
        assert path.read_bytes() == snapshot
    elif path is not None:
        assert not path.exists()


def test_pages_are_bounded_and_suppress_validation_inputs(client_factory, tmp_path):
    path = prepare_store(tmp_path)
    client = client_factory(path)
    for route in (ACTIVE, HISTORY):
        first = client.get(route, params={"limit": 1}).json()
        second = client.get(route, params={"limit": 1, "offset": first["next_offset"]}).json()
        assert first["scope"] == "synthetic_research"
        assert len(first["items"]) == len(second["items"]) == 1
        assert first["items"] != second["items"]
        assert first["next_offset"] == 1
    assert client.get(HISTORY, params={"offset": 10_000}).json()["next_offset"] is None
    for query in ("limit=0", "limit=101", "offset=-1", "offset=10001", "limit=secret-fixture"):
        response = client.get(f"{HISTORY}?{query}")
        assert response.status_code == 422
        assert response.json() == {"error": "invalid_request"}


@pytest.mark.parametrize(
    ("peer", "headers"),
    [
        (("203.0.113.42", 8000), {}),
        (("203.0.113.42", 8000), {"X-Forwarded-For": "127.0.0.1"}),
        (("127.0.0.1", 8000), {"Host": "rebind.example"}),
        (("127.0.0.1", 8000), {"Origin": "https://untrusted.example"}),
    ],
)
def test_local_access_boundary(peer, headers, client_factory):
    response = client_factory(peer=peer).get(STATUS, headers=headers)
    assert response.status_code == 403
    assert response.json() == {"error": "local_access_required"}


def test_routes_and_reader_have_no_write_capability(client_factory, tmp_path):
    path = prepare_store(tmp_path)
    before = path.read_bytes()
    client = client_factory(path)
    for endpoint in (STATUS, MONITOR, ACTIVE, HISTORY):
        assert client.get(endpoint).status_code == 200
        assert client.post(endpoint, json={"command": "acknowledge"}).status_code == 405
    for endpoint in ("/docs", "/openapi.json", "/api/v1/orders", "/api/v1/ingestion"):
        assert client.get(endpoint).status_code == 404
    reader = AlertStoreReader(path)
    assert not hasattr(reader, "initialize")
    assert not hasattr(reader, "acknowledge")
    with reader._read() as conn, pytest.raises(sqlite3.OperationalError, match="readonly"):
        conn.execute("DELETE FROM incidents")
    assert path.read_bytes() == before


def test_reader_sees_committed_wal_while_writer_remains_open(client_factory, tmp_path):
    path = prepare_store(tmp_path)
    wal = Path(str(path) + "-wal")
    with closing(sqlite3.connect(path)) as writer, writer:
        writer.execute("UPDATE settings SET value='fixture-fault' WHERE key='execution_fault'")
        writer.commit()
        assert wal.exists() and wal.stat().st_size > 32
        before = path.read_bytes(), wal.read_bytes()
        assert client_factory(path).get(MONITOR).json()["execution_fault_pending"]
        assert (path.read_bytes(), wal.read_bytes()) == before


def test_api_factory_and_cli_reject_unsafe_configuration(client_factory, monkeypatch, capsys):
    with pytest.raises(ValueError, match="requires research mode"):
        client_factory(settings=AppSettings(execution_mode=ExecutionMode.PAPER))
    for host in ("0.0.0.0", "::", "localhost", "192.0.2.5"):  # noqa: S104
        assert main(["api-serve", "--host", host]) == 2
        assert "loopback_host_and_valid_port_required" in capsys.readouterr().err
    monkeypatch.setenv("QUANTEDGE_EXECUTION_MODE", "live")
    assert main(["api-serve", "--host", "127.0.0.1", "--env-file", "/nonexistent"]) == 2
    assert "research_configuration_required" in capsys.readouterr().err


def test_cli_starts_optional_server_without_proxies_or_access_logging(monkeypatch):
    uvicorn = pytest.importorskip("uvicorn")
    forwarded = {}

    def fake_run(app, **kwargs):
        forwarded.update(kwargs)

    monkeypatch.setattr(uvicorn, "run", fake_run)
    assert main(["api-serve", "--host", "::1", "--port", "8032", "--env-file", "/nonexistent"]) == 0
    assert forwarded == {
        "host": "::1",
        "port": 8032,
        "proxy_headers": False,
        "access_log": False,
        "ws": "none",
    }
