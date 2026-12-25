"""Offline API inspection against actual synthetic SQLite and Parquet stores."""

import hashlib
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest

from quantedge.core import AppSettings
from quantedge.ingestion import (
    FailureCategory,
    IngestionOpsDatabase,
    IngestionPlanner,
    IngestionPlanSpec,
    JobStatus,
    RegistrySymbolResolver,
    SQLiteJobStore,
)
from quantedge.market_data import AdjustmentStatus, Timeframe, TradingDayEntry
from quantedge.quality import QualityReportStore, reconcile_dataset_coverage
from quantedge.reference_data import (
    ReferenceDataRepository,
    build_synthetic_reference_fixture_bundle,
)
from quantedge.storage import (
    DatasetIdentity,
    GovernanceStatus,
    HistoricalWarehouse,
    WarehouseConfig,
    WarehouseLayer,
)
from tests.integration.test_warehouse_end_to_end import (
    _build_fixture_calendar,
    _build_fixture_registry,
    _make_candles,
)
from tests.unit.test_ingestion_planner_and_jobs import _fyers_caps, _make_registry

pytestmark = pytest.mark.integration

PREFIX = "/api/v1"
DATASET = PREFIX + "/warehouse/datasets/sample/v1"
QUALITY = PREFIX + "/quality/datasets/sample/v1/reports"
DAY = date(2026, 12, 7)
AT = datetime(2027, 1, 4, tzinfo=UTC)
INSTRUMENT = "NSE:EQ:SYNTH_A"
CANARY = "fixture-private-payload-marker"
CANDLES = {
    "instrument_id": INSTRUMENT,
    "timeframe": "1m",
    "start": "2026-12-07T09:15:00+05:30",
    "end": "2026-12-07T09:21:00+05:30",
}


def _client(settings):
    client = pytest.importorskip("fastapi.testclient").TestClient
    from quantedge.api.app import create_app

    return client(
        create_app(settings, clock=lambda: AT),
        base_url="http://127.0.0.1",
        client=("127.0.0.1", 1234),
    )


def _get(client, path, **params):
    response = client.get(path, params=params)
    assert response.status_code == 200, response.text
    assert CANARY not in response.text and "/srv/private" not in response.text
    body = response.json()
    assert body["schema_version"] == "1.0.0"
    return body["data"]


@pytest.fixture
def sources(tmp_path):
    settings = AppSettings(data_dir=tmp_path)
    warehouse = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
    reference = ReferenceDataRepository(settings.resolved_reference_db_path)
    bundle = build_synthetic_reference_fixture_bundle()
    known = datetime(2025, 10, 18, tzinfo=UTC)
    entry = TradingDayEntry.model_validate(
        {
            **bundle.calendar_entries[0].model_dump(),
            "announcement_time_utc": known,
            "availability_time_utc": known,
            "ingestion_time_utc": known,
            "availability_source": "OBSERVED",
            "note": CANARY,
            "source_document": "/srv/private/calendar.csv",
        }
    )
    revision = TradingDayEntry.model_validate(
        {
            **entry.model_dump(),
            "revision": 2,
            "availability_time_utc": datetime(2026, 1, 1, tzinfo=UTC),
        }
    )
    reference.import_bundle(bundle.model_copy(update={"calendar_entries": (entry, revision)}))
    snapshot = reference.create_snapshot(now_utc=AT - timedelta(days=1))

    calendar, registry = _build_fixture_calendar(), _build_fixture_registry()
    identity = DatasetIdentity(
        dataset_id="sample",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        governance=GovernanceStatus(reference_snapshot_id=snapshot.snapshot_id, notes=(CANARY,)),
    )
    rows = _make_candles(trading_date=DAY, count=5, source=identity.source)
    rows = rows.with_columns(
        pl.when((pl.col("instrument_id") == INSTRUMENT) & (pl.col("volume") == 1003))
        .then(pl.lit(20_000_000))
        .otherwise(pl.col("open"))
        .alias("open")
    )
    written = warehouse.write_silver_candles(
        rows, dataset=identity, registry=registry, calendar=calendar, quarantine_dirty_rows=True
    )
    assert written.quarantine_record is not None
    sealed = warehouse.seal_dataset(dataset_id="sample", dataset_version="v1")
    report = reconcile_dataset_coverage(
        warehouse=warehouse,
        registry=registry,
        calendar=calendar,
        dataset_id="sample",
        dataset_version="v1",
        instrument_ids=(INSTRUMENT,),
        timeframe=Timeframe.M1,
        start_date=DAY,
        end_date=DAY,
        as_of_utc=AT - timedelta(days=1),
        reference_snapshot=snapshot,
    )
    reports = QualityReportStore(settings.resolved_warehouse_root)
    report = report.model_copy(update={"created_at_utc": AT - timedelta(hours=1)})
    reports.save_report(report)
    reports.save_report(report.model_copy(update={"dataset_snapshot_digest": "f" * 64}))

    registry = _make_registry()
    spec = IngestionPlanSpec(
        dataset_id="sample",
        dataset_version="v1",
        provider="fyers",
        instrument_ids=("NSE:IDX:SYNTH50",),
        timeframe=Timeframe.D1,
        start_time_utc=datetime(2025, 1, 1, tzinfo=UTC),
        end_time_utc=datetime(2025, 1, 20, tzinfo=UTC),
        as_of_utc=datetime(2025, 2, 1, tzinfo=UTC),
        max_window_days=10,
    )
    plan = IngestionPlanner().build_plan(
        spec=spec,
        capabilities=_fyers_caps(),
        registry=registry,
        symbol_resolver=RegistrySymbolResolver(registry, provider_name="fyers"),
    )
    ops = IngestionOpsDatabase(settings.resolved_ingestion_ops_db_path)
    jobs = SQLiteJobStore(ops)
    jobs.persist_plan(plan, created_at_utc=AT - timedelta(hours=2))
    job = jobs.claim_next_job(worker_id=CANARY, lease_seconds=60, now_utc=AT)
    assert job is not None
    jobs.transition_job(
        job_id=job.job_id,
        target_status=JobStatus.PERMANENTLY_FAILED,
        worker_id=CANARY,
        expected_lease_token=job.lease_token,
        now_utc=AT,
        failure_detail=CANARY,
        failure_category=FailureCategory.PERMISSION_DENIED,
        attempt_increment=1,
    )
    return settings, sealed, snapshot, plan, job


def _store_fingerprints(root):
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*")
        if path.is_file() and not path.name.endswith(("-wal", "-shm"))
    }


def test_dashboard_reads_all_four_domains_without_mutating_evidence(sources):
    settings, sealed, reference, plan, job = sources
    before = _store_fingerprints(settings.resolved_warehouse_root)
    client = _client(settings)
    datasets = _get(client, PREFIX + "/warehouse/datasets")["items"]
    assert len(datasets) == 1 and datasets[0]["scope"] == "synthetic"
    assert datasets[0]["snapshot_digest"] == sealed.snapshot_digest
    details = _get(client, DATASET)
    assert details == _get(client, DATASET + "/governance")
    assert details["integrity"] == "verified"
    assert details["reference_snapshot_id"] == reference.snapshot_id
    assert details["catalog_licensing_verified"] is False
    manifests = _get(client, DATASET + "/manifests", limit=1)
    assert manifests["items"][0]["publication_state"] == "COMMITTED"
    assert not any("path" in key for key in manifests["items"][0])
    assert _get(client, DATASET + "/quarantine")["items"][0]["rejected_rows"] == 1
    bar_page = _get(client, DATASET + "/candles", **CANDLES, limit=2)
    assert bar_page["items"][0]["open"] == "1329.1234"
    assert bar_page["scope"] == "synthetic" and bar_page["verified_files"] > 0
    next_page = _get(
        client, DATASET + "/candles", **CANDLES, limit=2, offset=bar_page["next_offset"]
    )
    assert next_page["items"][0]["bar_close_time"] > bar_page["items"][-1]["bar_close_time"]
    assert next_page["next_offset"] is None

    assert len(_get(client, QUALITY)["items"]) == 2
    summary = _get(client, QUALITY + "/1")
    assert summary["payload_verified"]
    assert summary["metrics"]["invalid_ohlcv_records"] == 1
    assert _get(client, QUALITY + "/1/missing-intervals")["items"]
    invalid = _get(client, QUALITY + "/1/invalid-records", limit=1)
    assert invalid["invalid_ohlcv_records"] == 1 and len(invalid["items"]) <= 1
    ready = _get(client, QUALITY + "/1/readiness")["assessments"]
    assert ready[0]["status"] == "ready"
    assert all(item["status"] == "blocked" for item in ready[1:])
    stale = _get(client, QUALITY + "/2/readiness")["assessments"]
    assert all(item["status"] == "unverified" for item in stale)

    days = _get(
        client,
        PREFIX + "/reference/calendar",
        start="2025-10-20",
        end="2025-10-21",
        as_of="2025-10-30T00:00:00Z",
    )
    assert days["items"][0]["revision"] == 1 and days["items"][0]["evidence"] == "observed"
    assert days["items"][1]["evidence"] == "missing"
    current = _get(client, PREFIX + "/reference/status", snapshot_id=reference.snapshot_id)
    assert current["verification"] == "verified" and current["scope"] == "synthetic"
    unknown = _get(client, PREFIX + "/reference/status")
    assert unknown["verification"] == "unverified"
    actions = _get(
        client,
        PREFIX + "/reference/corporate-actions",
        instrument_id="NSE:EQ:RELIANCE",
        start="2024-01-01",
        end="2024-12-31",
    )
    assert actions["items"][0]["ratio_numerator"] == 1
    coverage = _get(
        client,
        PREFIX + "/reference/constituent-coverage",
        index_id="NSE:IDX:NIFTY50",
        start="2025-10-20",
        end="2025-10-21",
    )
    assert coverage["windows"]["items"] and coverage["scope"] == "synthetic"

    assert _get(client, PREFIX + "/ingestion/plans")["items"][0]["total_jobs"] == 2
    plan_route = PREFIX + f"/ingestion/plans/{plan.plan_id}"
    assert _get(client, plan_route)["counts_by_status"]["PERMANENTLY_FAILED"] == 1
    failed = _get(client, plan_route + "/jobs", status="PERMANENTLY_FAILED")["items"]
    assert len(failed) == 1 and failed[0]["failure_category"] == "PERMISSION_DENIED"
    job_route = PREFIX + f"/ingestion/jobs/{job.job_id}"
    assert _get(client, job_route)["job_id"] == job.job_id
    assert _get(client, job_route + "/attempts")["items"][0]["outcome"] == "PERMANENTLY_FAILED"
    for route in (DATASET, QUALITY, plan_route, job_route):
        assert client.post(route, json={"operation": "mutate"}).status_code == 405
    assert _store_fingerprints(settings.resolved_warehouse_root) == before


@pytest.mark.parametrize("case", ["missing", "invalid", "incompatible"])
def test_local_stores_fail_closed_without_initialization(tmp_path, case):
    settings = AppSettings(data_dir=tmp_path)
    paths = (
        settings.resolved_warehouse_catalog_path,
        settings.resolved_reference_db_path,
        settings.resolved_ingestion_ops_db_path,
    )
    for path in paths:
        if case == "missing":
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        if case == "invalid":
            path.write_text(CANARY)
        else:
            with closing(sqlite3.connect(path)) as conn:
                conn.execute("CREATE TABLE unrelated (id INTEGER)")
    before = _store_fingerprints(settings.resolved_warehouse_root)
    client = _client(settings)
    for suffix in ("/warehouse/datasets", "/reference/status", "/ingestion/plans"):
        res = client.get(PREFIX + suffix)
        assert res.status_code == 503
        assert res.json() == {"error": "source_missing" if case == "missing" else "source_invalid"}
    assert _get(client, QUALITY)["items"] == []
    assert _store_fingerprints(settings.resolved_warehouse_root) == before
    if case == "missing":
        assert not settings.resolved_warehouse_root.exists()


def test_unsafe_ranges_paths_and_store_file_aliases_are_rejected(sources, tmp_path):
    settings, *_ = sources
    client = _client(settings)
    for patch in (
        {"limit": 2001},
        {"offset": 10001},
        {"start": "1796634900"},
        {"start": "2026-12-07T09:15:00"},
        {"end": "2029-01-01T00:00:00Z"},
        {"instrument_id": "../../.env"},
    ):
        assert client.get(DATASET + "/candles", params=CANDLES | patch).status_code == 422
    assert client.get(PREFIX + "/warehouse/datasets/sample/a..b").status_code == 422
    assert (
        client.get(
            PREFIX + "/reference/calendar",
            params={
                "start": "2025-10-20",
                "end": "2025-10-21",
                "as_of": "2030-01-01T00:00:00Z",
            },
        ).status_code
        == 422
    )
    path = settings.resolved_warehouse_catalog_path
    target = tmp_path / "private.parquet"
    root = settings.resolved_warehouse_root
    with closing(sqlite3.connect(path)) as conn:
        file = (
            root
            / conn.execute(
                "SELECT fm.relative_path FROM file_manifests fm JOIN file_instruments fi "
                "ON fi.file_id = fm.file_id WHERE fi.instrument_id = ? LIMIT 1",
                (INSTRUMENT,),
            ).fetchone()[0]
        )
    file.rename(target)
    file.symlink_to(target)
    response = client.get(DATASET + "/candles", params=CANDLES)
    assert response.status_code == 503 and response.json() == {"error": "source_invalid"}
    index = root / "gold/quality_reports/sample/v1/manifest_index.json"
    previous = index.read_bytes()
    artifact = next(index.parent.glob("rev_0001_*.json"))
    artifact.write_text(CANARY)
    corrupted = client.get(QUALITY + "/1")
    assert corrupted.status_code == 503 and corrupted.json() == {"error": "source_invalid"}
    index.unlink()
    alias = root / "alien.json"
    alias.write_bytes(previous)
    index.symlink_to(alias)
    response = client.get(QUALITY)
    assert response.status_code == 503 and response.json() == {"error": "source_invalid"}


def test_locked_catalog_returns_unavailable_with_no_transient_approval(tmp_path):
    settings = AppSettings(data_dir=tmp_path, warehouse_sqlite_wal_mode=False)
    HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
    path = settings.resolved_warehouse_catalog_path
    before = path.read_bytes()
    with closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN EXCLUSIVE")
        result = _client(settings).get(PREFIX + "/warehouse/datasets")
    assert result.status_code == 503 and result.json() == {"error": "source_unavailable"}
    assert path.read_bytes() == before


def test_ingestion_legacy_schema_is_read_without_migration(tmp_path):
    settings = AppSettings(data_dir=tmp_path)
    db = IngestionOpsDatabase(
        settings.resolved_ingestion_ops_db_path, expected_schema_version="1.0.0"
    )
    db.initialize()
    before = db.db_path.read_bytes()
    assert _get(_client(settings), PREFIX + "/ingestion/plans")["items"] == []
    assert db.db_path.read_bytes() == before
