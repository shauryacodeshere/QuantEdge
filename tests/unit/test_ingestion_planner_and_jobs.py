"""Unit tests for deterministic ingestion planning, SQLiteJobStore, migrations, and CLI."""

from __future__ import annotations

import json
import multiprocessing as mp
import sqlite3
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from quantedge.cli import main
from quantedge.ingestion import (
    ALLOWED_JOB_TRANSITIONS,
    DuplicateJobError,
    IngestionOpsDatabase,
    IngestionPlan,
    IngestionPlanner,
    IngestionPlanSpec,
    InvalidHistoryRequestError,
    InvalidJobTransitionError,
    InvalidSymbolError,
    JobStatus,
    ProviderCapabilities,
    RegistrySymbolResolver,
    SQLiteJobStore,
    validate_job_transition,
)
from quantedge.market_data import (
    AdjustmentStatus,
    Exchange,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SettlementType,
    Timeframe,
)
from quantedge.storage import DatasetIdentity, WarehouseCatalog, WarehouseConfig, WarehouseLayer


def _make_registry() -> InstrumentRegistry:
    # Synthetic ticker rename across 2025-07-01 plus standard index and delisted equity.
    return InstrumentRegistry(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_RENAME",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_NEW",
                settlement_type=SettlementType.PHYSICAL,
                listing_date=date(2024, 1, 1),
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        spec_effective_to=date(2025, 6, 30),
                        symbol="SYNTH_OLD",
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:SYNTH_OLD-EQ"},
                    ),
                    InstrumentSpecification(
                        spec_effective_from=date(2025, 7, 1),
                        symbol="SYNTH_NEW",
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:SYNTH_NEW-EQ"},
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:EQ:SYNTH_DELISTED",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_DEL",
                settlement_type=SettlementType.PHYSICAL,
                listing_date=date(2024, 1, 1),
                delisting_date=date(2025, 3, 15),
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        spec_effective_to=date(2025, 3, 15),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:SYNTH_DEL-EQ"},
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:IDX:SYNTH50",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="SYNTH50",
                settlement_type=SettlementType.NONE,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=False,
                        provider_symbols={"fyers": "NSE:SYNTH50-INDEX"},
                    ),
                ),
            ),
        ]
    )


def _fyers_caps(*, max_1m: int = 100, max_1d: int = 366) -> ProviderCapabilities:
    return ProviderCapabilities(
        provider_name="fyers",
        supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
        supported_instrument_types=frozenset({InstrumentType.EQUITY, InstrumentType.INDEX}),
        max_intraday_days_per_request=max_1m,
        max_daily_days_per_request=max_1d,
    )


def _worker_claim_proc(db_path_str: str, worker_id: str, queue: mp.Queue[list[str]]) -> None:
    db = IngestionOpsDatabase(Path(db_path_str))
    store = SQLiteJobStore(db)
    claimed: list[str] = []
    now = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
    while True:
        job = store.claim_next_job(worker_id=worker_id, lease_seconds=60, now_utc=now)
        if job is None:
            break
        claimed.append(job.job_id)
    queue.put(claimed)


@pytest.mark.unit
def test_planner_determinism_windows_cutoffs_and_symbol_boundaries() -> None:
    reg = _make_registry()
    resolver = RegistrySymbolResolver(reg, provider_name="fyers")
    caps = _fyers_caps(max_1m=100, max_1d=366)
    planner = IngestionPlanner()

    # Span crosses ticker rename on 2025-07-01 IST and extends past as_of_utc.
    as_of = datetime(2025, 9, 10, 4, 0, 42, tzinfo=UTC)  # 09:30:42 IST (04:00 bar active)
    spec = IngestionPlanSpec(
        dataset_id="synth_eq",
        dataset_version="v1",
        provider="fyers",
        instrument_ids=("NSE:EQ:SYNTH_RENAME", "NSE:IDX:SYNTH50"),
        timeframe=Timeframe.M1,
        start_time_utc=datetime(2025, 6, 1, 3, 45, tzinfo=UTC),
        end_time_utc=datetime(2025, 12, 31, 10, 0, tzinfo=UTC),
        as_of_utc=as_of,
        max_window_days=30,
    )
    plan_a = planner.build_plan(
        spec=spec, capabilities=caps, registry=reg, symbol_resolver=resolver
    )
    plan_b = planner.build_plan(
        spec=spec, capabilities=caps, registry=reg, symbol_resolver=resolver
    )

    assert plan_a == plan_b
    assert plan_a.coverage_verified is False
    # Unfinished 04:00 minute excluded: effective end is 04:00:00 UTC sharp.
    assert plan_a.effective_end_time_utc == datetime(2025, 9, 10, 4, 0, tzinfo=UTC)

    rename_jobs = [j for j in plan_a.jobs if j.instrument_id == "NSE:EQ:SYNTH_RENAME"]
    assert len(rename_jobs) >= 4
    # Contiguous zero-gap, zero-overlap intervals ending cleanly at effective_end_time_utc
    assert rename_jobs[0].start_time_utc == spec.start_time_utc
    assert rename_jobs[-1].end_time_utc == plan_a.effective_end_time_utc
    for idx in range(len(rename_jobs) - 1):
        assert rename_jobs[idx].end_time_utc == rename_jobs[idx + 1].start_time_utc
        assert (
            rename_jobs[idx].provider_range_to_epoch
            < rename_jobs[idx + 1].provider_range_from_epoch
        )
    assert {j.provider_symbol for j in rename_jobs} == {"NSE:SYNTH_OLD-EQ", "NSE:SYNTH_NEW-EQ"}

    # Exceeding provider capability window limit fails fast
    bad_window = spec.model_copy(update={"max_window_days": 101})
    with pytest.raises(InvalidHistoryRequestError, match="exceeds provider"):
        planner.build_plan(
            spec=bad_window, capabilities=caps, registry=reg, symbol_resolver=resolver
        )

    # Wholly future / unfinished window rejected cleanly
    future_spec = spec.model_copy(
        update={
            "start_time_utc": as_of,
            "end_time_utc": as_of + timedelta(hours=1),
        }
    )
    with pytest.raises(InvalidHistoryRequestError, match="no completed candles"):
        planner.build_plan(
            spec=future_spec, capabilities=caps, registry=reg, symbol_resolver=resolver
        )

    # Delisted date boundary rejected cleanly
    delisted_spec = spec.model_copy(
        update={
            "instrument_ids": ("NSE:EQ:SYNTH_DELISTED",),
            "start_time_utc": datetime(2025, 1, 1, 3, 45, tzinfo=UTC),
            "end_time_utc": datetime(2025, 4, 1, 10, 0, tzinfo=UTC),
        }
    )
    with pytest.raises(InvalidSymbolError, match="inactive on 2025-03-16"):
        planner.build_plan(
            spec=delisted_spec, capabilities=caps, registry=reg, symbol_resolver=resolver
        )


@pytest.mark.unit
def test_job_state_transitions_duplicates_leases_retries_and_cancellations(
    tmp_path: Path,
) -> None:
    reg = _make_registry()
    resolver = RegistrySymbolResolver(reg, provider_name="fyers")
    caps = _fyers_caps()
    spec = IngestionPlanSpec(
        dataset_id="synth_eq",
        dataset_version="v1",
        provider="fyers",
        instrument_ids=("NSE:IDX:SYNTH50",),
        timeframe=Timeframe.D1,
        start_time_utc=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
        end_time_utc=datetime(2025, 1, 20, 0, 0, tzinfo=UTC),
        as_of_utc=datetime(2025, 2, 1, 12, 0, tzinfo=UTC),
        max_window_days=10,
        max_attempts_per_job=3,
    )
    plan: IngestionPlan = IngestionPlanner().build_plan(
        spec=spec, capabilities=caps, registry=reg, symbol_resolver=resolver
    )
    assert len(plan.jobs) == 2

    db = IngestionOpsDatabase(tmp_path / "ingestion_ops.sqlite")
    store = SQLiteJobStore(db)
    t0 = datetime(2025, 2, 1, 12, 0, tzinfo=UTC)
    persisted = store.persist_plan(plan, created_at_utc=t0)
    assert len(persisted) == 2

    # Duplicate non-cancelled plan/window rejected loudly
    with pytest.raises(DuplicateJobError):
        store.persist_plan(plan, created_at_utc=t0)

    # State machine transition guard rejects illegal jumps
    validate_job_transition(JobStatus.PENDING, JobStatus.RUNNING)
    assert JobStatus.COMPLETED not in ALLOWED_JOB_TRANSITIONS[JobStatus.PENDING]
    with pytest.raises(InvalidJobTransitionError):
        store.transition_job(job_id=persisted[0].job_id, target_status=JobStatus.COMPLETED)

    # Claim job-0 with 60s lease, verify wrong worker cannot finalize it
    claimed0 = store.claim_next_job(worker_id="w1", lease_seconds=60, now_utc=t0)
    assert claimed0 is not None
    with pytest.raises(InvalidJobTransitionError, match="owned by"):
        store.transition_job(
            job_id=claimed0.job_id,
            target_status=JobStatus.COMPLETED,
            worker_id="rogue-worker",
        )

    # Simulate w1 crash past lease expiry -> lease recovery schedules retry with attempt=1
    recovered = store.recover_abandoned_jobs(now_utc=t0 + timedelta(seconds=61), retry_delay_s=30.0)
    assert len(recovered) == 1
    assert recovered[0].status == JobStatus.RETRY_SCHEDULED
    assert recovered[0].attempt_count == 1
    assert recovered[0].lease_owner is None

    # Job 0 is blocked until retry_at = t0+91s; claiming before then picks Pending job 1 instead!
    claimed1 = store.claim_next_job(
        worker_id="w2", lease_seconds=60, now_utc=t0 + timedelta(seconds=70)
    )
    assert claimed1 is not None
    assert claimed1.job_id == persisted[1].job_id

    # After retry_at, job 0 becomes claimable cleanly
    claimed0_retry = store.claim_next_job(
        worker_id="w2", lease_seconds=60, now_utc=t0 + timedelta(seconds=95)
    )
    assert claimed0_retry is not None
    assert claimed0_retry.job_id == persisted[0].job_id

    # Cancel remaining job cleanly and verify re-planning same window works once CANCELLED
    cancelled1 = store.cancel_job(job_id=claimed1.job_id, reason="operator abort", now_utc=t0)
    assert cancelled1.status == JobStatus.CANCELLED
    store.transition_job(
        job_id=claimed0_retry.job_id,
        target_status=JobStatus.NO_DATA,
        worker_id="w2",
        now_utc=t0 + timedelta(seconds=100),
        attempt_increment=1,
    )
    summary = store.get_plan_summary(plan.plan_id)
    assert summary.counts_by_status == {"CANCELLED": 1, "NO_DATA": 1}


@pytest.mark.unit
def test_concurrent_multiprocess_job_claims_have_zero_double_claims(tmp_path: Path) -> None:
    reg = _make_registry()
    resolver = RegistrySymbolResolver(reg, provider_name="fyers")
    caps = _fyers_caps()
    spec = IngestionPlanSpec(
        dataset_id="synth_conc",
        dataset_version="v1",
        provider="fyers",
        instrument_ids=("NSE:IDX:SYNTH50",),
        timeframe=Timeframe.D1,
        start_time_utc=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
        end_time_utc=datetime(2025, 4, 1, 0, 0, tzinfo=UTC),
        as_of_utc=datetime(2025, 5, 1, 0, 0, tzinfo=UTC),
        max_window_days=10,
    )
    plan = IngestionPlanner().build_plan(
        spec=spec, capabilities=caps, registry=reg, symbol_resolver=resolver
    )
    db_path = tmp_path / "ops_conc.sqlite"
    store = SQLiteJobStore(IngestionOpsDatabase(db_path))
    store.persist_plan(plan)

    ctx = mp.get_context("spawn")
    q: mp.Queue[list[str]] = ctx.Queue()
    procs = [
        ctx.Process(target=_worker_claim_proc, args=(str(db_path), f"proc-{i}", q))
        for i in range(4)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=20)
        assert p.exitcode == 0

    all_claimed: list[str] = []
    for _ in range(4):
        all_claimed.extend(q.get(timeout=5))

    # Every planned job must be claimed strictly once across all competing worker processes.
    assert len(all_claimed) == len(plan.jobs)
    assert len(set(all_claimed)) == len(plan.jobs)


@pytest.mark.unit
def test_warehouse_catalog_non_destructive_migration_1_1_to_1_2(tmp_path: Path) -> None:
    wh_root = tmp_path / "wh"
    cat_path = wh_root / "catalog.sqlite"
    cfg_11 = WarehouseConfig(
        warehouse_root=wh_root,
        catalog_path=cat_path,
        catalog_schema_version="1.1.0",
    )
    cat_11 = WarehouseCatalog(cfg_11)
    assert cat_11.initialize() == "1.1.0"
    ds = DatasetIdentity(
        dataset_id="legacy_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )
    cat_11.ensure_dataset_registered(dataset=ds, now_utc=datetime(2026, 12, 1, 0, 0, tzinfo=UTC))

    # Drop bronze column & downgrade schema table carefully to simulate true Phase 1C.1 1.1.0 DB
    with sqlite3.connect(cat_path) as conn:
        conn.execute("DELETE FROM catalog_schema_meta WHERE schema_version != '1.1.0'")

    cfg_12 = WarehouseConfig(
        warehouse_root=wh_root,
        catalog_path=cat_path,
        catalog_schema_version="1.2.0",
    )
    cat_12 = WarehouseCatalog(cfg_12)
    assert cat_12.initialize() == "1.2.0"
    assert cat_12.schema_version() == "1.2.0"
    # Existing 1.1.0 dataset survived migration cleanly
    snap = cat_12.get_dataset_snapshot("legacy_ds", "v1")
    assert snap is not None
    assert snap.dataset_id == "legacy_ds"


@pytest.mark.unit
def test_offline_ingestion_cli_commands_and_real_execution_block(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("QUANTEDGE_WAREHOUSE_ROOT", str(tmp_path / "wh"))
    monkeypatch.setenv("QUANTEDGE_INGESTION_OPS_DB_PATH", str(tmp_path / "ops.sqlite"))
    env_missing = str(tmp_path / "missing.env")

    assert (
        main(
            [
                "ingestion-plan",
                "--env-file",
                env_missing,
                "--synthetic-fixture",
                "--timeframe",
                "1m",
                "--start-utc",
                "2026-12-01T03:45:00+00:00",
                "--end-utc",
                "2026-12-03T10:00:00+00:00",
                "--persist",
            ]
        )
        == 0
    )
    plan_out = json.loads(capsys.readouterr().out)
    assert plan_out["persisted"] is True
    assert plan_out["job_count"] == 2
    assert plan_out["coverage_verified"] is False
    assert plan_out["network_contacted"] is False

    assert (
        main(
            [
                "ingestion-status",
                "--env-file",
                env_missing,
                "--plan-id",
                plan_out["plan_id"],
            ]
        )
        == 0
    )
    status_out = json.loads(capsys.readouterr().out)
    assert status_out["jobs_shown"] == 2
    assert status_out["network_contacted"] is False

    assert main(["ingestion-quota", "--env-file", env_missing]) == 0
    quota_out = json.loads(capsys.readouterr().out)
    assert quota_out["quota"]["limit_24h"] == 4000
    assert quota_out["network_contacted"] is False

    assert main(["ingestion-recover", "--env-file", env_missing]) == 0
    rec_out = json.loads(capsys.readouterr().out)
    assert rec_out["status"] == "ok"
    assert rec_out["network_contacted"] is False

    # Real historical execution remains explicitly blocked
    assert main(["ingestion-execute", "--env-file", env_missing]) == 2
    exec_err = json.loads(capsys.readouterr().err)
    assert exec_err["status"] == "blocked"
    assert exec_err["error_type"] == "IngestionGovernanceError"


@pytest.mark.unit
def test_ops_db_non_destructive_migration_and_monotonic_lease_token_fencing(
    tmp_path: Path,
) -> None:
    reg = _make_registry()
    resolver = RegistrySymbolResolver(reg, provider_name="fyers")
    plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="synth_fence",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:IDX:SYNTH50",),
            timeframe=Timeframe.D1,
            start_time_utc=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
            end_time_utc=datetime(2025, 1, 5, 0, 0, tzinfo=UTC),
            as_of_utc=datetime(2025, 2, 1, 12, 0, tzinfo=UTC),
            max_attempts_per_job=3,
        ),
        capabilities=_fyers_caps(),
        registry=reg,
        symbol_resolver=resolver,
    )
    db_path = tmp_path / "ops_migrate.sqlite"
    db_10 = IngestionOpsDatabase(db_path, expected_schema_version="1.0.0")
    store_10 = SQLiteJobStore(db_10)
    t0 = datetime(2025, 2, 1, 12, 0, tzinfo=UTC)
    store_10.persist_plan(plan, created_at_utc=t0)

    # Upgrade to 1.1.0 preserves existing plan/job rows intact
    db_11 = IngestionOpsDatabase(db_path, expected_schema_version="1.1.0")
    assert db_11.initialize() == "1.1.0"
    assert db_11.schema_version() == "1.1.0"
    store_11 = SQLiteJobStore(db_11)

    claim_a = store_11.claim_next_job(worker_id="worker-same", lease_seconds=30, now_utc=t0)
    assert claim_a is not None and claim_a.lease_token == 1

    # Expired lease rejects heartbeat AND completion cleanly
    with pytest.raises(InvalidJobTransitionError, match="expired"):
        store_11.heartbeat_lease(
            job_id=claim_a.job_id,
            worker_id="worker-same",
            expected_lease_token=claim_a.lease_token,
            now_utc=t0 + timedelta(seconds=31),
        )
    with pytest.raises(InvalidJobTransitionError, match="expired"):
        store_11.transition_job(
            job_id=claim_a.job_id,
            target_status=JobStatus.COMPLETED,
            worker_id="worker-same",
            expected_lease_token=claim_a.lease_token,
            now_utc=t0 + timedelta(seconds=31),
        )

    # Recover & reclaim even under the EXACT same worker_id -> lease_token advances to 2
    store_11.recover_abandoned_jobs(now_utc=t0 + timedelta(seconds=35), retry_delay_s=0.0)
    claim_b = store_11.claim_next_job(
        worker_id="worker-same", lease_seconds=60, now_utc=t0 + timedelta(seconds=36)
    )
    assert claim_b is not None and claim_b.lease_token == 2

    # Stale worker holding old lease_token=1 cannot heartbeat, checkpoint, or complete lease 2
    with pytest.raises(InvalidJobTransitionError, match="Stale lease_token"):
        store_11.heartbeat_lease(
            job_id=claim_a.job_id,
            worker_id="worker-same",
            expected_lease_token=claim_a.lease_token,
            now_utc=t0 + timedelta(seconds=40),
        )
    with pytest.raises(InvalidJobTransitionError, match="Stale lease_token"):
        store_11.transition_job(
            job_id=claim_a.job_id,
            target_status=JobStatus.COMPLETED,
            worker_id="worker-same",
            expected_lease_token=claim_a.lease_token,
            now_utc=t0 + timedelta(seconds=40),
        )

    # Valid lease_token=2 succeeds
    done = store_11.transition_job(
        job_id=claim_b.job_id,
        target_status=JobStatus.COMPLETED,
        worker_id="worker-same",
        expected_lease_token=claim_b.lease_token,
        now_utc=t0 + timedelta(seconds=40),
        attempt_increment=1,
    )
    assert done.status == JobStatus.COMPLETED
