"""Integration and fault-injection tests for Phase 1C.2 resumable ingestion orchestration."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import polars as pl
import pytest
from pydantic import SecretStr

from quantedge.core import AppSettings, ExecutionMode, UnsafeExecutionModeError
from quantedge.core.config import FyersPlan
from quantedge.ingestion import (
    FailureCategory,
    FileAuthStateStore,
    FileTokenStore,
    FyersAuthService,
    FyersHistoricalDataProvider,
    FyersRestClient,
    HttpResponse,
    HttpTransport,
    HttpxTransport,
    IngestionGovernanceError,
    IngestionJobError,
    IngestionOpsDatabase,
    IngestionOrchestrator,
    IngestionPlanner,
    IngestionPlanSpec,
    InvalidJobTransitionError,
    JobStatus,
    PersistentSQLiteRateLimiter,
    RegistrySymbolResolver,
    SQLiteJobStore,
    rate_limit_policy_for_plan,
)
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    AdjustmentStatus,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
)
from quantedge.storage import (
    BronzeArchiveRequest,
    BronzeArchiveStatus,
    BronzePayloadSpec,
    CandleQuery,
    DatasetIdentity,
    DatasetLifecycleState,
    HistoricalWarehouse,
    WarehouseConfig,
    WarehouseCorruptionError,
    WarehouseLayer,
)


def _registry_and_calendar() -> tuple[InstrumentRegistry, ExchangeCalendar]:
    reg = InstrumentRegistry(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:SYNTH_A-EQ"},
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:IDX:SYNTH_IDX",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="SYNTH_IDX",
                settlement_type=SettlementType.NONE,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=False,
                        provider_symbols={"fyers": "NSE:SYNTH_IDX-INDEX"},
                    ),
                ),
            ),
        ]
    )
    sched = SessionSchedule()
    cal = ExchangeCalendar(
        [
            TradingDayEntry(trading_date=date(2026, 11, 20), is_trading_day=True, session=sched),
            TradingDayEntry(trading_date=date(2026, 12, 7), is_trading_day=True, session=sched),
            TradingDayEntry(trading_date=date(2026, 12, 8), is_trading_day=True, session=sched),
        ]
    )
    return reg, cal


def _write_valid_token(token_path: Path, now_utc: datetime, app_id: str = "DUMMY_APP-100") -> None:
    token_path.parent.mkdir(parents=True, exist_ok=True)
    token_path.write_text(
        json.dumps(
            {
                "access_token": "DUMMY_TOKEN_SECRET_VALUE",
                "created_at_utc": now_utc.isoformat(),
                "expires_at_utc": (now_utc + timedelta(hours=12)).isoformat(),
                "plan": "standard",
                "app_id_fingerprint": hashlib.sha256(app_id.encode("utf-8")).hexdigest()[:12],
            }
        ),
        encoding="utf-8",
    )
    token_path.chmod(0o600)


class _RoutingMockTransport(HttpTransport):
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        params: dict[str, str | int] | None = None,
        json_body: dict[str, object] | None = None,
        timeout_s: float = 15.0,
    ) -> HttpResponse:
        self.calls.append({"method": method, "url": url, "params": dict(params or {})})
        result: HttpResponse = self._handler(params or {})
        return result


def _setup_env(
    tmp_path: Path,
    handler: Any,
    *,
    sim_now: list[datetime],
    max_attempts: int = 3,
    client_max_retries: int = 0,
    warehouse_fault_hook: Any = None,
    orchestrator_fault_hook: Any = None,
) -> tuple[
    AppSettings,
    HistoricalWarehouse,
    SQLiteJobStore,
    PersistentSQLiteRateLimiter,
    IngestionOrchestrator,
    _RoutingMockTransport,
    Path,
]:
    wh_root = tmp_path / "wh"
    ops_db_path = tmp_path / "ops.sqlite"
    token_path = tmp_path / "secrets" / "fyers_token.json"
    _write_valid_token(token_path, sim_now[0])

    settings = AppSettings(
        data_dir=tmp_path / "data",
        reports_dir=tmp_path / "reports",
        warehouse_root=wh_root,
        ingestion_ops_db_path=ops_db_path,
        ingestion_default_max_attempts=max_attempts,
        fyers_app_id=SecretStr("DUMMY_APP-100"),
        fyers_secret_key=SecretStr("DUMMY_SECRET_KEY"),
        fyers_redirect_uri="https://trade.fyers.in/api-login/redirect-uri/index.html",
        fyers_token_file=token_path,
        fyers_max_retries=client_max_retries,
    )
    reg, cal = _registry_and_calendar()
    warehouse = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
    ops_db = IngestionOpsDatabase(ops_db_path)
    job_store = SQLiteJobStore(ops_db)

    def _advance_clock(sec: float) -> None:
        sim_now[0] = sim_now[0] + timedelta(seconds=sec)

    limiter = PersistentSQLiteRateLimiter(
        db=ops_db,
        policy=rate_limit_policy_for_plan(FyersPlan.STANDARD),
        provider="fyers",
        wall_clock_fn=lambda: sim_now[0],
        sleep_fn=_advance_clock,
    )
    transport = _RoutingMockTransport(handler)
    auth = FyersAuthService(
        app_id=settings.fyers_app_id,
        secret_key=settings.fyers_secret_key,
        redirect_uri=settings.fyers_redirect_uri,
        plan=settings.fyers_plan,
        token_store=FileTokenStore(token_path),
        auth_state_store=FileAuthStateStore(tmp_path / "secrets" / "state.json"),
        transport=transport,
        now_fn=lambda: sim_now[0],
    )
    client = FyersRestClient(
        auth_service=auth,
        transport=transport,
        rate_limiter=limiter,
        max_retries=client_max_retries,
        jitter_fn=lambda _cap: 0.0,
        sleep_fn=_advance_clock,
        now_fn=lambda: sim_now[0],
    )
    provider = FyersHistoricalDataProvider(
        client=client,
        auth_service=auth,
        registry=reg,
        plan=settings.fyers_plan,
        calendar=cal,
    )
    orch = IngestionOrchestrator(
        settings=settings,
        job_store=job_store,
        warehouse=warehouse,
        provider=provider,
        registry=reg,
        calendar=cal,
        provider_is_mocked=True,
        backoff_base_s=1.0,
        jitter_fn=lambda _cap: 0.0,
        now_fn=lambda: sim_now[0],
        fault_hook=orchestrator_fault_hook,
        warehouse_fault_hook=warehouse_fault_hook,
    )
    return settings, warehouse, job_store, limiter, orch, transport, token_path


@pytest.mark.integration
def test_bronze_archival_credential_rejection_idempotency_revisions_and_corruption(
    tmp_path: Path,
) -> None:
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=tmp_path / "wh",
            catalog_path=tmp_path / "wh" / "catalog.sqlite",
        )
    )
    ts = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    spec = BronzePayloadSpec(
        provider="fyers",
        source_endpoint="/data/history",
        request_id="req_1",
        provider_symbol="NSE:SYNTH_A-EQ",
        timeframe=Timeframe.M1,
        received_at_utc=ts,
        http_status=200,
        raw_row_count=1,
    )

    # 1. Credential keys/bearer strings rejected recursively
    with pytest.raises(ValueError, match="sensitive key"):
        BronzeArchiveRequest(
            spec=spec,
            range_from_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            range_to_utc=datetime(2026, 12, 8, 3, 46, tzinfo=UTC),
            retrieved_at_utc=ts,
            raw_payload={"nested": [{"access_token": "SECRET"}]},
            is_synthetic_or_mocked=True,
        )
    with pytest.raises(ValueError, match="credential/header"):
        BronzeArchiveRequest(
            spec=spec,
            range_from_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            range_to_utc=datetime(2026, 12, 8, 3, 46, tzinfo=UTC),
            retrieved_at_utc=ts,
            raw_payload={"candles": []},
            sanitized_response_meta={"msg": "Header Bearer xyz123"},
            is_synthetic_or_mocked=True,
        )

    # 2. Real provider archival disabled pending governance
    with pytest.raises(ValueError, match="governance approval"):
        BronzeArchiveRequest(
            spec=spec,
            range_from_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            range_to_utc=datetime(2026, 12, 8, 3, 46, tzinfo=UTC),
            retrieved_at_utc=ts,
            raw_payload={"s": "ok", "candles": []},
            is_synthetic_or_mocked=False,
            allow_real_provider_archival=False,
        )

    # 3. Valid archive -> idempotent reuse -> distinct revision artifact -> tamper detection
    req1 = BronzeArchiveRequest(
        spec=spec,
        range_from_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
        range_to_utc=datetime(2026, 12, 8, 3, 46, tzinfo=UTC),
        retrieved_at_utc=ts,
        raw_payload={"s": "ok", "candles": [["1765165500", "100", "101", "99", "100.5", "50"]]},
        is_synthetic_or_mocked=True,
    )
    r1 = wh.archive_bronze_payload(req1)
    assert r1.status == BronzeArchiveStatus.ARCHIVED
    r1_dup = wh.archive_bronze_payload(req1)
    assert r1_dup.status == BronzeArchiveStatus.IDEMPOTENT_REUSED
    assert r1_dup.record.artifact_id == r1.record.artifact_id

    # Provider revises the payload for exact same window -> separate artifact preserved!
    req_rev = req1.model_copy(
        update={
            "raw_payload": {
                "s": "ok",
                "candles": [["1765165500", "100", "102", "99", "101.0", "55"]],
            }
        }
    )
    r2 = wh.archive_bronze_payload(req_rev)
    assert r2.status == BronzeArchiveStatus.ARCHIVED
    assert r2.record.artifact_id != r1.record.artifact_id
    assert r2.record.relative_path != r1.record.relative_path

    # Same-length byte flip -> SHA-256 checksum mismatch
    p2 = tmp_path / "wh" / r2.record.relative_path
    orig_bytes = p2.read_bytes()
    flipped = (b"X" if orig_bytes[:1] != b"X" else b"Y") + orig_bytes[1:]
    p2.write_bytes(flipped)
    with pytest.raises(WarehouseCorruptionError, match="SHA-256"):
        wh.read_bronze_payload(r2.record.artifact_id)
    # Different size -> byte size mismatch
    p2.write_text('{"tampered":true}', encoding="utf-8")
    with pytest.raises(WarehouseCorruptionError, match="size mismatch"):
        wh.read_bronze_payload(r2.record.artifact_id)


@pytest.mark.integration
def test_orchestrator_end_to_end_clean_nodata_partial_and_governance_blocks(
    tmp_path: Path,
) -> None:
    sim_now = [datetime(2026, 12, 9, 6, 0, tzinfo=UTC)]
    reg, _ = _registry_and_calendar()

    ts_0915 = int(datetime(2026, 12, 8, 3, 45, tzinfo=UTC).timestamp())
    ts_1530 = int(datetime(2026, 12, 8, 10, 0, tzinfo=UTC).timestamp())

    # Route by provider symbol: SYNTH_A returns Dec 8 clean bar + 15:30 post-close bar;
    # SYNTH_IDX returns no_data.
    def _handler(params: dict[str, Any]) -> HttpResponse:
        sym = str(params["symbol"])
        if sym == "NSE:SYNTH_IDX-INDEX":
            return HttpResponse(
                status_code=200, body_text='{"s":"no_data","candles":[]}', headers={}
            )
        payload = {
            "s": "ok",
            "candles": [
                [ts_0915, 100.0, 101.0, 99.5, 100.5, 1200],
                [ts_1530, 100.5, 100.5, 100.5, 100.5, 10],
            ],
        }
        return HttpResponse(status_code=200, body_text=json.dumps(payload), headers={})

    settings, wh, store, limiter, orch, transport, _ = _setup_env(
        tmp_path, _handler, sim_now=sim_now
    )

    # Governance & LIVE blocks enforced cleanly
    with pytest.raises(IngestionGovernanceError):
        IngestionOrchestrator(
            settings=settings,
            job_store=store,
            warehouse=wh,
            provider=orch._provider,
            provider_is_mocked=False,
        )
    fake_live_settings = cast(AppSettings, SimpleNamespace(execution_mode=ExecutionMode.LIVE))
    with pytest.raises(UnsafeExecutionModeError):
        IngestionOrchestrator(
            settings=fake_live_settings,
            job_store=store,
            warehouse=wh,
            provider=orch._provider,
        )

    plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_synth",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A", "NSE:IDX:SYNTH_IDX"),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 10, 30, tzinfo=UTC),
            as_of_utc=sim_now[0],
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan, created_at_utc=sim_now[0])
    summary = orch.run_plan(plan_id=plan.plan_id, worker_id="w-main")

    assert summary.jobs_processed == 2
    assert summary.partial_or_quality_blocked == 1
    assert summary.no_data == 1
    assert summary.completed == 0
    assert transport.calls != [] and limiter.quota_status().used_24h == 2

    # SYNTH_A had clean bar (published to Silver) + post-close bar (quarantined) -> MUST NOT be
    # auto-marked COMPLETED even though HTTP returned 200! Dataset remains BUILDING.
    eq_job = next(j for j in store.list_jobs() if j.instrument_id == "NSE:EQ:SYNTH_A")
    assert eq_job.status == JobStatus.PARTIAL_OR_QUALITY_BLOCKED
    assert eq_job.returned_rows == 2
    assert eq_job.published_rows == 1
    assert eq_job.quarantined_rows == 1
    assert eq_job.bronze_artifact_id is not None
    assert eq_job.warehouse_batch_id is not None
    assert eq_job.quarantine_id is not None

    snap = wh.catalog.get_dataset_snapshot("nse_synth", "v1")
    assert snap is not None
    assert snap.lifecycle_state == DatasetLifecycleState.BUILDING

    q_res = wh.query_candles(
        CandleQuery(
            dataset_id="nse_synth",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            adjustment_status=AdjustmentStatus.PROVIDER_ADJUSTED,
        )
    )
    assert q_res.candles.height == 1
    assert q_res.metadata.lifecycle_state == DatasetLifecycleState.BUILDING


@pytest.mark.integration
def test_orchestrator_auth_block_resume_and_crash_after_silver_commit(tmp_path: Path) -> None:
    sim_now = [datetime(2026, 12, 9, 6, 0, tzinfo=UTC)]
    reg, _ = _registry_and_calendar()
    state_mode = {"fail_auth": True}

    ts_clean = int(datetime(2026, 12, 8, 3, 45, tzinfo=UTC).timestamp())

    def _handler(_params: dict[str, Any]) -> HttpResponse:
        if state_mode["fail_auth"]:
            return HttpResponse(
                status_code=401,
                body_text='{"s":"error","code":-16,"message":"Could not authenticate"}',
                headers={},
            )
        return HttpResponse(
            status_code=200,
            body_text=json.dumps(
                {"s": "ok", "candles": [[ts_clean, 100.0, 101.0, 99.5, 100.5, 1000]]}
            ),
            headers={},
        )

    crash_armed = {"after_silver": True}

    def _crash_hook(stage: str) -> None:
        if stage == "after_silver_commit" and crash_armed["after_silver"]:
            raise RuntimeError("Simulated crash right after Silver SQLite commit!")

    _, wh, store, _limiter, orch, transport, _token_path = _setup_env(
        tmp_path,
        _handler,
        sim_now=sim_now,
        orchestrator_fault_hook=_crash_hook,
    )
    plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_crash",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 3, 50, tzinfo=UTC),
            as_of_utc=sim_now[0],
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan, created_at_utc=sim_now[0])

    # 1. HTTP 401 pauses job cleanly as AUTH_BLOCKED
    res_auth = orch.run_plan(plan_id=plan.plan_id)
    assert res_auth.auth_blocked == 1
    assert len(transport.calls) == 1

    # 2. Operator resolves auth -> resume AUTH_BLOCKED -> crash injected RIGHT AFTER Silver commit!
    state_mode["fail_auth"] = False
    resumed = store.resume_auth_blocked_jobs(plan_id=plan.plan_id, now_utc=sim_now[0])
    assert len(resumed) == 1 and resumed[0].status == JobStatus.PENDING

    with pytest.raises(RuntimeError, match="Simulated crash"):
        orch.run_plan(plan_id=plan.plan_id, worker_id="crashed-worker")

    calls_before_recovery = len(transport.calls)
    assert calls_before_recovery == 2

    # Advance past lease expiry, reconcile interrupted job against committed Silver batch!
    sim_now[0] = sim_now[0] + timedelta(minutes=10)
    rec_summary = orch.reconcile_interrupted_jobs(now_utc=sim_now[0])
    assert len(rec_summary["reconciled_completed_job_ids"]) == 1

    # Zero duplicate external HTTP calls AND zero duplicate Silver rows!
    assert len(transport.calls) == calls_before_recovery
    final_job = store.get_job(plan.jobs[0].job_id)
    assert final_job is not None
    assert final_job.status == JobStatus.COMPLETED
    assert final_job.published_rows == 1
    assert final_job.warehouse_batch_id is not None
    assert final_job.bronze_artifact_id is not None

    q = wh.query_candles(
        CandleQuery(
            dataset_id="nse_crash",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            adjustment_status=AdjustmentStatus.PROVIDER_ADJUSTED,
        )
    )
    assert q.candles.height == 1


@pytest.mark.integration
def test_orchestrator_interrupted_multipart_publish_and_warehouse_conflict(
    tmp_path: Path,
) -> None:
    sim_now = [datetime(2026, 12, 9, 6, 0, tzinfo=UTC)]
    reg, _ = _registry_and_calendar()
    wh_crash = {"armed": True}

    def _wh_hook(stage: str) -> None:
        if wh_crash["armed"] and stage == "after_partial_publish:0":
            raise RuntimeError("Crash between Dec 2026 and Jan 2027 partition moves!")

    def _handler(_params: dict[str, Any]) -> HttpResponse:
        # 2026-12-08 and 2026-12-07? Use Nov and Dec months across 2 buckets/periods!
        ts1 = int(datetime(2026, 12, 7, 3, 45, tzinfo=UTC).timestamp())
        ts2 = int(datetime(2026, 12, 8, 3, 45, tzinfo=UTC).timestamp())
        # Two different symbols OR different months -> force multi-partition staging across buckets
        return HttpResponse(
            status_code=200,
            body_text=json.dumps(
                {
                    "s": "ok",
                    "candles": [
                        [ts1, 100.0, 101.0, 99.0, 100.5, 100],
                        [ts2, 101.0, 102.0, 100.0, 101.5, 200],
                    ],
                }
            ),
        )

    # Create warehouse with multi-month data by writing 1st batch and crashing across 2 partitions
    _settings, wh, store, _lim, orch, transport, _tp = _setup_env(
        tmp_path,
        _handler,
        sim_now=sim_now,
        warehouse_fault_hook=_wh_hook,
    )
    # Build 2 months: Nov 2026 + Dec 2026 for same chunk so `_partition_frame` yields 2 partitions!
    nov_ts = int(datetime(2026, 11, 20, 3, 45, tzinfo=UTC).timestamp())
    dec_ts = int(datetime(2026, 12, 8, 3, 45, tzinfo=UTC).timestamp())

    def _two_month_handler(_params: dict[str, Any]) -> HttpResponse:
        return HttpResponse(
            status_code=200,
            body_text=json.dumps(
                {
                    "s": "ok",
                    "candles": [
                        [nov_ts, 100.0, 101.0, 99.0, 100.5, 100],
                        [dec_ts, 101.0, 102.0, 100.0, 101.5, 200],
                    ],
                }
            ),
            headers={},
        )

    transport._handler = _two_month_handler
    plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_multi",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 11, 20, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 4, 0, tzinfo=UTC),
            as_of_utc=sim_now[0],
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan, created_at_utc=sim_now[0])

    # Mid multi-partition write crashes cleanly
    with pytest.raises(RuntimeError, match="Crash between"):
        orch.run_plan(plan_id=plan.plan_id, worker_id="w-crash")

    # Unrecovered STAGING batch blocks queries fail-closed until recovery, with zero COMMITTED rows.
    with pytest.raises(WarehouseCorruptionError, match="Unrecovered STAGING batch"):
        wh.query_candles(
            CandleQuery(
                dataset_id="nse_multi",
                dataset_version="v1",
                timeframe=Timeframe.M1,
                adjustment_status=AdjustmentStatus.PROVIDER_ADJUSTED,
            )
        )
    assert wh.catalog.list_manifests(dataset_id="nse_multi", dataset_version="v1") != []

    # Disarm fault hook, recover lease + finish cleanly on retry with zero duplicate records
    wh_crash["armed"] = False
    sim_now[0] = sim_now[0] + timedelta(minutes=10)
    orch.reconcile_interrupted_jobs(now_utc=sim_now[0], retry_delay_s=0.0)
    sim_now[0] = sim_now[0] + timedelta(seconds=1)
    summary = orch.run_plan(plan_id=plan.plan_id, worker_id="w-recover")
    assert summary.completed == 1
    q = wh.query_candles(
        CandleQuery(
            dataset_id="nse_multi",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            adjustment_status=AdjustmentStatus.PROVIDER_ADJUSTED,
        )
    )
    assert q.candles.height == 2

    # Conflicting pre-committed candle causes WAREHOUSE_CONFLICT -> PERMANENTLY_FAILED safely
    conflict_df = pl.DataFrame(
        [
            {
                "instrument_id": "NSE:EQ:SYNTH_A",
                "timeframe": Timeframe.M1.value,
                "bar_open_time": datetime(2026, 12, 8, 3, 50, tzinfo=UTC),
                "bar_close_time": datetime(2026, 12, 8, 3, 51, tzinfo=UTC),
                "event_time": datetime(2026, 12, 8, 3, 51, tzinfo=UTC),
                "availability_time": datetime(2026, 12, 8, 3, 51, tzinfo=UTC),
                "availability_source": "ESTIMATED_RULE",
                "ingestion_time": sim_now[0],
                "timestamp_provenance": "seed",
                "open": 999_0000,
                "high": 999_0000,
                "low": 999_0000,
                "close": 999_0000,
                "volume": 10,
                "source": "fyers",
                "adjustment_status": AdjustmentStatus.UNVERIFIED.value,
                "is_complete": True,
                "schema_version": "1.0.0",
                "quality_flags": [],
            }
        ],
        schema=CANDLE_POLARS_SCHEMA,
    )
    wh.write_silver_candles(
        conflict_df,
        dataset=DatasetIdentity(
            dataset_id="nse_conflict",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="fyers",
            adjustment_status=AdjustmentStatus.UNVERIFIED,
        ),
    )

    c_ts = int(datetime(2026, 12, 8, 3, 50, tzinfo=UTC).timestamp())
    transport._handler = lambda _p: HttpResponse(
        status_code=200,
        body_text=json.dumps({"s": "ok", "candles": [[c_ts, 100.0, 101.0, 99.0, 100.5, 10]]}),
        headers={},
    )
    c_plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_conflict",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 8, 3, 50, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 3, 51, tzinfo=UTC),
            as_of_utc=sim_now[0],
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(c_plan, created_at_utc=sim_now[0])
    c_res = orch.run_plan(plan_id=c_plan.plan_id, worker_id="w-conflict")
    assert c_res.permanently_failed == 1
    c_job = store.get_job(c_plan.jobs[0].job_id)
    assert c_job is not None
    assert c_job.failure_category == FailureCategory.WAREHOUSE_CONFLICT


@pytest.mark.integration
def test_orchestrator_retry_budget_and_unsupported_depth_classification(tmp_path: Path) -> None:
    sim_now = [datetime(2026, 12, 9, 6, 0, tzinfo=UTC)]
    reg, _ = _registry_and_calendar()
    ts_clean = int(datetime(2026, 12, 8, 3, 45, tzinfo=UTC).timestamp())
    call_idx = {"n": 0}

    def _retry_then_ok(_params: dict[str, Any]) -> HttpResponse:
        call_idx["n"] += 1
        if call_idx["n"] == 1:
            return HttpResponse(status_code=503, body_text="unavailable", headers={})
        if call_idx["n"] == 2:
            return HttpResponse(
                status_code=200,
                body_text=json.dumps(
                    {"s": "ok", "candles": [[ts_clean, 100.0, 101.0, 99.5, 100.5, 500]]}
                ),
                headers={},
            )
        return HttpResponse(
            status_code=422,
            body_text='{"s":"error","code":-50,"message":"Invalid date range"}',
            headers={},
        )

    _settings, _wh, store, limiter, orch, _transport, _tp = _setup_env(
        tmp_path,
        _retry_then_ok,
        sim_now=sim_now,
        max_attempts=2,
        client_max_retries=0,
    )
    plan_ok = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_retry",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 3, 50, tzinfo=UTC),
            as_of_utc=sim_now[0],
            max_attempts_per_job=2,
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan_ok, created_at_utc=sim_now[0])

    # Attempt 1 hits 503 -> RETRY_SCHEDULED (attempt 1 of 2; zero multiplied HTTP retries)
    r1 = orch.run_plan(plan_id=plan_ok.plan_id, worker_id="w1")
    assert r1.retry_scheduled == 1
    assert call_idx["n"] == 1
    assert limiter.quota_status().used_24h == 1

    # Advance past retry delay -> Attempt 2 succeeds cleanly
    sim_now[0] = sim_now[0] + timedelta(seconds=10)
    r2 = orch.run_plan(plan_id=plan_ok.plan_id, worker_id="w1")
    assert r2.completed == 1
    assert call_idx["n"] == 2
    assert limiter.quota_status().used_24h == 2
    job_done = store.get_job(plan_ok.jobs[0].job_id)
    assert job_done is not None and job_done.attempt_count == 2

    # 3rd call hits HTTP 422 / code=-50 -> fails immediately without burning retry budget
    plan_depth = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_depth",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 7, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 7, 3, 50, tzinfo=UTC),
            as_of_utc=sim_now[0],
            max_attempts_per_job=3,
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan_depth, created_at_utc=sim_now[0])
    r3 = orch.run_plan(plan_id=plan_depth.plan_id, worker_id="w1")
    assert r3.permanently_failed == 1
    depth_job = store.get_job(plan_depth.jobs[0].job_id)
    assert depth_job is not None
    assert depth_job.failure_category == FailureCategory.UNSUPPORTED_DEPTH
    assert depth_job.attempt_count == 1


@pytest.mark.integration
def test_audit_partial_quarantine_crash_recovery_fencing_attempt_budget_and_bronze_fidelity(
    tmp_path: Path,
) -> None:
    sim_now = [datetime(2026, 12, 9, 6, 0, tzinfo=UTC)]
    reg, cal = _registry_and_calendar()

    # Include exact 4-decimal strings in raw JSON plus a 15:30 post-close quarantined bar
    ts_0915 = int(datetime(2026, 12, 8, 3, 45, tzinfo=UTC).timestamp())
    ts_1530 = int(datetime(2026, 12, 8, 10, 0, tzinfo=UTC).timestamp())
    precise_body = (
        f'{{"s":"ok","candles":[[{ts_0915},2945.1235,2946.0005,2944.0500,2945.7525,1200],'
        f"[{ts_1530},2945.7525,2945.7525,2945.7525,2945.7525,10]]}}"
    )
    crash_stage = {"target": "after_silver_commit"}

    def _fault(stage: str) -> None:
        if stage == crash_stage["target"]:
            raise RuntimeError(f"Simulated crash at {stage}")

    settings, wh, store, _lim, orch, transport, token_path = _setup_env(
        tmp_path,
        lambda _p: HttpResponse(status_code=200, body_text=precise_body, headers={}),
        sim_now=sim_now,
        max_attempts=2,
        orchestrator_fault_hook=_fault,
    )

    # 1. Governance bypass & single-attempt HTTP enforcement checks
    # Default provider_is_mocked=False refuses execution
    with pytest.raises(IngestionGovernanceError):
        IngestionOrchestrator(
            settings=settings,
            job_store=store,
            warehouse=wh,
            provider=orch._provider,
        )
    # Spoofing provider_is_mocked=True against real HttpxTransport must STILL fail closed!
    real_transport = HttpxTransport()
    try:
        real_client = FyersRestClient(
            auth_service=FyersAuthService(
                app_id=settings.fyers_app_id,
                secret_key=settings.fyers_secret_key,
                redirect_uri=settings.fyers_redirect_uri,
                plan=settings.fyers_plan,
                token_store=FileTokenStore(token_path),
                transport=real_transport,
            ),
            transport=real_transport,
            rate_limiter=_lim,
            max_retries=0,
        )
        real_provider = FyersHistoricalDataProvider(
            client=real_client,
            auth_service=orch._provider._auth,  # type: ignore[attr-defined]
            registry=reg,
            calendar=cal,
        )
        with pytest.raises(IngestionGovernanceError, match="cannot be bypassed"):
            IngestionOrchestrator(
                settings=settings,
                job_store=store,
                warehouse=wh,
                provider=real_provider,
                provider_is_mocked=True,
            )
    finally:
        real_transport.close()

    # Client max_retries > 0 rejected by one-attempt HTTP policy
    retry_client = FyersRestClient(
        auth_service=orch._provider._auth,  # type: ignore[attr-defined]
        transport=transport,
        rate_limiter=_lim,
        max_retries=2,
    )
    retry_provider = FyersHistoricalDataProvider(
        client=retry_client,
        auth_service=orch._provider._auth,  # type: ignore[attr-defined]
        registry=reg,
        calendar=cal,
    )
    with pytest.raises(IngestionJobError, match="single-attempt HTTP policy"):
        IngestionOrchestrator(
            settings=settings,
            job_store=store,
            warehouse=wh,
            provider=retry_provider,
            provider_is_mocked=True,
        )

    # Bronze rejects fail-open omission of is_synthetic_or_mocked and binary floats in candles
    with pytest.raises(ValueError, match="governance approval"):
        BronzeArchiveRequest(
            spec=BronzePayloadSpec(
                provider="fyers",
                source_endpoint="/data/history",
                request_id="r0",
                provider_symbol="NSE:SYNTH_A-EQ",
                timeframe=Timeframe.M1,
                received_at_utc=sim_now[0],
                http_status=200,
                raw_row_count=1,
            ),
            range_from_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            range_to_utc=datetime(2026, 12, 8, 3, 46, tzinfo=UTC),
            retrieved_at_utc=sim_now[0],
            raw_payload={"s": "ok", "candles": [["1", "100.0", "101.0", "99.0", "100.5", "10"]]},
        )
    with pytest.raises(ValueError, match="binary float"):
        BronzeArchiveRequest(
            spec=BronzePayloadSpec(
                provider="fyers",
                source_endpoint="/data/history",
                request_id="r0",
                provider_symbol="NSE:SYNTH_A-EQ",
                timeframe=Timeframe.M1,
                received_at_utc=sim_now[0],
                http_status=200,
                raw_row_count=1,
            ),
            range_from_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            range_to_utc=datetime(2026, 12, 8, 3, 46, tzinfo=UTC),
            retrieved_at_utc=sim_now[0],
            raw_payload={"s": "ok", "candles": [[ts_0915, 100.123, 101, 99, 100, 10]]},
            is_synthetic_or_mocked=True,
        )

    # 2. Recovery classification preservation for partially quarantined Silver + Bronze precision
    plan_partial = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_partial_rec",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 8, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 10, 30, tzinfo=UTC),
            as_of_utc=sim_now[0],
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan_partial, created_at_utc=sim_now[0])
    with pytest.raises(RuntimeError, match="after_silver_commit"):
        orch.run_plan(plan_id=plan_partial.plan_id, worker_id="w-partial")
    assert len(transport.calls) == 1

    sim_now[0] = sim_now[0] + timedelta(minutes=10)
    rec = orch.reconcile_interrupted_jobs(now_utc=sim_now[0])
    assert rec["reconciled_completed_job_ids"] == []
    assert len(rec["reconciled_partial_or_quality_blocked_ids"]) == 1
    assert len(transport.calls) == 1  # Zero re-fetch!

    rec_job = store.get_job(plan_partial.jobs[0].job_id)
    assert rec_job is not None
    assert rec_job.status == JobStatus.PARTIAL_OR_QUALITY_BLOCKED
    assert rec_job.failure_category == FailureCategory.VALIDATION_OR_QUALITY_BLOCKED
    assert rec_job.returned_rows == 2
    assert rec_job.published_rows == 1
    assert rec_job.quarantined_rows == 1
    assert rec_job.quarantine_id is not None
    assert rec_job.bronze_artifact_id is not None
    assert rec_job.warehouse_batch_id is not None
    assert rec_job.provenance is not None

    # Verify Bronze payload preserved exact 4-decimal Decimal strings & fidelity marker
    bronze_env = wh.read_bronze_payload(rec_job.bronze_artifact_id)
    assert bronze_env["payload_fidelity"] == "CANONICAL_SANITIZED_DECIMAL_JSON"
    assert bronze_env["raw_payload"]["candles"][0][1] == "2945.1235"
    assert bronze_env["raw_payload"]["candles"][0][4] == "2945.7525"

    # 3. Repeated mid-HTTP crashes exhaust persistent attempt_count cleanly (no bypass!)
    crash_stage["target"] = "after_attempt_dispatched"
    plan_crash = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_budget",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 7, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 7, 4, 0, tzinfo=UTC),
            as_of_utc=sim_now[0],
            max_attempts_per_job=2,
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan_crash, created_at_utc=sim_now[0])

    # Crash #1 right after record_attempt_dispatched -> attempt_count=1 persisted
    with pytest.raises(RuntimeError, match="after_attempt_dispatched"):
        orch.run_plan(plan_id=plan_crash.plan_id, worker_id="w-c1")
    sim_now[0] = sim_now[0] + timedelta(minutes=10)
    orch.reconcile_interrupted_jobs(now_utc=sim_now[0], retry_delay_s=0.0)
    mid_job = store.get_job(plan_crash.jobs[0].job_id)
    assert mid_job is not None and mid_job.attempt_count == 1
    assert mid_job.status == JobStatus.RETRY_SCHEDULED

    # Crash #2 right after record_attempt_dispatched -> attempt_count=2 (budget exhausted!)
    sim_now[0] = sim_now[0] + timedelta(seconds=1)
    with pytest.raises(RuntimeError, match="after_attempt_dispatched"):
        orch.run_plan(plan_id=plan_crash.plan_id, worker_id="w-c2")
    sim_now[0] = sim_now[0] + timedelta(minutes=10)
    orch.reconcile_interrupted_jobs(now_utc=sim_now[0], retry_delay_s=0.0)
    exhausted_job = store.get_job(plan_crash.jobs[0].job_id)
    assert exhausted_job is not None
    assert exhausted_job.attempt_count == 2
    assert exhausted_job.status == JobStatus.PERMANENTLY_FAILED

    # 4. Stale worker reassigned mid-flight fails BEFORE Silver write (fenced checkpoint)
    plan_stale = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="nse_stale",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 8, 4, 0, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 4, 5, tzinfo=UTC),
            as_of_utc=sim_now[0],
        ),
        capabilities=orch._provider.capabilities,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    store.persist_plan(plan_stale, created_at_utc=sim_now[0])
    before_silver_calls = [0]

    def _steal_lease_hook(stage: str) -> None:
        if stage == "before_provider_fetch" and before_silver_calls[0] == 0:
            before_silver_calls[0] = 1
            # Simulate worker-1 pausing past lease expiry, recovery, and reassignment to worker-2
            store.recover_abandoned_jobs(
                now_utc=sim_now[0] + timedelta(minutes=10), retry_delay_s=0.0
            )
            reassigned = store.claim_next_job(
                worker_id="worker-2",
                lease_seconds=300,
                now_utc=sim_now[0] + timedelta(minutes=10),
                plan_id=plan_stale.plan_id,
            )
            assert reassigned is not None and reassigned.lease_token == 2

    crash_stage["target"] = "__none__"
    stale_orch = IngestionOrchestrator(
        settings=settings,
        job_store=store,
        warehouse=wh,
        provider=orch._provider,
        registry=reg,
        calendar=cal,
        provider_is_mocked=True,
        now_fn=lambda: sim_now[0],
        fault_hook=_steal_lease_hook,
    )
    with pytest.raises(InvalidJobTransitionError):
        stale_orch.run_next_job(worker_id="worker-1", plan_id=plan_stale.plan_id)

    # Confirm stale worker did NOT publish anything to nse_stale Silver!
    assert (
        wh.query_candles(
            CandleQuery(
                dataset_id="nse_stale",
                dataset_version="v1",
                timeframe=Timeframe.M1,
                adjustment_status=AdjustmentStatus.PROVIDER_ADJUSTED,
            )
        ).candles.height
        == 0
    )
