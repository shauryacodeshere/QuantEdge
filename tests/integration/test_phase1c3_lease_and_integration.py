"""Integration tests for Phase 1C.3 lease-publication fence, FYERS session gating & planning."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from quantedge.core.config import FyersPlan, load_settings
from quantedge.ingestion import (
    FileTokenStore,
    FyersAuthService,
    FyersHistoricalDataProvider,
    FyersRestClient,
    FyersTokenRecord,
    HistoricalCandleRequest,
    HttpResponse,
    IngestionOpsDatabase,
    IngestionOrchestrator,
    IngestionPlanner,
    IngestionPlanSpec,
    InvalidHistoryRequestError,
    InvalidJobTransitionError,
    InvalidSymbolError,
    MultiWindowRateLimiter,
    ProviderCapabilities,
    ProviderResponseError,
    RegistrySymbolResolver,
    SQLiteJobStore,
    rate_limit_policy_for_plan,
)
from quantedge.ingestion.fyers_auth import _fingerprint
from quantedge.market_data import (
    DataQualityFlag,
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
from quantedge.reference_data import (
    ReferenceDataRepository,
    build_synthetic_reference_fixture_bundle,
)
from quantedge.storage import GovernanceStatus, HistoricalWarehouse, WarehouseConfig


class _FakeTransport:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._payload = payload

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, str | int] | None = None,
        json_body: Mapping[str, Any] | None = None,
        timeout_s: float = 15.0,
    ) -> HttpResponse:
        return HttpResponse(
            status_code=200,
            headers={},
            body_text=json.dumps(self._payload),
        )


def _make_provider_and_env(
    tmp_path: Path,
    *,
    payload: dict[str, Any],
    calendar: ExchangeCalendar | None,
    allow_unverified_daily_fallback: bool = False,
) -> tuple[Any, FyersHistoricalDataProvider, InstrumentRegistry]:
    settings = load_settings(env_file=Path("/dev/null")).model_copy(
        update={
            "data_dir": tmp_path / "data",
            "reports_dir": tmp_path / "reports",
            "warehouse_root": tmp_path / "warehouse",
            "fyers_app_id": SecretStr("DUMMY-APP-100"),
            "fyers_secret_key": SecretStr("DUMMY-SEC"),
            "fyers_redirect_uri": "https://trade.fyers.in/api-login/redirect-uri/index.html",
            "fyers_token_file": tmp_path / "token.json",
            "ingestion_job_lease_seconds": 30,
        }
    )
    now = datetime(2026, 3, 10, 6, 0, tzinfo=UTC)
    store = FileTokenStore(tmp_path / "token.json")
    transport = _FakeTransport(payload)
    auth = FyersAuthService(
        app_id=settings.fyers_app_id,
        secret_key=settings.fyers_secret_key,
        redirect_uri="https://trade.fyers.in/api-login/redirect-uri/index.html",
        plan=FyersPlan.STANDARD,
        token_store=store,
        transport=transport,
        now_fn=lambda: now,
    )
    store.save(
        FyersTokenRecord(
            access_token=SecretStr("DUMMY_TOK"),
            created_at_utc=now,
            expires_at_utc=now + timedelta(hours=12),
            plan=FyersPlan.STANDARD,
            app_id_fingerprint=_fingerprint(settings.fyers_app_id),
        )
    )
    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:RELIANCE",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="RELIANCE",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:RELIANCE-EQ"},
                    ),
                ),
            )
        ]
    )
    limiter = MultiWindowRateLimiter(rate_limit_policy_for_plan(FyersPlan.STANDARD))
    client = FyersRestClient(
        auth_service=auth,
        transport=transport,
        rate_limiter=limiter,
        max_retries=0,
        now_fn=lambda: now,
    )
    provider = FyersHistoricalDataProvider(
        client=client,
        auth_service=auth,
        registry=reg,
        calendar=calendar,
        allow_unverified_daily_fallback=allow_unverified_daily_fallback,
    )
    return settings, provider, reg


@pytest.mark.integration
def test_fyers_daily_fallback_strictly_gated_and_post_close_flagged(tmp_path: Path) -> None:
    day_epoch = int(datetime(2025, 10, 20, 0, 0, tzinfo=UTC).timestamp())
    payload_1d = {"s": "ok", "candles": [[day_epoch, 2500.0, 2510.0, 2490.0, 2505.0, 10000]]}

    # 1. Missing authoritative calendar coverage blocks default 1D fallback loudly
    _, strict_provider, _ = _make_provider_and_env(
        tmp_path / "strict",
        payload=payload_1d,
        calendar=None,
        allow_unverified_daily_fallback=False,
    )
    with pytest.raises(InvalidHistoryRequestError, match="Authoritative ExchangeCalendar"):
        strict_provider.fetch_historical_candles(
            HistoricalCandleRequest(
                instrument_id="NSE:EQ:RELIANCE",
                timeframe=Timeframe.D1,
                start_time_utc=datetime(2025, 10, 20, 0, 0, tzinfo=UTC),
                end_time_utc=datetime(2025, 10, 21, 0, 0, tzinfo=UTC),
            )
        )

    # 2. Explicit diagnostic opt-in tags UNVERIFIED_CALENDAR_DATE rather than hiding provenance
    _, diag_provider, _ = _make_provider_and_env(
        tmp_path / "diag", payload=payload_1d, calendar=None, allow_unverified_daily_fallback=True
    )
    diag_resp = diag_provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.D1,
            start_time_utc=datetime(2025, 10, 20, 0, 0, tzinfo=UTC),
            end_time_utc=datetime(2025, 10, 21, 0, 0, tzinfo=UTC),
        )
    )
    assert DataQualityFlag.UNVERIFIED_CALENDAR_DATE.value in diag_resp.candles["quality_flags"][0]
    assert (
        diag_resp.candles["timestamp_provenance"][0] == "fyers:1d:unverified_default_nse_fallback"
    )

    # 3. Verified closed holiday with returned 1D bar rejected cleanly
    closed_cal = ExchangeCalendar.from_entries(
        [TradingDayEntry(trading_date=date(2025, 10, 20), is_trading_day=False, note="Holiday")]
    )
    _, hol_provider, _ = _make_provider_and_env(
        tmp_path / "hol", payload=payload_1d, calendar=closed_cal
    )
    with pytest.raises(ProviderResponseError, match="verified closed date"):
        hol_provider.fetch_historical_candles(
            HistoricalCandleRequest(
                instrument_id="NSE:EQ:RELIANCE",
                timeframe=Timeframe.D1,
                start_time_utc=datetime(2025, 10, 20, 0, 0, tzinfo=UTC),
                end_time_utc=datetime(2025, 10, 21, 0, 0, tzinfo=UTC),
            )
        )

    # 4. Empirical 1m post-close bar (15:30 IST = 10:00 UTC) flagged POST_CLOSE_SESSION & kept raw
    cal_open = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2025, 10, 20), is_trading_day=True, session=SessionSchedule()
            )
        ]
    )
    ep_reg = int(datetime(2025, 10, 20, 9, 59, tzinfo=UTC).timestamp())
    ep_pc = int(datetime(2025, 10, 20, 10, 0, tzinfo=UTC).timestamp())
    _, m1_provider, _ = _make_provider_and_env(
        tmp_path / "m1",
        payload={
            "s": "ok",
            "candles": [
                [ep_reg, 2500.0, 2501.0, 2499.0, 2500.5, 500],
                [ep_pc, 2500.5, 2500.5, 2500.5, 2500.5, 10],
            ],
        },
        calendar=cal_open,
    )
    m1_resp = m1_provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2025, 10, 20, 9, 59, tzinfo=UTC),
            end_time_utc=datetime(2025, 10, 20, 10, 2, tzinfo=UTC),
        )
    )
    assert m1_resp.candles.height == 2
    assert DataQualityFlag.POST_CLOSE_SESSION.value in m1_resp.candles["quality_flags"][1]
    assert m1_resp.validation_report.issue_counts == {
        "OUTSIDE_SESSION_BOUNDS": 1,
        "UNRESOLVED_CLOSING_AUCTION": 1,
    }


@pytest.mark.integration
def test_planner_enforces_lifecycle_termination_and_verified_calendar(tmp_path: Path) -> None:
    repo = ReferenceDataRepository(tmp_path / "ref.sqlite")
    bundle = build_synthetic_reference_fixture_bundle()
    repo.import_bundle(bundle)
    snap = repo.create_snapshot()
    cal = repo.load_calendar()

    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                schema_version="1.1.0",
                instrument_id="NSE:EQ:SYNTHOLD",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTHOLD",
                settlement_type=SettlementType.PHYSICAL,
                listing_date=date(2020, 1, 1),
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:SYNTHOLD-EQ"},
                    ),
                ),
                lifecycle_events=bundle.lifecycle_events,
            )
        ]
    )
    caps = ProviderCapabilities(
        provider_name="fyers",
        supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
        supported_instrument_types=frozenset({InstrumentType.EQUITY}),
        max_intraday_days_per_request=100,
        max_daily_days_per_request=366,
    )
    planner = IngestionPlanner()
    resolver = RegistrySymbolResolver(reg, provider_name="fyers")

    # Request spanning permanent delisting date (2025-10-15) rejected
    with pytest.raises(InvalidSymbolError, match="permanently delisted"):
        planner.build_plan(
            spec=IngestionPlanSpec(
                dataset_id="synth_ds",
                dataset_version="v1",
                provider="fyers",
                instrument_ids=("NSE:EQ:SYNTHOLD",),
                timeframe=Timeframe.D1,
                start_time_utc=datetime(2025, 10, 14, 0, 0, tzinfo=UTC),
                end_time_utc=datetime(2025, 10, 17, 0, 0, tzinfo=UTC),
                as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            ),
            capabilities=caps,
            registry=reg,
            symbol_resolver=resolver,
            reference_snapshot_id=snap.snapshot_id,
        )

    # Verified calendar gate blocks missing dates when require_verified_calendar=True
    with pytest.raises(InvalidHistoryRequestError, match="Missing ExchangeCalendar coverage"):
        planner.build_plan(
            spec=IngestionPlanSpec(
                dataset_id="synth_ds",
                dataset_version="v1",
                provider="fyers",
                instrument_ids=("NSE:EQ:SYNTHOLD",),
                timeframe=Timeframe.D1,
                start_time_utc=datetime(2025, 10, 20, 0, 0, tzinfo=UTC),
                end_time_utc=datetime(2025, 10, 25, 0, 0, tzinfo=UTC),
                as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            ),
            capabilities=caps,
            registry=reg,
            symbol_resolver=resolver,
            calendar=cal,
            require_verified_calendar=True,
        )

    # Governance status never reads authoritative_research_ready while unverified/synthetic
    gov = GovernanceStatus(reference_snapshot_id=snap.snapshot_id)
    assert gov.is_authoritative_research_ready is False


@pytest.mark.integration
def test_lease_expiration_before_silver_commit_fenced_non_destructively(tmp_path: Path) -> None:
    """Section 11 audit regression: stale worker staging must abort BEFORE Silver move/commit."""
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2026, 1, 2), is_trading_day=True, session=SessionSchedule()
            )
        ]
    )
    ep_1 = int(datetime(2026, 1, 2, 3, 45, tzinfo=UTC).timestamp())
    settings, provider, reg = _make_provider_and_env(
        tmp_path,
        payload={"s": "ok", "candles": [[ep_1, 100.0, 101.0, 99.0, 100.5, 500]]},
        calendar=cal,
    )
    ops_db = IngestionOpsDatabase(settings.resolved_ingestion_ops_db_path)
    job_store = SQLiteJobStore(ops_db)
    warehouse = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))

    caps = provider.capabilities
    plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="lease_fence_ds",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:RELIANCE",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 1, 2, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2026, 1, 2, 3, 46, tzinfo=UTC),
            as_of_utc=datetime(2026, 1, 3, 0, 0, tzinfo=UTC),
        ),
        capabilities=caps,
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    job_store.persist_plan(plan)
    target_job_id = plan.jobs[0].job_id

    sim_clock = [datetime(2026, 3, 10, 6, 0, tzinfo=UTC)]

    def _steal_lease_during_staging(stage: str) -> None:
        if stage == "after_staging_write":
            # Worker 1 stalls past its renewed lease while staging; Worker 2 steals lease_token=2.
            sim_clock[0] = sim_clock[0] + timedelta(seconds=600)
            recovered = job_store.recover_abandoned_jobs(now_utc=sim_clock[0], retry_delay_s=0.0)
            assert any(j.job_id == target_job_id for j in recovered)
            claimed_w2 = job_store.claim_next_job(
                worker_id="worker-2", lease_seconds=300, now_utc=sim_clock[0]
            )
            assert claimed_w2 is not None
            assert claimed_w2.lease_token == 2

    orch = IngestionOrchestrator(
        settings=settings,
        job_store=job_store,
        warehouse=warehouse,
        provider=provider,
        registry=reg,
        calendar=cal,
        provider_is_mocked=True,
        now_fn=lambda: sim_clock[0],
        warehouse_fault_hook=_steal_lease_during_staging,
        enforce_single_worker_lock=False,
    )

    with pytest.raises(InvalidJobTransitionError):
        orch.run_next_job(worker_id="worker-1", plan_id=plan.plan_id)

    # Worker 1 MUST NOT have moved Parquet files into silver/ or committed a batch
    snap = warehouse.catalog.get_dataset_snapshot("lease_fence_ds", "v1")
    assert snap is None or snap.manifest_count == 0
    assert (
        warehouse.catalog.find_committed_batch_by_idempotency_key(
            dataset_id="lease_fence_ds",
            dataset_version="v1",
            write_idempotency_key=IngestionOrchestrator.write_idempotency_key_for_job(plan.jobs[0]),
        )
        is None
    )
    silver_dir = settings.resolved_warehouse_root / "silver"
    assert not list(silver_dir.rglob("*.parquet")) if silver_dir.exists() else True

    # Worker 2 retains clean ownership (lease_token == 2)
    current = job_store.get_job(target_job_id)
    assert current.lease_owner == "worker-2"
    assert current.lease_token == 2
