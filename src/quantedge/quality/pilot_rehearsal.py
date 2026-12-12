"""Offline end-to-end rehearsal workflow for the Phase 1C.5A controlled FYERS pilot.

Executes the full 20-trading-session pilot pipeline strictly against deterministic
synthetic reference fixtures and an in-process mocked FYERS HTTP transport:
  1. Synthetic 20-trading-day calendar + 6-instrument registry + ReferenceSnapshot.
  2. Strict preflight check verifying real-provider & governance locks stay active
     for real runs while allowing bounded mocked rehearsal (`is_mocked_rehearsal=True`).
  3. Deterministic `1m` & `1d` planning (`IngestionPlanner`) + persistent SQLite jobs
     & rate limiter + `IngestionOrchestrator` execution with mocked transport (including
     one synthetic `15:30 IST` post-close candle & index null-volume semantics).
  4. Abort-condition evaluation (`max_quarantine_rate_pct`, auth, quota, failures).
  5. Raw Silver sealing (`v1`) + `QualityReportStore` persistence (`1m` & `1d`).
  6. Bounded-memory compaction (`v1 -> v1_compacted`), logical equivalence verification,
     lineage/governance preservation checks, and fresh `QualityReportStore` generation.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Literal

import polars as pl
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from quantedge.core.config import AppSettings, FyersPlan
from quantedge.ingestion import (
    FileAuthStateStore,
    FileTokenStore,
    FyersAuthService,
    FyersHistoricalDataProvider,
    FyersRestClient,
    HttpResponse,
    IngestionOpsDatabase,
    IngestionOrchestrator,
    JobStatus,
    PersistentSQLiteRateLimiter,
    SQLiteJobStore,
    rate_limit_policy_for_plan,
)
from quantedge.ingestion.contracts import HistoricalCandleRequest, HistoricalCandleResponse
from quantedge.ingestion.pilot import (
    ControlledPilotSpec,
    FyersGovernanceChecklistItem,
    FyersGovernancePermissionKey,
    PilotPreflightReport,
    evaluate_pilot_preflight,
    fyers_approval_mapping_checklist,
    load_pilot_spec,
    map_fyers_checklist_to_source_governance,
)
from quantedge.market_data import (
    CANDLE_SCHEMA_VERSION,
    IST,
    AdjustmentStatus,
    CalendarDayStatus,
    ExchangeCalendar,
    SessionSchedule,
    Timeframe,
    TradingDayEntry,
)
from quantedge.quality.contracts import DatasetReconciliationReport, QualityReportRevisionEntry
from quantedge.quality.reconciler import reconcile_dataset_coverage
from quantedge.quality.report_store import QualityReportStore
from quantedge.reference_data import (
    ReferenceDataRepository,
    SourceGovernanceRecord,
    build_synthetic_reference_fixture_bundle,
)
from quantedge.reference_data.contracts import ProviderFindingStatus
from quantedge.storage import (
    CompactionOutcome,
    CompactionPolicyConfig,
    CompactionResult,
    DatasetSnapshot,
    GovernanceStatus,
    HistoricalWarehouse,
    IntegrityCheckMode,
    WarehouseConfig,
    compact_sealed_dataset,
)


class _LegacySyntheticPilotProvider(FyersHistoricalDataProvider):
    """Preserve the mixed-asset legacy fixture with exclusively mocked responses."""

    def fetch_historical_candles(
        self, request: HistoricalCandleRequest
    ) -> HistoricalCandleResponse:
        response = super().fetch_historical_candles(request)
        return (
            replace(
                response,
                candles=response.candles.with_columns(
                    pl.lit(AdjustmentStatus.UNVERIFIED.value).alias("adjustment_status"),
                    pl.lit(CANDLE_SCHEMA_VERSION).alias("schema_version"),
                ),
            )
            if response.candles.height
            else response
        )


def map_fyers_checklist_to_governance(
    items: Sequence[FyersGovernanceChecklistItem],
    *,
    base: GovernanceStatus | None = None,
    reference_snapshot_id: str | None = None,
    contains_synthetic_reference_data: bool = True,
) -> tuple[GovernanceStatus, SourceGovernanceRecord]:
    """Derive `GovernanceStatus` and `SourceGovernanceRecord` strictly from attested items."""
    by_key = {item.permission_key: item for item in items}

    def _is_ok(key: FyersGovernancePermissionKey) -> bool:
        item = by_key.get(key)
        return (
            item is not None
            and item.verified
            and item.finding_status != ProviderFindingStatus.DENIED
        )

    local_ok = _is_ok(FyersGovernancePermissionKey.LOCAL_HISTORICAL_STORAGE)
    retention_ok = _is_ok(FyersGovernancePermissionKey.RETENTION_POST_SUBSCRIPTION_EXPIRY)
    research_ok = _is_ok(FyersGovernancePermissionKey.PERSONAL_BACKTESTING_AND_ML)
    cloud_ok = _is_ok(FyersGovernancePermissionKey.PRIVATE_CLOUD_STORAGE)
    raw_ok = _is_ok(FyersGovernancePermissionKey.RAW_PRICE_AVAILABILITY)
    ca_ok = _is_ok(FyersGovernancePermissionKey.CORPORATE_ACTION_ADJUSTMENT_METHOD)
    vol_ok = _is_ok(FyersGovernancePermissionKey.HISTORICAL_VOLUME_ADJUSTMENT)

    licensing_verified = local_ok and retention_ok and research_ok
    seed = base or GovernanceStatus()

    storage_gov = GovernanceStatus(
        fyers_licensing_verified=licensing_verified and seed.fyers_licensing_verified
        if seed.fyers_licensing_verified
        else licensing_verified,
        cash_dividend_adjustment_verified=ca_ok and vol_ok,
        raw_execution_prices_available=raw_ok,
        historical_constituents_verified=seed.historical_constituents_verified,
        official_nse_calendar_verified=seed.official_nse_calendar_verified,
        provider_revisions_supported=True,
        reference_snapshot_id=(
            reference_snapshot_id
            if reference_snapshot_id is not None
            else seed.reference_snapshot_id
        ),
        contains_synthetic_reference_data=contains_synthetic_reference_data,
        notes=(
            f"FYERS checklist evaluated ({sum(1 for i in by_key.values() if i.verified)}/"
            f"{len(fyers_approval_mapping_checklist())} items verified); "
            f"private_cloud_verified={cloud_ok}.",
        ),
    )
    return storage_gov, map_fyers_checklist_to_source_governance(items)


def build_synthetic_pilot_calendar(
    *, start_date: date = date(2025, 10, 1), trading_sessions_target: int = 20
) -> tuple[ExchangeCalendar, date, date]:
    """Build deterministic verified NSE-like synthetic calendar with explicit holidays."""
    sched = SessionSchedule()
    entries: list[TradingDayEntry] = []
    trading_days: list[date] = []
    # Fixed deterministic synthetic holiday for explicit non-trading coverage verification
    synthetic_holidays = {date(2025, 10, 2), date(2025, 10, 21)}
    cursor = start_date
    while len(trading_days) < trading_sessions_target:
        if cursor.weekday() >= 5:
            entries.append(
                TradingDayEntry(
                    trading_date=cursor,
                    is_trading_day=False,
                    day_status=CalendarDayStatus.KNOWN_CLOSED_WEEKEND,
                    note="Synthetic weekend closure",
                )
            )
        elif cursor in synthetic_holidays:
            entries.append(
                TradingDayEntry(
                    trading_date=cursor,
                    is_trading_day=False,
                    day_status=CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
                    note="Synthetic holiday closure",
                )
            )
        else:
            entries.append(
                TradingDayEntry(
                    trading_date=cursor,
                    is_trading_day=True,
                    day_status=CalendarDayStatus.VERIFIED_TRADING,
                    session=sched,
                )
            )
            trading_days.append(cursor)
        cursor += timedelta(days=1)

    end_date = cursor - timedelta(days=1)
    return ExchangeCalendar.from_entries(entries), trading_days[0], end_date


class _SyntheticPilotMockTransport:
    """In-process mocked FYERS `/data/history` transport generating synthetic OHLCV."""

    def __init__(
        self,
        *,
        trading_days: tuple[date, ...],
        symbol_base_prices: Mapping[str, float],
        index_symbols: frozenset[str],
        inject_post_close_symbol: str = "NSE:RELIANCE-EQ",
    ) -> None:
        self._trading_days = trading_days
        self._base_prices = dict(symbol_base_prices)
        self._index_symbols = index_symbols
        self._inject_post_close_symbol = inject_post_close_symbol
        self.calls: list[dict[str, Any]] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, str | int] | None = None,
        json_body: Mapping[str, object] | None = None,
        timeout_s: float = 15.0,
    ) -> HttpResponse:
        del headers, json_body, timeout_s
        self.calls.append({"method": method, "url": url, "params": dict(params or {})})
        p = dict(params or {})
        fyers_sym = str(p.get("symbol", ""))
        resolution = str(p.get("resolution", ""))
        range_from = int(p.get("range_from", 0))
        range_to = int(p.get("range_to", 0))
        base = self._base_prices.get(fyers_sym, 1000.0)
        is_index = fyers_sym in self._index_symbols
        post_close_injected = False

        rows: list[list[float | int]] = []
        for day_idx, d in enumerate(self._trading_days):
            if resolution == "1D":
                day_epoch = int(datetime(d.year, d.month, d.day, 0, 0, tzinfo=UTC).timestamp())
                if range_from <= day_epoch <= range_to:
                    px = round(base + day_idx * 1.25, 2)
                    vol = 0 if is_index else 250_000 + day_idx * 1_000
                    rows.append([day_epoch, px, px + 8.5, px - 6.0, px + 2.5, vol])
            elif resolution == "1":
                open_dt_utc = datetime.combine(d, time(9, 15), tzinfo=IST).astimezone(UTC)
                for minute in range(375):
                    bar_utc = open_dt_utc + timedelta(minutes=minute)
                    epoch_s = int(bar_utc.timestamp())
                    if range_from <= epoch_s <= range_to:
                        px = round(base + (day_idx * 0.5) + (minute % 25) * 0.1, 2)
                        vol = 0 if is_index else 1_200 + (minute % 50) * 10
                        rows.append([epoch_s, px, px + 1.0, px - 0.75, px + 0.25, vol])
                if (
                    fyers_sym == self._inject_post_close_symbol
                    and day_idx == 0
                    and not post_close_injected
                ):
                    post_utc = datetime.combine(d, time(15, 30), tzinfo=IST).astimezone(UTC)
                    post_epoch = int(post_utc.timestamp())
                    if range_from <= post_epoch <= range_to:
                        rows.append([post_epoch, base, base + 0.5, base - 0.5, base, 50])
                        post_close_injected = True

        status_flag = "ok" if rows else "no_data"
        return HttpResponse(
            status_code=200,
            headers={},
            body_text=json.dumps({"s": status_flag, "candles": rows}),
        )


class PilotRehearsalResult(BaseModel):
    """Structured result emitted after running mocked end-to-end 20-session pilot rehearsal."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pilot_name: str
    is_mocked_rehearsal: Literal[True] = Field(default=True)
    real_preflight_blocked: bool
    real_preflight_blocking_reasons: tuple[str, ...]
    mocked_preflight: PilotPreflightReport
    planned_jobs_total: int = Field(ge=0)
    http_attempts_used: int = Field(ge=0)
    max_http_attempts: int = Field(ge=1)
    quarantined_rows_total: int = Field(ge=0)
    returned_rows_total: int = Field(ge=0)
    quarantine_rate_pct: float = Field(ge=0.0)
    abort_triggered: bool
    abort_reasons: tuple[str, ...]
    raw_snapshot: DatasetSnapshot
    raw_m1_report: DatasetReconciliationReport
    raw_d1_report: DatasetReconciliationReport
    raw_m1_revision: QualityReportRevisionEntry
    raw_d1_revision: QualityReportRevisionEntry
    compaction_result: CompactionResult
    compacted_snapshot: DatasetSnapshot
    compacted_m1_report: DatasetReconciliationReport
    compacted_d1_report: DatasetReconciliationReport
    compacted_m1_revision: QualityReportRevisionEntry
    compacted_d1_revision: QualityReportRevisionEntry


def _write_synthetic_token(token_path: Path, now_utc: datetime, app_id: str) -> None:
    token_path.parent.mkdir(parents=True, exist_ok=True)
    token_path.write_text(
        json.dumps(
            {
                "access_token": "SYNTHETIC_DUMMY_PILOT_TOKEN",
                "created_at_utc": now_utc.isoformat(),
                "expires_at_utc": (now_utc + timedelta(hours=12)).isoformat(),
                "plan": "standard",
                "app_id_fingerprint": hashlib.sha256(app_id.encode("utf-8")).hexdigest()[:12],
            }
        ),
        encoding="utf-8",
    )
    token_path.chmod(0o600)


def rehearse_controlled_pilot(
    workspace_dir: Path,
    *,
    pilot_config_path: Path = Path("configs/pilot_fyers_standard.toml"),
    compaction_policy: CompactionPolicyConfig | None = None,
) -> PilotRehearsalResult:
    """Rehearse the complete 20-trading-session FYERS pilot offline inside `workspace_dir`.

    Never makes external network calls, never inspects `.env` or `secrets/`, and
    verifies both that unapproved real-provider execution remains blocked and that
    synthetic mocked execution -> Silver -> sealing -> compaction -> equivalence ->
    quality reconciliation completes cleanly.
    """
    spec: ControlledPilotSpec = load_pilot_spec(pilot_config_path)
    cal, start_d, end_d = build_synthetic_pilot_calendar(
        start_date=date(2025, 10, 1),
        trading_sessions_target=spec.trading_sessions_target,
    )
    trading_days = tuple(d for d in cal.verified_trading_dates() if start_d <= d <= end_d)
    reg = spec.build_instrument_registry(effective_from=date(2020, 1, 1))

    sim_now = [datetime.combine(end_d, time(18, 0), tzinfo=IST).astimezone(UTC)]
    token_path = workspace_dir / "mock_secrets" / "fyers_token.json"
    dummy_app_id = "DUMMY_PILOT_APP-100"
    _write_synthetic_token(token_path, sim_now[0], dummy_app_id)

    settings = AppSettings(
        data_dir=workspace_dir / "data",
        reports_dir=workspace_dir / "reports",
        warehouse_root=workspace_dir / "warehouse",
        ingestion_ops_db_path=workspace_dir / "ops" / "ingestion_ops.sqlite",
        reference_db_path=workspace_dir / "reference" / "reference_data.sqlite",
        fyers_app_id=SecretStr(dummy_app_id),
        fyers_secret_key=SecretStr("DUMMY_PILOT_SECRET"),
        fyers_redirect_uri="https://trade.fyers.in/api-login/redirect-uri/index.html",
        fyers_token_file=token_path,
        fyers_max_retries=0,
        fyers_rate_limit_rps=spec.rate_limit_per_second,
        fyers_rate_limit_rpm=spec.rate_limit_per_minute,
        fyers_rate_limit_rpd=spec.rate_limit_per_day,
        warehouse_instrument_buckets=8,
        ingestion_allow_real_provider_execution=False,
        ingestion_allow_real_provider_archival=False,
    )

    ref_repo = ReferenceDataRepository(settings.resolved_reference_db_path)
    ref_repo.import_bundle(build_synthetic_reference_fixture_bundle())
    ref_snap = ref_repo.create_snapshot()
    gov_policies = ref_repo.load_governance_policies()

    base_prices: dict[str, float] = {
        "NSE:RELIANCE-EQ": 2900.0,
        "NSE:TCS-EQ": 4050.0,
        "NSE:HDFCBANK-EQ": 1680.0,
        "NSE:SBIN-EQ": 790.0,
        "NSE:INFY-EQ": 1820.0,
        "NSE:NIFTY50-INDEX": 24800.0,
    }
    index_syms = frozenset(
        inst.fyers_symbol for inst in spec.instruments if inst.instrument_type.value == "INDEX"
    )
    transport = _SyntheticPilotMockTransport(
        trading_days=trading_days,
        symbol_base_prices=base_prices,
        index_symbols=index_syms,
    )

    ops_db = IngestionOpsDatabase(settings.resolved_ingestion_ops_db_path)
    job_store = SQLiteJobStore(ops_db)

    def _advance_clock(sec: float) -> None:
        sim_now[0] = sim_now[0] + timedelta(seconds=sec)

    limiter = PersistentSQLiteRateLimiter(
        db=ops_db,
        policy=rate_limit_policy_for_plan(
            FyersPlan.STANDARD,
            rps_override=spec.rate_limit_per_second,
            rpm_override=spec.rate_limit_per_minute,
            rpd_override=spec.rate_limit_per_day,
        ),
        provider=spec.provider,
        wall_clock_fn=lambda: sim_now[0],
        sleep_fn=_advance_clock,
    )
    auth = FyersAuthService(
        app_id=settings.fyers_app_id,
        secret_key=settings.fyers_secret_key,
        redirect_uri=settings.fyers_redirect_uri,
        plan=settings.fyers_plan,
        token_store=FileTokenStore(token_path),
        auth_state_store=FileAuthStateStore(workspace_dir / "mock_secrets" / "state.json"),
        transport=transport,
        now_fn=lambda: sim_now[0],
    )
    client = FyersRestClient(
        auth_service=auth,
        transport=transport,
        rate_limiter=limiter,
        max_retries=0,
        jitter_fn=lambda _cap: 0.0,
        sleep_fn=_advance_clock,
        now_fn=lambda: sim_now[0],
    )
    provider = _LegacySyntheticPilotProvider(
        client=client,
        auth_service=auth,
        registry=reg,
        plan=settings.fyers_plan,
        calendar=cal,
    )

    auth_state = auth.auth_state()
    checklist = fyers_approval_mapping_checklist()

    # Verify real-provider preflight MUST remain blocked before running mocked rehearsal
    real_preflight = evaluate_pilot_preflight(
        spec,
        settings=settings,
        calendar=cal,
        registry=reg,
        capabilities=provider.capabilities,
        auth_state=auth_state,
        rate_limiter=limiter,
        governance_checklist=checklist,
        reference_snapshot_id=ref_snap.snapshot_id,
        start_date_ist=start_d,
        end_date_ist=end_d,
        as_of_utc=sim_now[0],
        is_mocked_rehearsal=False,
    )

    mocked_preflight = evaluate_pilot_preflight(
        spec,
        settings=settings,
        calendar=cal,
        registry=reg,
        capabilities=provider.capabilities,
        auth_state=auth_state,
        rate_limiter=limiter,
        governance_checklist=checklist,
        reference_snapshot_id=ref_snap.snapshot_id,
        start_date_ist=start_d,
        end_date_ist=end_d,
        as_of_utc=sim_now[0],
        is_mocked_rehearsal=True,
    )
    if not mocked_preflight.cleared_to_run:
        raise RuntimeError(
            f"Mocked pilot preflight unexpectedly blocked: {mocked_preflight.blocking_reasons}"
        )

    wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
    orch = IngestionOrchestrator(
        settings=settings,
        job_store=job_store,
        warehouse=wh,
        provider=provider,
        registry=reg,
        calendar=cal,
        provider_is_mocked=True,
        backoff_base_s=1.0,
        jitter_fn=lambda _cap: 0.0,
        now_fn=lambda: sim_now[0],
    )

    for plan in mocked_preflight.planned_plans:
        job_store.persist_plan(plan, created_at_utc=sim_now[0])
        orch.run_plan(plan_id=plan.plan_id, worker_id="pilot-rehearsal-worker")

    all_jobs = job_store.list_jobs()
    http_attempts_used = len(transport.calls)
    quarantined_total = sum(j.quarantined_rows for j in all_jobs)
    returned_total = sum(j.returned_rows for j in all_jobs)
    quar_pct = (quarantined_total / returned_total * 100.0) if returned_total > 0 else 0.0
    perm_failed = sum(1 for j in all_jobs if j.status == JobStatus.PERMANENTLY_FAILED)
    auth_blocked = sum(1 for j in all_jobs if j.status == JobStatus.AUTH_BLOCKED)

    abort_reasons: list[str] = []
    if http_attempts_used > spec.max_http_attempts:
        abort_reasons.append(
            f"HTTP attempts ({http_attempts_used}) exceeded max_http_attempts "
            f"({spec.max_http_attempts})."
        )
    if spec.abort_conditions.abort_on_auth_failure and auth_blocked > 0:
        abort_reasons.append(f"{auth_blocked} job(s) blocked by authentication failure.")
    if perm_failed >= spec.abort_conditions.max_consecutive_provider_failures:
        abort_reasons.append(f"{perm_failed} job(s) permanently failed.")
    if quar_pct > spec.abort_conditions.max_quarantine_rate_pct:
        max_q = spec.abort_conditions.max_quarantine_rate_pct
        abort_reasons.append(f"Quarantine rate {quar_pct:.2f}% exceeds {max_q}%.")

    raw_snap = wh.seal_dataset(dataset_id=spec.dataset_id, dataset_version=spec.dataset_version)
    inst_ids = tuple(entry.instrument_id for entry in spec.instruments)
    report_store = QualityReportStore(settings.resolved_warehouse_root)

    raw_m1 = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id=spec.dataset_id,
        dataset_version=spec.dataset_version,
        instrument_ids=inst_ids,
        timeframe=Timeframe.M1,
        start_date=start_d,
        end_date=end_d,
        as_of_utc=sim_now[0],
        job_store=job_store,
        reference_snapshot=ref_snap,
        governance_policies=gov_policies,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        contains_synthetic_data=True,
    )
    raw_d1 = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id=spec.dataset_id,
        dataset_version=spec.dataset_version,
        instrument_ids=inst_ids,
        timeframe=Timeframe.D1,
        start_date=start_d,
        end_date=end_d,
        as_of_utc=sim_now[0],
        job_store=job_store,
        reference_snapshot=ref_snap,
        governance_policies=gov_policies,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        contains_synthetic_data=True,
    )
    raw_m1_rev = report_store.save_report(raw_m1)
    raw_d1_rev = report_store.save_report(raw_d1)

    compact_policy = compaction_policy or CompactionPolicyConfig(
        target_file_size_bytes=4 * 1024 * 1024,
        min_eligible_file_count=2,
        max_input_batch_bytes=32 * 1024 * 1024,
        max_memory_budget_bytes=256 * 1024 * 1024,
    )
    comp_res = compact_sealed_dataset(
        wh,
        dataset_id=spec.dataset_id,
        source_version=spec.dataset_version,
        destination_version=spec.compacted_version,
        policy=compact_policy,
        registry=reg,
        calendar=cal,
    )
    if (
        comp_res.outcome != CompactionOutcome.COMPACTED_AND_SEALED
        or comp_res.destination_snapshot is None
    ):
        raise RuntimeError(f"Expected compacted & sealed dataset, got {comp_res.outcome.value}.")

    comp_m1 = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id=spec.dataset_id,
        dataset_version=spec.compacted_version,
        instrument_ids=inst_ids,
        timeframe=Timeframe.M1,
        start_date=start_d,
        end_date=end_d,
        as_of_utc=sim_now[0],
        job_store=job_store,
        reference_snapshot=ref_snap,
        governance_policies=gov_policies,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        contains_synthetic_data=True,
    )
    comp_d1 = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id=spec.dataset_id,
        dataset_version=spec.compacted_version,
        instrument_ids=inst_ids,
        timeframe=Timeframe.D1,
        start_date=start_d,
        end_date=end_d,
        as_of_utc=sim_now[0],
        job_store=job_store,
        reference_snapshot=ref_snap,
        governance_policies=gov_policies,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        contains_synthetic_data=True,
    )
    comp_m1_rev = report_store.save_report(comp_m1)
    comp_d1_rev = report_store.save_report(comp_d1)

    return PilotRehearsalResult(
        pilot_name=spec.pilot_name,
        real_preflight_blocked=not real_preflight.cleared_to_run,
        real_preflight_blocking_reasons=real_preflight.blocking_reasons,
        mocked_preflight=mocked_preflight,
        planned_jobs_total=mocked_preflight.planned_jobs_total,
        http_attempts_used=http_attempts_used,
        max_http_attempts=spec.max_http_attempts,
        quarantined_rows_total=quarantined_total,
        returned_rows_total=returned_total,
        quarantine_rate_pct=quar_pct,
        abort_triggered=(len(abort_reasons) > 0),
        abort_reasons=tuple(abort_reasons),
        raw_snapshot=raw_snap,
        raw_m1_report=raw_m1,
        raw_d1_report=raw_d1,
        raw_m1_revision=raw_m1_rev,
        raw_d1_revision=raw_d1_rev,
        compaction_result=comp_res,
        compacted_snapshot=comp_res.destination_snapshot,
        compacted_m1_report=comp_m1,
        compacted_d1_report=comp_d1,
        compacted_m1_revision=comp_m1_rev,
        compacted_d1_revision=comp_d1_rev,
    )
