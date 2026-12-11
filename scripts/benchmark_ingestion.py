"""Bounded synthetic ingestion orchestration benchmark (Phase 1C.2).

Measures provider-style chunked planning, job persistence/claiming, persistent SQLite
rate-limit reservation overhead, end-to-end mocked ingestion throughput (with Bronze JSON
archival + canonical Silver ZSTD Parquet commits), Parquet/Bronze file counts, peak memory,
and restart/recovery time on Apple Silicon M2 (8 GB RAM).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import resource
import tempfile
import time
import tracemalloc
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from quantedge.core import AppSettings
from quantedge.core.config import FyersPlan
from quantedge.ingestion import (
    FileAuthStateStore,
    FileTokenStore,
    FyersAuthService,
    FyersHistoricalDataProvider,
    FyersRestClient,
    HttpResponse,
    HttpTransport,
    IngestionOpsDatabase,
    IngestionOrchestrator,
    IngestionPlanner,
    IngestionPlanSpec,
    JobStatus,
    PersistentSQLiteRateLimiter,
    ProviderCapabilities,
    QuotaAttemptOutcome,
    RateLimitPolicy,
    RegistrySymbolResolver,
    SQLiteJobStore,
)
from quantedge.market_data import (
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
from quantedge.storage import HistoricalWarehouse, WarehouseConfig


def _peak_rss_mib() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if platform.system() == "Darwin":
        return raw / (1024.0 * 1024.0)
    return raw / 1024.0


class _SyntheticChunkTransport(HttpTransport):
    """Generates deterministic 1m candles cleanly for any requested `[from, to]` chunk."""

    def __init__(self, *, trading_dates: list[date]) -> None:
        self._trading_dates = trading_dates
        self._bar_template: dict[date, list[list[float | int]]] = {}
        sched = SessionSchedule()
        for td in trading_dates:
            open_utc, _ = sched.bounds_utc(td)
            base_epoch = int(open_utc.timestamp())
            rows: list[list[float | int]] = []
            for minute in range(375):
                ep = base_epoch + minute * 60
                px = 100.0 + (minute % 25) * 0.25
                rows.append([ep, px, px + 0.5, px - 0.5, px + 0.1, 1000 + minute])
            self._bar_template[td] = rows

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
        _ = (method, url, headers, json_body, timeout_s)
        p = params or {}
        r_from = int(p["range_from"])
        r_to = int(p["range_to"])
        out: list[list[float | int]] = []
        for td in self._trading_dates:
            for row in self._bar_template[td]:
                ep = int(row[0])
                if r_from <= ep <= r_to:
                    out.append(row)
        return HttpResponse(
            status_code=200,
            body_text=json.dumps({"s": "ok", "candles": out}),
            headers={},
        )


def run_benchmark(*, instruments: int = 10, days: int = 20, window_days: int = 5) -> dict[str, Any]:
    """Run deterministic mocked chunked ingestion benchmark in an isolated temp workspace."""
    with tempfile.TemporaryDirectory(prefix="qe_ingest_bench_") as tmp:
        root = Path(tmp)
        wh_root = root / "wh"
        ops_path = root / "ingestion_ops.sqlite"
        token_path = root / "secrets" / "token.json"
        token_path.parent.mkdir(parents=True, exist_ok=True)
        sim_now = [datetime(2026, 12, 9, 6, 0, tzinfo=UTC)]
        token_path.write_text(
            json.dumps(
                {
                    "access_token": "SYNTH_BENCH_TOKEN",
                    "created_at_utc": sim_now[0].isoformat(),
                    "expires_at_utc": (sim_now[0] + timedelta(hours=12)).isoformat(),
                    "plan": "standard",
                    "app_id_fingerprint": hashlib.sha256(b"BENCH_APP").hexdigest()[:12],
                }
            ),
            encoding="utf-8",
        )
        token_path.chmod(0o600)

        def _advance(sec: float) -> None:
            sim_now[0] = sim_now[0] + timedelta(seconds=sec)

        # Build synthetic instrument registry & explicit trading calendar
        start_day = date(2026, 11, 1)
        trading_days = [start_day + timedelta(days=i) for i in range(days)]
        insts = [
            Instrument(
                instrument_id=f"NSE:EQ:SYNTH_{i:02d}",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol=f"SYNTH_{i:02d}",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": f"NSE:SYNTH_{i:02d}-EQ"},
                    ),
                ),
            )
            for i in range(instruments)
        ]
        reg = InstrumentRegistry(insts)
        sched = SessionSchedule()
        cal = ExchangeCalendar(
            [
                TradingDayEntry(trading_date=td, is_trading_day=True, session=sched)
                for td in trading_days
            ]
        )

        settings = AppSettings(
            data_dir=root / "data",
            reports_dir=root / "reports",
            warehouse_root=wh_root,
            ingestion_ops_db_path=ops_path,
            fyers_app_id=SecretStr("BENCH_APP"),
            fyers_secret_key=SecretStr("BENCH_SECRET"),
            fyers_redirect_uri="https://trade.fyers.in/api-login/redirect-uri/index.html",
            fyers_token_file=token_path,
            fyers_max_retries=0,
        )

        planner = IngestionPlanner()
        caps = ProviderCapabilities(
            provider_name="fyers",
            supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
            supported_instrument_types=frozenset({InstrumentType.EQUITY, InstrumentType.INDEX}),
            max_intraday_days_per_request=100,
            max_daily_days_per_request=366,
        )

        tracemalloc.start()

        # 1. Measure planning
        t0 = time.perf_counter()
        spec = IngestionPlanSpec(
            dataset_id="bench_ingest",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=tuple(inst.instrument_id for inst in insts),
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 11, 1, 3, 45, tzinfo=UTC),
            end_time_utc=datetime.combine(trading_days[-1], datetime.min.time(), tzinfo=UTC)
            + timedelta(hours=11),
            as_of_utc=sim_now[0],
            max_window_days=window_days,
        )
        plan = planner.build_plan(
            spec=spec,
            capabilities=caps,
            registry=reg,
            symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
        )
        planning_s = time.perf_counter() - t0

        # 2. Measure job persistence & claim micro-benchmark
        ops_db = IngestionOpsDatabase(ops_path)
        store = SQLiteJobStore(ops_db)
        t0 = time.perf_counter()
        store.persist_plan(plan, created_at_utc=sim_now[0])
        persist_s = time.perf_counter() - t0

        # Measure isolated claim overhead on temporary claim store
        claim_db = IngestionOpsDatabase(root / "claim_bench.sqlite")
        claim_store = SQLiteJobStore(claim_db)
        claim_store.persist_plan(plan, created_at_utc=sim_now[0])
        t0 = time.perf_counter()
        for _ in range(len(plan.jobs)):
            claimed_j = claim_store.claim_next_job(
                worker_id="claim-bench", lease_seconds=60, now_utc=sim_now[0]
            )
            if claimed_j is not None:
                claim_store.transition_job(
                    job_id=claimed_j.job_id,
                    target_status=JobStatus.COMPLETED,
                    worker_id="claim-bench",
                    now_utc=sim_now[0],
                    attempt_increment=1,
                )
        claim_cycle_s = time.perf_counter() - t0

        # 3. Measure isolated persistent quota reservation overhead across 50 slots
        quota_db = IngestionOpsDatabase(root / "quota_bench.sqlite")
        q_limiter = PersistentSQLiteRateLimiter(
            db=quota_db,
            policy=RateLimitPolicy(
                plan=FyersPlan.PRIME,
                requests_per_second=10_000.0,
                requests_per_minute=100_000,
                requests_per_day=500_000,
                provider_max_rps=10_000.0,
                provider_max_rpm=100_000,
                provider_max_rpd=500_000,
            ),
            wall_clock_fn=lambda: sim_now[0],
            sleep_fn=_advance,
        )
        t0 = time.perf_counter()
        for idx_q in range(50):
            slot = q_limiter.acquire(max_wait_s=1.0)
            q_limiter.finalize_reservation(
                slot, outcome=QuotaAttemptOutcome.CONFIRMED_RESPONSE, http_status=200
            )
            if idx_q % 5 == 4:
                _advance(0.001)
        quota_50_s = time.perf_counter() - t0

        # 4. End-to-end mocked orchestration throughput (chunked fetches + Bronze + Silver)
        warehouse = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        limiter = PersistentSQLiteRateLimiter(
            db=ops_db,
            policy=RateLimitPolicy(
                plan=FyersPlan.PRIME,
                requests_per_second=10_000.0,
                requests_per_minute=100_000,
                requests_per_day=500_000,
                provider_max_rps=10_000.0,
                provider_max_rpm=100_000,
                provider_max_rpd=500_000,
            ),
            wall_clock_fn=lambda: sim_now[0],
            sleep_fn=_advance,
        )
        transport = _SyntheticChunkTransport(trading_dates=trading_days)
        auth = FyersAuthService(
            app_id=settings.fyers_app_id,
            secret_key=settings.fyers_secret_key,
            redirect_uri=settings.fyers_redirect_uri,
            plan=FyersPlan.STANDARD,
            token_store=FileTokenStore(token_path),
            auth_state_store=FileAuthStateStore(root / "secrets" / "state.json"),
            transport=transport,
            now_fn=lambda: sim_now[0],
        )
        client = FyersRestClient(
            auth_service=auth,
            transport=transport,
            rate_limiter=limiter,
            max_retries=0,
            now_fn=lambda: sim_now[0],
            sleep_fn=_advance,
        )
        provider = FyersHistoricalDataProvider(
            client=client,
            auth_service=auth,
            registry=reg,
            plan=FyersPlan.STANDARD,
            calendar=cal,
        )
        orch = IngestionOrchestrator(
            settings=settings,
            job_store=store,
            warehouse=warehouse,
            provider=provider,
            registry=reg,
            calendar=cal,
            provider_is_mocked=True,
            now_fn=lambda: sim_now[0],
        )

        t0 = time.perf_counter()
        summary = orch.run_plan(
            plan_id=plan.plan_id, worker_id="bench-w1", max_jobs=len(plan.jobs) + 5
        )
        e2e_s = time.perf_counter() - t0

        # 5. Restart & recovery timing
        plan_status = store.get_plan_summary(plan.plan_id)
        t0 = time.perf_counter()
        restarted_ops = IngestionOpsDatabase(ops_path)
        restarted_store = SQLiteJobStore(restarted_ops)
        restarted_wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        restarted_orch = IngestionOrchestrator(
            settings=settings,
            job_store=restarted_store,
            warehouse=restarted_wh,
            provider=provider,
            registry=reg,
            calendar=cal,
            provider_is_mocked=True,
            now_fn=lambda: sim_now[0],
        )
        _ = restarted_orch.reconcile_interrupted_jobs(now_utc=sim_now[0])
        _ = restarted_wh.recover_interrupted_writes()
        restart_recovery_s = time.perf_counter() - t0

        _, heap_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        silver_parquets = list((wh_root / "silver").rglob("*.parquet"))
        bronze_jsons = list((wh_root / "bronze").rglob("*.json"))

        return {
            "hardware": {
                "platform": platform.platform(),
                "machine": platform.machine(),
                "python": platform.python_version(),
            },
            "workload": {
                "instruments": instruments,
                "days": days,
                "window_days": window_days,
                "jobs_planned": len(plan.jobs),
                "total_published_rows": plan_status.total_published_rows,
                "completed_jobs": summary.completed,
            },
            "timings_seconds": {
                "planning_s": round(planning_s, 4),
                "job_persist_s": round(persist_s, 4),
                "claim_and_transition_cycle_s": round(claim_cycle_s, 4),
                "quota_50_reservations_s": round(quota_50_s, 4),
                "quota_per_reservation_ms": round((quota_50_s / 50.0) * 1000.0, 3),
                "end_to_end_orchestration_s": round(e2e_s, 4),
                "restart_and_recovery_s": round(restart_recovery_s, 4),
            },
            "throughput": {
                "jobs_per_sec": round(summary.jobs_processed / e2e_s, 2) if e2e_s > 0 else 0.0,
                "rows_per_sec": (
                    round(plan_status.total_published_rows / e2e_s, 1) if e2e_s > 0 else 0.0
                ),
            },
            "artifacts": {
                "silver_parquet_files": len(silver_parquets),
                "bronze_json_files": len(bronze_jsons),
                "catalog_sqlite_kib": round(
                    settings.resolved_warehouse_catalog_path.stat().st_size / 1024.0, 1
                ),
                "ops_sqlite_kib": round(ops_path.stat().st_size / 1024.0, 1),
            },
            "memory": {
                "py_heap_peak_mib": round(heap_peak / (1024.0 * 1024.0), 2),
                "process_peak_rss_mib": round(_peak_rss_mib(), 2),
            },
        }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="QuantEdge Phase 1C.2 synthetic ingestion benchmark"
    )
    parser.add_argument("--instruments", type=int, default=10)
    parser.add_argument("--days", type=int, default=20)
    parser.add_argument("--window-days", type=int, default=5)
    args = parser.parse_args()
    result = run_benchmark(
        instruments=args.instruments,
        days=args.days,
        window_days=args.window_days,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
