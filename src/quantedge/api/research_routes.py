"""Versioned GET routes for read-only backtesting, analytics, research and ML inspection."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Annotated, Literal

from fastapi import APIRouter, FastAPI, Query
from fastapi import Path as ApiPath
from pydantic import ValidationError

from quantedge.api.admission import HeavyOpLimiter
from quantedge.api.data_contracts import DataScope, Page
from quantedge.api.research_contracts import (
    AnalyticsReportListItem,
    AnalyticsReportView,
    BacktestDiagnosticsView,
    BacktestRunDetail,
    BacktestRunListItem,
    BenchmarkComparisonView,
    EquityHistoryPage,
    ExperimentDetail,
    ExperimentListItem,
    FoldSummary,
    ModelDetailView,
    ModelListItem,
    ModelVerificationView,
    ParetoResult,
    ResearchProvenance,
    ResearchResponse,
    TradeSummaryPage,
    TrialSummary,
    WalkListItem,
    WalkStabilitySummary,
)
from quantedge.api.research_services import MAX_EQUITY_OFFSET, ResearchInspection
from quantedge.api.services import MAX_OFFSET, MAX_PAGE_SIZE
from quantedge.core.config import AppSettings
from quantedge.core.readonly_sqlite import ReadSchemaError

_KEY_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$"
_HASH_PATTERN = r"^[a-f0-9]{64}$"
type RunKey = Annotated[str, ApiPath(pattern=_KEY_PATTERN)]
type HashKey = Annotated[str, ApiPath(pattern=_HASH_PATTERN)]
type Limit = Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)]
type Offset = Annotated[int, Query(ge=0, le=MAX_OFFSET)]
type EquityOffset = Annotated[int, Query(ge=0, le=MAX_EQUITY_OFFSET)]
type SeriesLimit = Annotated[int, Query(ge=1, le=2000)]
type TrialStatusQuery = Literal["pending", "running", "completed", "failed", "interrupted"]
type FoldStatusQuery = Literal[
    "pending", "running", "interrupted", "completed", "failed", "infeasible", "incomplete"
]
type ModelStatusQuery = Literal["research_only", "rejected", "retired"]


def _safe(value: str) -> str:
    if ".." in value:
        from quantedge.api.data_services import InspectionError

        raise InspectionError(422, "invalid_request")
    return value


def install_research_routes(
    app: FastAPI,
    settings: AppSettings,
    clock: Callable[[], datetime],
    *,
    experiment_registry: Path | None = None,
    model_registry: Path | None = None,
    limiter: HeavyOpLimiter | None = None,
) -> None:
    router = APIRouter(prefix="/api/v1")
    heavy = limiter or HeavyOpLimiter()
    service = ResearchInspection(
        settings,
        experiment_registry=experiment_registry,
        model_registry=model_registry,
    )

    def reply[T](provenance: ResearchProvenance, scope: DataScope, data: T) -> ResearchResponse[T]:
        return ResearchResponse(
            observed_at_utc=clock(), provenance=provenance, scope=scope, data=data
        )

    # --- Backtesting ---

    @router.get("/backtests")
    def backtests(
        limit: Limit = 50, offset: Offset = 0
    ) -> ResearchResponse[Page[BacktestRunListItem]]:
        data = service.list_runs(limit=limit, offset=offset)
        scope: DataScope = "diagnostic"
        if data.items and all(item.scope == "synthetic" for item in data.items):
            scope = "synthetic"
        return reply("backtest_run_store", scope, data)

    @router.get("/backtests/{run_id}")
    def backtest_detail(run_id: RunKey) -> ResearchResponse[BacktestRunDetail]:
        scope, data = service.run_detail(_safe(run_id))
        return reply("backtest_run_store", scope, data)

    @router.get("/backtests/{run_id}/equity")
    def backtest_equity(
        run_id: RunKey, limit: SeriesLimit = 500, offset: EquityOffset = 0
    ) -> ResearchResponse[EquityHistoryPage]:
        with heavy.acquire():
            scope, data = service.equity_history(_safe(run_id), limit=limit, offset=offset)
        return reply("backtest_equity_parquet", scope, data)

    @router.get("/backtests/{run_id}/trades")
    def backtest_trades(
        run_id: RunKey, limit: Limit = 50, offset: Offset = 0
    ) -> ResearchResponse[TradeSummaryPage]:
        scope, data = service.trade_summary(_safe(run_id), limit=limit, offset=offset)
        return reply("backtest_run_store", scope, data)

    @router.get("/backtests/{run_id}/diagnostics")
    def backtest_diagnostics(run_id: RunKey) -> ResearchResponse[BacktestDiagnosticsView]:
        scope, data = service.diagnostics(_safe(run_id))
        return reply("backtest_run_store", scope, data)

    # --- Analytics ---

    @router.get("/analytics/reports")
    def analytics_reports(
        limit: Limit = 50, offset: Offset = 0
    ) -> ResearchResponse[Page[AnalyticsReportListItem]]:
        data = service.list_reports(limit=limit, offset=offset)
        scope: DataScope = "diagnostic"
        if data.items and all(item.scope == "synthetic" for item in data.items):
            scope = "synthetic"
        return reply("analytics_report_store", scope, data)

    @router.get("/analytics/reports/{report_id}")
    def analytics_report(report_id: HashKey) -> ResearchResponse[AnalyticsReportView]:
        scope, data = service.report_detail(report_id)
        return reply("analytics_report_store", scope, data)

    @router.get("/analytics/reports/{report_id}/benchmark")
    def analytics_benchmark(report_id: HashKey) -> ResearchResponse[BenchmarkComparisonView]:
        scope, data = service.report_benchmark(report_id)
        return reply("analytics_report_store", scope, data)

    # --- Research ---

    @router.get("/research/experiments")
    def experiments(
        limit: Limit = 50, offset: Offset = 0
    ) -> ResearchResponse[Page[ExperimentListItem]]:
        data = service.list_experiments(limit=limit, offset=offset)
        scope: DataScope = (
            "synthetic"
            if data.items and all(i.scope == "synthetic" for i in data.items)
            else "diagnostic"
        )
        return reply("experiment_registry", scope, data)

    @router.get("/research/experiments/{experiment_id}")
    def experiment(experiment_id: HashKey) -> ResearchResponse[ExperimentDetail]:
        scope, data = service.experiment_detail(experiment_id)
        return reply("experiment_registry", scope, data)

    @router.get("/research/experiments/{experiment_id}/trials")
    def trials(
        experiment_id: HashKey,
        status: TrialStatusQuery | None = None,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> ResearchResponse[Page[TrialSummary]]:
        from quantedge.research.contracts import TrialStatus

        parsed = None if status is None else TrialStatus(status)
        scope, _ = service.experiment_detail(experiment_id)
        return reply(
            "experiment_registry",
            scope,
            service.list_trials(experiment_id, status=parsed, limit=limit, offset=offset),
        )

    @router.get("/research/experiments/{experiment_id}/pareto")
    def pareto(
        experiment_id: HashKey, limit: Limit = 50, offset: Offset = 0
    ) -> ResearchResponse[ParetoResult]:
        with heavy.acquire():
            scope, data = service.pareto(experiment_id, limit=limit, offset=offset)
        return reply("experiment_registry", scope, data)

    @router.get("/research/walk-forwards")
    def walk_forwards(
        limit: Limit = 50, offset: Offset = 0
    ) -> ResearchResponse[Page[WalkListItem]]:
        data = service.list_walks(limit=limit, offset=offset)
        scope: DataScope = (
            "synthetic"
            if data.items and all(i.scope == "synthetic" for i in data.items)
            else "diagnostic"
        )
        return reply("walk_forward_registry", scope, data)

    @router.get("/research/walk-forwards/{walk_id}/folds")
    def folds(
        walk_id: HashKey,
        status: FoldStatusQuery | None = None,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> ResearchResponse[Page[FoldSummary]]:
        from quantedge.research.walk_forward import FoldStatus

        parsed = None if status is None else FoldStatus(status)
        scope, data = service.list_folds(walk_id, status=parsed, limit=limit, offset=offset)
        return reply("walk_forward_registry", scope, data)

    @router.get("/research/walk-forwards/{walk_id}/stability")
    def stability(walk_id: HashKey) -> ResearchResponse[WalkStabilitySummary]:
        with heavy.acquire():
            scope, data = service.walk_stability(walk_id)
        return reply("walk_forward_registry", scope, data)

    # --- Machine Learning ---

    @router.get("/models")
    def models(
        status: ModelStatusQuery | None = None,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> ResearchResponse[Page[ModelListItem]]:
        return reply(
            "model_registry",
            "synthetic",
            service.list_models(status=status, limit=limit, offset=offset),
        )

    @router.get("/models/{model_id}")
    def model_detail(model_id: HashKey) -> ResearchResponse[ModelDetailView]:
        return reply("model_registry", "synthetic", service.model_detail(model_id))

    @router.get("/models/{model_id}/verification")
    def model_verification(model_id: HashKey) -> ResearchResponse[ModelVerificationView]:
        with heavy.acquire():
            result = service.model_verification(model_id)
        return reply("model_registry", "synthetic", result)

    app.include_router(router)
    from quantedge.api.data_routes import data_error
    from quantedge.backtesting.exceptions import BacktestDataError

    for err in (
        BacktestDataError,
        sqlite3.Error,
        OSError,
        ReadSchemaError,
        ValidationError,
        ValueError,
    ):
        app.add_exception_handler(err, data_error)
