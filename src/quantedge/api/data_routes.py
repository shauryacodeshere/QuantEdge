"""Versioned GET routes for locally configured historical-data evidence."""

import sqlite3
from collections.abc import Callable
from datetime import date, datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, FastAPI, Path, Query, Request
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, BeforeValidator, ValidationError

from quantedge.api.admission import HeavyOpLimiter
from quantedge.api.data_contracts import (
    AttemptSummary,
    CalendarDay,
    CandlePage,
    ConstituentCoverage,
    CorpAction,
    DatasetEvidence,
    DatasetListEntry,
    EvidenceResponse,
    InstrumentQuality,
    InvalidRecords,
    JobSummary,
    ManifestSummary,
    MissingInterval,
    Page,
    PlanSummary,
    Provenance,
    QuarantineSummary,
    Readiness,
    ReferenceStatus,
    ReportRevision,
    ReportSummary,
)
from quantedge.api.data_services import HistoricalInspection, InspectionError, page
from quantedge.api.services import MAX_OFFSET, MAX_PAGE_SIZE
from quantedge.core.config import AppSettings
from quantedge.core.readonly_sqlite import ReadSchemaError
from quantedge.ingestion.jobs import IngestionJobError, JobStatus
from quantedge.market_data import Timeframe
from quantedge.quality.exceptions import QualityReportIntegrityError, QualityReportNotFoundError
from quantedge.reference_data.exceptions import ReferenceDataError
from quantedge.storage.contracts import CandleQuery
from quantedge.storage.exceptions import StorageError, WarehouseQueryLimitError

_KEY_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$"
_INSTRUMENT = r"^[A-Za-z0-9][A-Za-z0-9_.:%&-]{0,127}$"
type Key = Annotated[str, Path(pattern=_KEY_PATTERN)]
type Revision = Annotated[int, Path(ge=1, le=1_000_000)]
type Instrument = Annotated[str, Query(pattern=_INSTRUMENT)]


def _iso_datetime(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("Expected an ISO 8601 timestamp.")
    return datetime.fromisoformat(value)


type Timestamp = Annotated[AwareDatetime, BeforeValidator(_iso_datetime), Query()]
type Limit = Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)]
type Offset = Annotated[int, Query(ge=0, le=MAX_OFFSET)]

_DATASET = "/warehouse/datasets/{dataset_id}/{version}"
_REPORT = "/quality/datasets/{dataset_id}/{version}/reports/{revision}"
_PLAN = "/ingestion/plans/{plan_id}"
_JOB = "/ingestion/jobs/{job_id}"


def _safe(value: str) -> str:
    if ".." in value:
        raise InspectionError(422, "invalid_request")
    return value


def install_data_routes(
    app: FastAPI,
    settings: AppSettings,
    clock: Callable[[], datetime],
    *,
    limiter: HeavyOpLimiter | None = None,
) -> None:
    router = APIRouter(prefix="/api/v1")
    heavy = limiter or HeavyOpLimiter()
    service = HistoricalInspection(settings)

    def reply[T](provenance: Provenance, data: T) -> EvidenceResponse[T]:
        return EvidenceResponse(observed_at_utc=clock(), provenance=provenance, data=data)

    @router.get("/warehouse/datasets")
    def datasets(limit: Limit = 50, offset: Offset = 0) -> EvidenceResponse[Page[DatasetListEntry]]:
        results = service.warehouse.catalog.list_dataset_snapshots(limit=limit + 1, offset=offset)
        return reply(
            "warehouse_catalog",
            page(
                [
                    DatasetListEntry.model_validate(
                        {
                            **item.model_dump(),
                            "scope": service.recorded_scope(item),
                        }
                    )
                    for item in results
                ],
                limit,
                offset,
            ),
        )

    @router.get(_DATASET)
    @router.get(_DATASET + "/governance")
    def dataset(dataset_id: Key, version: Key) -> EvidenceResponse[DatasetEvidence]:
        with heavy.acquire():
            row = service.dataset(_safe(dataset_id), _safe(version))
            data = service.evidence(row, clock())
        return reply("warehouse_catalog", data)

    @router.get(_DATASET + "/manifests")
    def manifests(
        dataset_id: Key, version: Key, limit: Limit = 50, offset: Offset = 0
    ) -> EvidenceResponse[Page[ManifestSummary]]:
        service.dataset(_safe(dataset_id), _safe(version))
        results = service.warehouse.catalog.list_manifests(
            dataset_id=dataset_id,
            dataset_version=version,
            limit=limit + 1,
            offset=offset,
        )
        return reply(
            "warehouse_catalog",
            page([ManifestSummary.model_validate(item) for item in results], limit, offset),
        )

    @router.get(_DATASET + "/quarantine")
    def quarantine(
        dataset_id: Key, version: Key, limit: Limit = 50, offset: Offset = 0
    ) -> EvidenceResponse[Page[QuarantineSummary]]:
        service.dataset(_safe(dataset_id), _safe(version))
        results = service.warehouse.catalog.list_quarantine_events(
            dataset_id=dataset_id,
            dataset_version=version,
            limit=limit + 1,
            offset=offset,
        )
        return reply(
            "warehouse_catalog",
            page([QuarantineSummary.model_validate(item) for item in results], limit, offset),
        )

    @router.get(_DATASET + "/candles")
    def candles(
        dataset_id: Key,
        version: Key,
        instrument_id: Instrument,
        timeframe: Timeframe,
        start: Timestamp,
        end: Timestamp,
        limit: Annotated[int, Query(ge=1, le=2000)] = 500,
        offset: Offset = 0,
    ) -> EvidenceResponse[CandlePage]:
        if not timedelta(0) <= end - start <= timedelta(days=366):
            raise InspectionError(422, "invalid_candle_time_range")
        query = CandleQuery(
            dataset_id=_safe(dataset_id),
            dataset_version=_safe(version),
            instrument_ids=(_safe(instrument_id),),
            timeframe=timeframe,
            start_time_utc=start,
            end_time_utc=end,
            require_sealed=True,
            limit=limit + 1,
            offset=offset,
        )
        with heavy.acquire():
            data = service.candles(query, limit, clock())
        return reply("warehouse_parquet", data)

    @router.get("/quality/datasets/{dataset_id}/{version}/reports")
    def report_revisions(
        dataset_id: Key, version: Key, limit: Limit = 50, offset: Offset = 0
    ) -> EvidenceResponse[Page[ReportRevision]]:
        records = service.quality.list_revisions(
            dataset_id=_safe(dataset_id), dataset_version=_safe(version)
        )
        return reply(
            "quality_report",
            page(
                [
                    ReportRevision.model_validate(entry)
                    for entry in records[offset : offset + limit + 1]
                ],
                limit,
                offset,
            ),
        )

    @router.get(_REPORT)
    def report(
        dataset_id: Key, version: Key, revision: Revision
    ) -> EvidenceResponse[ReportSummary]:
        report, entry = service.report(_safe(dataset_id), _safe(version), revision)
        scope = service.recorded_scope(service.report_dataset(report))
        return reply(
            "quality_report",
            ReportSummary(
                revision=entry,
                scope=scope,
                timeframe=report.timeframe,
                start_date=report.start_date,
                end_date=report.end_date,
                as_of_utc=report.as_of_utc,
                metrics=report.dataset_metrics,
            ),
        )

    @router.get(_REPORT + "/missing-intervals")
    def missing_intervals(
        dataset_id: Key,
        version: Key,
        revision: Revision,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> EvidenceResponse[Page[MissingInterval]]:
        report, _ = service.report(_safe(dataset_id), _safe(version), revision)
        return reply(
            "quality_report",
            page(
                [
                    MissingInterval.model_validate(item)
                    for item in report.missing_diagnostics[offset : offset + limit + 1]
                ],
                limit,
                offset,
            ),
        )

    @router.get(_REPORT + "/invalid-records")
    def invalid_records(
        dataset_id: Key,
        version: Key,
        revision: Revision,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> EvidenceResponse[InvalidRecords]:
        report, _ = service.report(_safe(dataset_id), _safe(version), revision)
        rows = [
            item
            for item in report.per_instrument_metrics
            if item.invalid_ohlcv_records
            or item.rejected_records
            or item.quarantined_records
            or item.duplicate_records
            or item.conflicting_records
            or item.out_of_session_records
        ]
        records = [
            InstrumentQuality.model_validate(item) for item in rows[offset : offset + limit + 1]
        ]
        return reply(
            "quality_report",
            InvalidRecords(
                **page(records, limit, offset).model_dump(),
                invalid_ohlcv_records=report.dataset_metrics.invalid_ohlcv_records,
                rejected_records=report.dataset_metrics.rejected_records,
                quarantined_records=report.dataset_metrics.quarantined_records,
            ),
        )

    @router.get(_REPORT + "/readiness")
    def readiness(dataset_id: Key, version: Key, revision: Revision) -> EvidenceResponse[Readiness]:
        with heavy.acquire():
            data = service.readiness(_safe(dataset_id), _safe(version), revision, clock())
        return reply("quality_report", data)

    @router.get("/reference/calendar")
    def calendar(
        start: date,
        end: date,
        as_of: Timestamp | None = None,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> EvidenceResponse[Page[CalendarDay]]:
        now = clock()
        cutoff = as_of or now
        if cutoff > now:
            raise InspectionError(422, "future_evidence_cutoff")
        return reply("reference_repository", service.calendar(start, end, cutoff, limit, offset))

    @router.get("/reference/corporate-actions")
    def corporate_actions(
        instrument_id: Instrument,
        start: date,
        end: date,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> EvidenceResponse[Page[CorpAction]]:
        return reply(
            "reference_repository",
            service.corporate_actions(_safe(instrument_id), start, end, limit, offset),
        )

    @router.get("/reference/constituent-coverage")
    def constituent_coverage(
        index_id: Instrument,
        start: date,
        end: date,
        as_of: Timestamp | None = None,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> EvidenceResponse[ConstituentCoverage]:
        return reply(
            "reference_repository",
            service.constituent_coverage(
                _safe(index_id), start, end, as_of or clock(), clock(), limit, offset
            ),
        )

    @router.get("/reference/status")
    def reference_status(
        snapshot_id: Annotated[str, Query(pattern=_KEY_PATTERN)] | None = None,
    ) -> EvidenceResponse[ReferenceStatus]:
        return reply(
            "reference_repository",
            service.reference_status(None if snapshot_id is None else _safe(snapshot_id), clock()),
        )

    @router.get("/ingestion/plans")
    def plans(limit: Limit = 50, offset: Offset = 0) -> EvidenceResponse[Page[PlanSummary]]:
        rows = service.ingestion.list_plans(limit=limit + 1, offset=offset)
        return reply(
            "ingestion_ops",
            page([PlanSummary.model_validate(item) for item in rows], limit, offset),
        )

    @router.get(_PLAN)
    def plan(plan_id: Key) -> EvidenceResponse[PlanSummary]:
        try:
            result = service.ingestion.get_plan_summary(_safe(plan_id))
        except IngestionJobError:
            raise InspectionError(404, "plan_not_found") from None
        return reply("ingestion_ops", PlanSummary.model_validate(result))

    @router.get(_PLAN + "/jobs")
    def jobs(
        plan_id: Key,
        status: JobStatus | None = None,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> EvidenceResponse[Page[JobSummary]]:
        plan(plan_id)
        rows = service.ingestion.list_jobs(
            plan_id=plan_id, status=status, limit=limit + 1, offset=offset
        )
        return reply(
            "ingestion_ops", page([JobSummary.model_validate(item) for item in rows], limit, offset)
        )

    @router.get(_JOB)
    def job(job_id: Key) -> EvidenceResponse[JobSummary]:
        row = service.ingestion.get_job(_safe(job_id))
        if row is None:
            raise InspectionError(404, "job_not_found")
        return reply("ingestion_ops", JobSummary.model_validate(row))

    @router.get(_JOB + "/attempts")
    def attempts(
        job_id: Key,
        limit: Limit = 50,
        offset: Offset = 0,
    ) -> EvidenceResponse[Page[AttemptSummary]]:
        job(job_id)
        rows = service.ingestion.list_attempts(job_id, limit=limit + 1, offset=offset)
        return reply(
            "ingestion_ops",
            page(
                [
                    AttemptSummary.model_validate(
                        {
                            **item.model_dump(),
                            "outcome": item.outcome
                            if item.outcome
                            in {
                                *JobStatus,
                                "DISPATCHED_INFLIGHT",
                            }
                            else "unknown",
                        }
                    )
                    for item in rows
                ],
                limit,
                offset,
            ),
        )

    app.include_router(router)
    for error in (
        InspectionError,
        QualityReportNotFoundError,
        FileNotFoundError,
        WarehouseQueryLimitError,
        sqlite3.Error,
        OSError,
        ReadSchemaError,
        StorageError,
        ReferenceDataError,
        QualityReportIntegrityError,
        ValidationError,
        ValueError,
    ):
        app.add_exception_handler(error, data_error)


async def data_error(_: Request, exc: Exception) -> JSONResponse:
    if isinstance(exc, InspectionError):
        status, code = exc.status, exc.code
    elif isinstance(exc, QualityReportNotFoundError):
        status, code = 404, "quality_revision_not_found"
    elif isinstance(exc, FileNotFoundError):
        status, code = 503, "source_missing"
    elif isinstance(exc, WarehouseQueryLimitError):
        status, code = 422, "query_budget_exceeded"
    elif isinstance(exc, sqlite3.Error):
        sqlite_code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
        status, code = (
            503,
            (
                "source_invalid"
                if sqlite_code
                in {
                    sqlite3.SQLITE_CORRUPT,
                    sqlite3.SQLITE_NOTADB,
                    sqlite3.SQLITE_ERROR,
                }
                else "source_unavailable"
            ),
        )
    elif isinstance(exc, OSError):
        status, code = 503, "source_unavailable"
    else:
        status, code = 503, "source_invalid"
    return JSONResponse(status_code=status, content={"error": code})
