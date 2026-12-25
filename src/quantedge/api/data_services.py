"""Read-only composition of the warehouse, quality, reference and ingestion readers."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING

from quantedge.api.data_contracts import (
    CalendarDay,
    CandlePage,
    CandleRow,
    ConstituentCoverage,
    CorpAction,
    CoverageWindow,
    DataScope,
    DatasetEvidence,
    DatasetSummary,
    Page,
    PurposeReadiness,
    Readiness,
    ReferenceStatus,
    ReportRevision,
)
from quantedge.api.services import MAX_OFFSET
from quantedge.core.config import AppSettings
from quantedge.ingestion.job_store import SQLiteJobStoreReader
from quantedge.ingestion.ops_db import IngestionOpsReader
from quantedge.market_data import (
    AvailabilitySource,
    CalendarDayStatus,
    ExchangeCalendar,
    scaled_int64_to_decimal,
)
from quantedge.quality.contracts import DatasetReconciliationReport, ResearchPurpose
from quantedge.quality.readiness import evaluate_all_readiness_purposes
from quantedge.quality.report_store import QualityReportReader
from quantedge.reference_data.constituents import HistoricalConstituentRegistry
from quantedge.reference_data.contracts import VerificationStatus
from quantedge.reference_data.exceptions import ReferenceDataError
from quantedge.reference_data.repository import ReferenceDataReader
from quantedge.storage.contracts import (
    CandleQuery,
    DatasetHealthState,
    DatasetSnapshot,
    GovernanceStatus,
    WarehouseConfig,
)
from quantedge.storage.exceptions import WarehouseQueryLimitError
from quantedge.storage.warehouse import WarehouseReader

if TYPE_CHECKING:
    from quantedge.reference_data.contracts import ReferenceSnapshot, SourceGovernanceRecord


class InspectionError(Exception):
    def __init__(self, status: int, code: str) -> None:
        self.status = status
        self.code = code


def page[T](items: list[T], limit: int, offset: int) -> Page[T]:
    following = offset + limit
    return Page[T](
        limit=limit,
        offset=offset,
        next_offset=following if len(items) > limit and following <= MAX_OFFSET else None,
        items=items[:limit],
    )


def date_range(start: date, end: date) -> None:
    if not 0 <= (end - start).days <= 365:
        raise InspectionError(422, "invalid_date_range")


class HistoricalInspection:
    def __init__(self, settings: AppSettings) -> None:
        self.warehouse = WarehouseReader(WarehouseConfig.from_app_settings(settings))
        self.quality = QualityReportReader(settings.resolved_warehouse_root)
        self.reference = ReferenceDataReader(settings.resolved_reference_db_path)
        self.ingestion = SQLiteJobStoreReader(
            IngestionOpsReader(settings.resolved_ingestion_ops_db_path)
        )

    def dataset(self, dataset_id: str, version: str) -> DatasetSnapshot:
        row = self.warehouse.catalog.get_dataset_snapshot(dataset_id, version)
        if row is None:
            raise InspectionError(404, "dataset_not_found")
        return row

    def report(
        self, dataset_id: str, version: str, revision: int
    ) -> tuple[DatasetReconciliationReport, ReportRevision]:
        artifact, entry = self.quality.load_report(
            dataset_id=dataset_id, dataset_version=version, revision=revision
        )
        return artifact, ReportRevision.model_validate(entry)

    @staticmethod
    def _synthetic(snapshot: DatasetSnapshot, governance: GovernanceStatus | None) -> bool:
        return (
            snapshot.source in {"synthetic", "synthetic_cli", "synthetic_fixture", "synthetic_feed"}
            and governance is not None
            and governance.contains_synthetic_reference_data
        )

    def report_dataset(self, report: DatasetReconciliationReport) -> DatasetSnapshot | None:
        try:
            return self.warehouse.catalog.get_dataset_snapshot(
                report.dataset_id, report.dataset_version
            )
        except FileNotFoundError:
            return None

    def recorded_scope(self, snapshot: DatasetSnapshot | None) -> DataScope:
        if snapshot is None:
            return "diagnostic"
        gov = self.warehouse.catalog.get_dataset_governance(
            snapshot.dataset_id, snapshot.dataset_version
        )
        return "synthetic" if self._synthetic(snapshot, gov) else "diagnostic"

    def verified_reference(
        self, snapshot_id: str | None, at: datetime
    ) -> tuple[ReferenceSnapshot | None, tuple[SourceGovernanceRecord, ...]]:
        if snapshot_id is None:
            return None, ()
        try:
            snap, _ = self.reference.verify_constituent_snapshot(snapshot_id)
        except (FileNotFoundError, ReferenceDataError):
            return None, ()
        if snap.created_at_utc > at:
            return None, ()
        policies = tuple(
            record
            for record in self.reference.load_governance_policies()
            if record.verification_status == VerificationStatus.VERIFIED
            and record.verified_at_utc is not None
            and record.verified_at_utc <= at
            and record.is_permission_granted("derived_research_approved")
        )
        return snap, policies

    @staticmethod
    def _authority(
        dataset: DatasetSnapshot,
        gov: GovernanceStatus | None,
        reference: ReferenceSnapshot | None,
        policies: tuple[SourceGovernanceRecord, ...],
    ) -> bool:
        return (
            gov is not None
            and gov.is_authoritative_research_ready
            and reference is not None
            and reference.authoritative_research_ready
            and not reference.contains_synthetic_fixtures
            and any(policy.source_id == dataset.source for policy in policies)
        )

    def evidence(self, snapshot: DatasetSnapshot, at: datetime) -> DatasetEvidence:
        gov = self.warehouse.catalog.get_dataset_governance(
            snapshot.dataset_id, snapshot.dataset_version
        )
        scope: DataScope = "synthetic" if self._synthetic(snapshot, gov) else "diagnostic"
        reference_id = None if gov is None else gov.reference_snapshot_id
        reasons: list[str] = []
        verified = False
        if (
            snapshot.snapshot_digest is not None
            and snapshot.health_state == DatasetHealthState.HEALTHY
        ):
            try:
                self.warehouse.verify_sealed_manifests(
                    dataset_id=snapshot.dataset_id, dataset_version=snapshot.dataset_version
                )
                verified = True
            except WarehouseQueryLimitError:
                reasons.append("snapshot_exceeds_verification_budget")
        if not verified:
            reasons.append("snapshot_integrity_unverified")
        reference, policies = self.verified_reference(reference_id, at) if verified else (None, ())
        if verified and self._authority(snapshot, gov, reference, policies):
            scope = "authoritative"
        else:
            reasons.append("authoritative_provenance_unverified")
        return DatasetEvidence(
            dataset=DatasetSummary.model_validate(snapshot),
            scope=scope,
            integrity="verified" if verified else "unverified",
            corruption_recorded=snapshot.health_state == DatasetHealthState.CORRUPTED,
            reference_snapshot_id=reference_id,
            synthetic_reference_data=None if gov is None else gov.contains_synthetic_reference_data,
            catalog_raw_execution_prices_available=bool(gov and gov.raw_execution_prices_available),
            catalog_historical_constituents_verified=bool(
                gov and gov.historical_constituents_verified
            ),
            catalog_official_calendar_verified=bool(gov and gov.official_nse_calendar_verified),
            catalog_licensing_verified=bool(gov and gov.fyers_licensing_verified),
            blocking_reasons=tuple(reasons),
        )

    def candles(self, query: CandleQuery, limit: int, at: datetime) -> CandlePage:
        snapshot = self.dataset(query.dataset_id, query.dataset_version)
        result = self.warehouse.query_candles(query)
        scope = self.recorded_scope(snapshot)
        if scope == "diagnostic" and result.metadata.files_scanned:
            gov = self.warehouse.catalog.get_dataset_governance(
                snapshot.dataset_id, snapshot.dataset_version
            )
            if gov is not None and gov.is_authoritative_research_ready:
                scope = self.evidence(snapshot, at).scope
        items = [
            CandleRow.model_validate(
                {
                    **row,
                    **{
                        key: scaled_int64_to_decimal(row[key])
                        for key in ("open", "high", "low", "close")
                    },
                }
            )
            for row in result.candles.iter_rows(named=True)
        ]
        return CandlePage(
            **page(items, limit, query.offset).model_dump(),
            scope=scope,
            adjustment_status=result.metadata.adjustment_status,
            snapshot_digest=result.metadata.snapshot_digest,
            verified_files=result.metadata.files_scanned,
        )

    def readiness(self, dataset_id: str, version: str, revision: int, at: datetime) -> Readiness:
        report, entry = self.report(dataset_id, version, revision)
        dataset = self.report_dataset(report)
        evidence = self.evidence(dataset, at) if dataset is not None else None
        scope: DataScope = "diagnostic" if evidence is None else evidence.scope
        ref, policies = self.verified_reference(report.reference_snapshot_id, at)
        reasons = []
        if (
            evidence is None
            or evidence.integrity != "verified"
            or evidence.dataset.snapshot_digest != report.dataset_snapshot_digest
            or dataset is None
        ):
            reasons.append("current_dataset_evidence_unverified")
        if ref is None or evidence is None or evidence.reference_snapshot_id != ref.snapshot_id:
            reasons.append("current_reference_evidence_unverified")
        if report.created_at_utc > at or report.as_of_utc > at:
            reasons.append("report_evidence_future_dated")
        if reasons or dataset is None:
            stored = {item.purpose: item for item in report.readiness_assessments}
            assessments = tuple(
                PurposeReadiness(
                    purpose=purpose,
                    status="unverified",
                    blocking_reasons=tuple(
                        dict.fromkeys(
                            reasons
                            + [
                                gate.gate_name
                                for gate in stored[purpose].gate_checks
                                if not gate.passed
                            ]
                            if purpose in stored
                            else reasons
                        )
                    ),
                )
                for purpose in ResearchPurpose
            )
        else:
            governance = self.warehouse.catalog.get_dataset_governance(dataset_id, version)
            calculated = evaluate_all_readiness_purposes(
                dataset_snapshot=dataset,
                reference_snapshot=ref,
                metrics=report.dataset_metrics,
                adjustment_statuses=frozenset({dataset.adjustment_status}),
                governance_status=governance,
                governance_policies=policies,
                contains_synthetic_data=scope != "authoritative",
            )
            stored = {result.purpose: result for result in report.readiness_assessments}
            assessments = tuple(
                PurposeReadiness(
                    purpose=decision.purpose,
                    status="unverified"
                    if decision.purpose not in stored
                    else (
                        "ready"
                        if decision.is_ready and stored[decision.purpose].is_ready
                        else "blocked"
                    ),
                    blocking_reasons=tuple(
                        dict.fromkeys(
                            (
                                [
                                    gate.gate_name
                                    for gate in stored[decision.purpose].gate_checks
                                    if not gate.passed
                                ]
                                if decision.purpose in stored
                                else ["recorded_purpose_evidence_missing"]
                            )
                            + [gate.gate_name for gate in decision.gate_checks if not gate.passed]
                            + (
                                ["recorded_purpose_blocked"]
                                if decision.purpose in stored
                                and not stored[decision.purpose].is_ready
                                else []
                            )
                        )
                    ),
                )
                for decision in calculated
            )
        return Readiness(revision=entry, scope=scope, assessments=assessments)

    def calendar(
        self, start: date, end: date, cutoff: datetime, limit: int, offset: int
    ) -> Page[CalendarDay]:
        date_range(start, end)
        days = min(limit + 1, max(0, (end - start).days + 1 - offset))
        if not days:
            self.reference.load_calendar(start_date=start, end_date=start)
            return page([], limit, offset)
        first = start + timedelta(days=offset)
        last = first + timedelta(days=days - 1)
        archived = self.reference.load_calendar(start_date=first, end_date=last)
        dates = [first + timedelta(days=day) for day in range(days)]
        synthetic = self.reference.calendar_synthetic_revisions(first, last)
        calendar = ExchangeCalendar.from_revision_log(
            entry
            for when in dates
            for entry in archived.revisions_for(when)
            if all(
                timestamp is None or timestamp <= cutoff
                for timestamp in (entry.announcement_time_utc, entry.ingestion_time_utc)
            )
        )
        rows = []
        for when in dates:
            coverage = calendar.describe_date_as_of(when, known_as_of_utc=cutoff)
            entry = coverage.entry
            scope: DataScope = (
                "synthetic"
                if (entry is not None and (when, entry.revision) in synthetic)
                else "diagnostic"
            )
            rows.append(
                CalendarDay(
                    trading_date=when,
                    status=coverage.status
                    if entry is not None
                    else CalendarDayStatus.MISSING_CALENDAR_COVERAGE,
                    is_trading_day=entry is not None and coverage.is_trading_day,
                    scope=scope if entry is not None else "diagnostic",
                    evidence="missing"
                    if entry is None
                    else (
                        "observed"
                        if entry.availability_source == AvailabilitySource.OBSERVED
                        else "unverified"
                    ),
                    revision=None if entry is None else entry.revision,
                    availability_time_utc=None if entry is None else entry.availability_time_utc,
                )
            )
        return page(rows, limit, offset)

    def corporate_actions(
        self, instrument: str, start: date, end: date, limit: int, offset: int
    ) -> Page[CorpAction]:
        date_range(start, end)
        return page(
            [
                CorpAction.model_validate(
                    {
                        **record.model_dump(),
                        "scope": "synthetic" if synthetic else "diagnostic",
                    }
                )
                for record, synthetic in self.reference.corporate_action_revisions(
                    instrument, start_date=start, end_date=end, limit=limit + 1, offset=offset
                )
            ],
            limit,
            offset,
        )

    def constituent_coverage(
        self,
        index_id: str,
        start: date,
        end: date,
        cutoff: datetime,
        now: datetime,
        limit: int,
        offset: int,
    ) -> ConstituentCoverage:
        date_range(start, end)
        if cutoff > now:
            raise InspectionError(422, "future_evidence_cutoff")
        archive = self.reference.load_index_coverage(index_id)
        windows = archive.coverage_known_as_of(cutoff)
        selected = HistoricalConstituentRegistry(coverage_windows=windows)
        complete, gaps = selected.has_complete_coverage(index_id, start_date=start, end_date=end)
        matching = [
            window
            for window in windows
            if window.coverage_to >= start and window.coverage_from <= end
        ]
        return ConstituentCoverage(
            index_id=index_id,
            known_as_of_utc=cutoff,
            scope="synthetic"
            if matching and all(window.is_synthetic for window in matching)
            else "diagnostic",
            recorded_complete=complete,
            uncovered_date_ranges=gaps,
            windows=page(
                [
                    CoverageWindow.model_validate(window)
                    for window in matching[offset : offset + limit + 1]
                ],
                limit,
                offset,
            ),
        )

    def reference_status(self, snapshot_id: str | None, at: datetime) -> ReferenceStatus:
        synthetic = self.reference.contains_synthetic_imports()
        ref, policies = self.verified_reference(snapshot_id, at)
        scope: DataScope = "synthetic" if synthetic else "diagnostic"
        if ref is not None and ref.authoritative_research_ready and not synthetic and policies:
            scope = "authoritative"
        reasons = []
        if ref is None:
            reasons.append("reference_snapshot_unverified")
        if scope != "authoritative":
            reasons.append("authoritative_reference_evidence_unverified")
        return ReferenceStatus(
            scope=scope,
            verification="verified" if ref is not None else "unverified",
            snapshot_id=snapshot_id,
            snapshot_digest=(None if ref is None else ref.content_fingerprint_sha256),
            contains_synthetic_imports=synthetic,
            blocking_reasons=tuple(reasons),
        )
