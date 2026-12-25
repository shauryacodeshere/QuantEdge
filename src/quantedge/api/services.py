"""Read-only service facade for the synthetic local API."""

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ValidationError

from quantedge import __version__
from quantedge.core.config import AppSettings, Environment, ExecutionMode
from quantedge.monitoring.alerts import AlertEvent, AlertStoreError, AlertStoreReader, Incident
from quantedge.monitoring.health import HealthReason, HealthState

MAX_PAGE_SIZE = 100
MAX_OFFSET = 10_000


class SourceErrorCode(StrEnum):
    MISSING = "alert_store_missing"
    UNAVAILABLE = "alert_store_unavailable"
    INVALID = "alert_store_invalid"


class SourceError(Exception):
    def __init__(self, code: SourceErrorCode) -> None:
        self.code = code
        super().__init__(code.value)


class LocalResponse(BaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    scope: Literal["synthetic_research"] = "synthetic_research"
    observed_at_utc: datetime


class SystemStatus(LocalResponse):
    package_version: str
    environment: Environment
    execution_mode: Literal["research"] = "research"
    provenance: Literal["validated_local_settings"] = "validated_local_settings"
    read_only: Literal[True] = True
    loopback_only: Literal[True] = True
    live_execution_allowed: Literal[False] = False
    paper_execution_allowed: Literal[False] = False
    authoritative_execution_allowed: Literal[False] = False
    real_ingestion_allowed: Literal[False] = False
    real_archival_allowed: Literal[False] = False
    broker_connectivity_checked: Literal[False] = False
    external_notifications_enabled: Literal[False] = False


class MonitoringStatus(LocalResponse):
    provenance: Literal["sqlite_alert_projection"] = "sqlite_alert_projection"
    freshness: Literal["fresh", "stale", "future_dated", "unavailable", "rebuild_required"]
    decision_at_utc: datetime | None
    age_seconds: float | None
    max_age_seconds: int
    last_projected_journal_sequence: int | None
    projection_lag_events: None = None
    projection_lag_status: Literal["primary_head_unverified"] = "primary_head_unverified"
    projection_rebuild_required: bool
    execution_fault_pending: bool
    health_state: HealthState | None
    reason_codes: tuple[HealthReason, ...]
    recommend_block_new_exposure: bool
    evidence_sha256: str | None


class AlertPage[Record: (Incident, AlertEvent)](LocalResponse):
    provenance: Literal["sqlite_alert_store"] = "sqlite_alert_store"
    limit: int
    offset: int
    next_offset: int | None
    items: tuple[Record, ...]


def validate_research_settings(settings: AppSettings) -> None:
    if (
        settings.execution_mode != ExecutionMode.RESEARCH
        or settings.ingestion_allow_real_provider_execution
        or settings.ingestion_allow_real_provider_archival
    ):
        raise ValueError("The local API requires research mode with real-data gates closed.")


@dataclass(frozen=True, slots=True)
class ReadOnlyServices:
    environment: Environment
    alert_path: Path | None
    max_age_seconds: int = 120

    def system(self, at: datetime) -> SystemStatus:
        return SystemStatus(
            observed_at_utc=at, package_version=__version__, environment=self.environment
        )

    def _read[T](self, operation: Callable[[AlertStoreReader], T]) -> T:
        if self.alert_path is None:
            raise SourceError(SourceErrorCode.MISSING)
        try:
            return operation(AlertStoreReader(self.alert_path))
        except FileNotFoundError:
            raise SourceError(SourceErrorCode.MISSING) from None
        except (AlertStoreError, ValidationError):
            raise SourceError(SourceErrorCode.INVALID) from None
        except sqlite3.Error as exc:
            code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
            invalid = code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB, sqlite3.SQLITE_ERROR)
            raise SourceError(
                SourceErrorCode.INVALID if invalid else SourceErrorCode.UNAVAILABLE
            ) from None
        except (OSError, RuntimeError):
            raise SourceError(SourceErrorCode.UNAVAILABLE) from None

    def monitoring(self, at: datetime) -> MonitoringStatus:
        projection = self._read(lambda reader: reader.projection())
        report = projection.latest_admission
        decision = None if report is None else report.as_of_utc
        age = None if decision is None else (at - decision).total_seconds()
        freshness: Literal["fresh", "stale", "future_dated", "unavailable", "rebuild_required"]
        if projection.projection_rebuild_required:
            freshness = "rebuild_required"
        elif age is None:
            freshness = "unavailable"
        elif age < 0:
            freshness = "future_dated"
        elif age > self.max_age_seconds:
            freshness = "stale"
        else:
            freshness = "fresh"
        return MonitoringStatus(
            observed_at_utc=at,
            freshness=freshness,
            decision_at_utc=decision,
            age_seconds=age,
            max_age_seconds=self.max_age_seconds,
            last_projected_journal_sequence=projection.last_projected_journal_sequence or None,
            projection_rebuild_required=projection.projection_rebuild_required,
            execution_fault_pending=projection.execution_fault_pending,
            health_state=None if report is None else report.state,
            reason_codes=()
            if report is None
            else tuple(sorted({report.session_reason, *(check.reason for check in report.checks)})),
            recommend_block_new_exposure=(
                freshness != "fresh"
                or projection.execution_fault_pending
                or report is None
                or report.recommend_block_new_exposure
            ),
            evidence_sha256=None if report is None else report.fingerprint_sha256,
        )

    def active(self, at: datetime, *, limit: int, offset: int) -> AlertPage[Incident]:
        rows = self._read(lambda reader: reader.active(limit=limit + 1, offset=offset))
        return AlertPage[Incident](
            observed_at_utc=at,
            limit=limit,
            offset=offset,
            next_offset=_next_offset(len(rows), limit, offset),
            items=rows[:limit],
        )

    def history(self, at: datetime, *, limit: int, offset: int) -> AlertPage[AlertEvent]:
        rows = self._read(lambda reader: reader.history(limit=limit + 1, offset=offset))
        return AlertPage[AlertEvent](
            observed_at_utc=at,
            limit=limit,
            offset=offset,
            next_offset=_next_offset(len(rows), limit, offset),
            items=rows[:limit],
        )


def _next_offset(count: int, limit: int, offset: int) -> int | None:
    following = offset + limit
    return following if count > limit and following <= MAX_OFFSET else None


def utc_now() -> datetime:
    return datetime.now(UTC)
