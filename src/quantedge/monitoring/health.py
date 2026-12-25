"""Deterministic health inspection of supplied synthetic operational evidence."""

from collections import defaultdict
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import Field, ValidationError, model_validator

from quantedge.backtesting.broker_reconciliation import ReconciliationReport, ReconciliationStatus
from quantedge.market_data import IST, AvailabilitySource, ExchangeCalendar, TradingDayEntry
from quantedge.risk.contracts import (
    Identity,
    LossStatus,
    RiskContract,
    Sha256,
    UtcTime,
    fingerprint,
)
from quantedge.risk.loss import LossState


class HealthState(StrEnum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    CRITICAL = "critical"
    UNKNOWN = "unknown"


class HealthCheck(StrEnum):
    DATA = "data_freshness"
    BROKER = "broker_connectivity"
    HEARTBEAT = "execution_heartbeat"
    RECONCILIATION = "reconciliation"
    PERSISTENCE = "persistence"
    RISK = "risk"


class SessionState(StrEnum):
    OPEN = "open"
    CLOSED = "closed"
    UNKNOWN = "unknown"


class ProbeStatus(StrEnum):
    READY = "pass"
    IMPAIRED = "impaired"
    FAILED = "failed"
    UNKNOWN = "unknown"


class HealthReason(StrEnum):
    VERIFIED = "verified"
    NOT_EXPECTED_WHILE_CLOSED = "not_expected_while_closed"
    CALENDAR_UNVERIFIED = "calendar_unverified"
    MARKET_CLOSED = "market_closed"
    MISSING_EVIDENCE = "missing_evidence"
    UNVERIFIED_EVIDENCE = "unverified_evidence"
    FUTURE_EVIDENCE = "future_evidence"
    CONTRADICTORY_EVIDENCE = "contradictory_evidence"
    STALE_EVIDENCE = "stale_evidence"
    AWAITING_SESSION_DATA = "awaiting_session_data"
    PROBE_IMPAIRED = "probe_impaired"
    PROBE_FAILED = "probe_failed"
    RECONCILIATION_PENDING = "reconciliation_pending"
    RECONCILIATION_UNRESOLVED = "reconciliation_unresolved"
    RISK_WARNING = "risk_warning"
    RISK_EXPOSURE_HALT = "risk_exposure_halt"
    RISK_EMERGENCY_HALT = "risk_emergency_halt"


type FreshnessSeconds = Annotated[int, Field(strict=True, gt=0, le=86_400)]


class HealthPolicy(RiskContract):
    """Illustrative synthetic thresholds, applied to source timestamps."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    data_freshness: FreshnessSeconds = 120
    broker_connectivity: FreshnessSeconds = 60
    execution_heartbeat: FreshnessSeconds = 30
    reconciliation: FreshnessSeconds = 120
    persistence: FreshnessSeconds = 60
    risk: FreshnessSeconds = 60

    def max_age(self, check: HealthCheck) -> timedelta:
        return timedelta(
            seconds={
                HealthCheck.DATA: self.data_freshness,
                HealthCheck.BROKER: self.broker_connectivity,
                HealthCheck.HEARTBEAT: self.execution_heartbeat,
                HealthCheck.RECONCILIATION: self.reconciliation,
                HealthCheck.PERSISTENCE: self.persistence,
                HealthCheck.RISK: self.risk,
            }[check]
        )


class _Observation(RiskContract):
    source_id: Identity
    observed_at_utc: UtcTime
    verified: bool = False


class ProbeObservation(_Observation):
    kind: Literal["data_freshness", "broker_connectivity", "execution_heartbeat", "persistence"]
    event_at_utc: UtcTime
    status: ProbeStatus
    sequence: Annotated[int, Field(strict=True, ge=0)] | None = None

    @model_validator(mode="after")
    def _heartbeat_sequence(self) -> "ProbeObservation":
        if self.kind == "execution_heartbeat" and self.sequence is None:
            raise ValueError("Execution heartbeat evidence requires a progress sequence.")
        return self


class ReconciliationObservation(_Observation):
    kind: Literal["reconciliation"] = "reconciliation"
    report: ReconciliationReport


class RiskObservation(_Observation):
    kind: Literal["risk"] = "risk"
    state: LossState


type HealthObservation = Annotated[
    ProbeObservation | ReconciliationObservation | RiskObservation,
    Field(discriminator="kind"),
]


class HealthInspection(RiskContract):
    """Offline request containing one synthetic operating scope and bounded evidence."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    scope: Literal["synthetic"] = "synthetic"
    as_of_utc: UtcTime
    policy: HealthPolicy = Field(default_factory=HealthPolicy)
    calendar: tuple[TradingDayEntry, ...] = Field(default=(), max_length=370)
    observations: tuple[HealthObservation, ...] = Field(default=(), max_length=4096)


class CheckResult(RiskContract):
    check: HealthCheck
    state: HealthState
    reason: HealthReason
    event_at_utc: UtcTime | None = None
    observed_at_utc: UtcTime | None = None
    evidence_sha256: Sha256 | None = None


class HealthEvaluation(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    scope: Literal["synthetic"] = "synthetic"
    as_of_utc: UtcTime
    policy_sha256: Sha256
    calendar_sha256: Sha256 | None
    session: SessionState
    session_reason: HealthReason
    state: HealthState
    recommend_block_new_exposure: bool
    protective_exit_policy: Literal["independent_authorization_required"] = (
        "independent_authorization_required"
    )
    checks: tuple[CheckResult, ...]

    @property
    def fingerprint_sha256(self) -> str:
        return fingerprint(self)


def _session(
    request: HealthInspection,
) -> tuple[SessionState, HealthReason, TradingDayEntry | None, datetime | None]:
    at = request.as_of_utc
    day = at.astimezone(IST).date()
    eligible = [
        row
        for row in request.calendar
        if row.trading_date == day
        and row.availability_time_utc is not None
        and row.availability_time_utc <= at
        and (row.announcement_time_utc is None or row.announcement_time_utc <= at)
        and (row.ingestion_time_utc is None or row.ingestion_time_utc <= at)
    ]
    # Identical repeats are harmless, conflicting revisions cannot establish a closure.
    unique = {fingerprint(row): row for row in eligible}
    if len({row.revision for row in unique.values()}) != len(unique):
        return SessionState.UNKNOWN, HealthReason.CONTRADICTORY_EVIDENCE, None, None
    calendar = ExchangeCalendar.from_revision_log(unique.values())
    entry = calendar.describe_date_as_of(day, known_as_of_utc=at).entry
    if entry is None or entry.availability_source != AvailabilitySource.OBSERVED:
        return SessionState.UNKNOWN, HealthReason.CALENDAR_UNVERIFIED, None, None
    if entry.session is not None:
        for start, end in entry.session.segment_bounds_utc(day):
            if start <= at < end:
                return SessionState.OPEN, HealthReason.VERIFIED, entry, start
    return SessionState.CLOSED, HealthReason.MARKET_CLOSED, entry, None


def _event_time(row: HealthObservation) -> datetime:
    if isinstance(row, RiskObservation):
        return row.state.evaluated_at_utc
    if isinstance(row, ReconciliationObservation):
        return row.report.checked_at_utc
    return row.event_at_utc


def _sequence(row: HealthObservation) -> int | None:
    if isinstance(row, RiskObservation):
        return row.state.sequence
    if isinstance(row, ReconciliationObservation):
        return row.report.snapshot_sequence
    return row.sequence


def _inspect_history(
    rows: list[HealthObservation], at: datetime
) -> tuple[HealthObservation | None, HealthReason | None]:
    source_ids = {row.source_id for row in rows}
    if len(source_ids) != 1:
        return None, HealthReason.CONTRADICTORY_EVIDENCE
    ordered = sorted(
        rows,
        key=lambda row: (
            _event_time(row),
            _sequence(row) or 0,
            row.observed_at_utc,
            not row.verified,
            fingerprint(row),
        ),
    )
    chronology: dict[int | datetime, tuple[object, ...]] = {}
    latest_sequence = -1
    freshest_snapshot: datetime | None = None
    snapshot_ids: dict[str, tuple[object, ...]] = {}
    reconciliation_checks: dict[tuple[int, datetime], str] = {}
    identities: set[tuple[str, str]] = set()
    for row in ordered:
        event = _event_time(row)
        if event > at or row.observed_at_utc > at:
            return None, HealthReason.FUTURE_EVIDENCE
        if event > row.observed_at_utc:
            return None, HealthReason.CONTRADICTORY_EVIDENCE
        seq = _sequence(row)
        if seq is not None:
            if seq < latest_sequence:
                return None, HealthReason.CONTRADICTORY_EVIDENCE
            latest_sequence = seq
        evidence: tuple[object, ...]
        if isinstance(row, ReconciliationObservation):
            report = row.report
            if report.snapshot_at_utc > at or report.local_at_utc > at:
                return None, HealthReason.FUTURE_EVIDENCE
            if (
                max(report.local_at_utc, report.snapshot_at_utc) > event
                or (freshest_snapshot is not None and report.snapshot_at_utc < freshest_snapshot)
                or (
                    report.status == ReconciliationStatus.VERIFIED
                    and (
                        report.findings
                        or report.missed_fill_ids
                        or report.local_at_utc != report.snapshot_at_utc
                    )
                )
            ):
                return None, HealthReason.CONTRADICTORY_EVIDENCE
            freshest_snapshot = report.snapshot_at_utc
            evidence = (report.snapshot_at_utc, report.snapshot_id, report.snapshot_sha256)
            snapshot_key = (report.snapshot_sequence, *evidence)
            digest = report.fingerprint_sha256
            if (
                snapshot_ids.setdefault(report.snapshot_id, snapshot_key) != snapshot_key
                or reconciliation_checks.setdefault((report.snapshot_sequence, event), digest)
                != digest
            ):
                return None, HealthReason.CONTRADICTORY_EVIDENCE
        elif isinstance(row, RiskObservation):
            # Existing admission contract validates the relationship between status and reason.
            try:
                admission = row.state.admission
            except ValidationError:
                return None, HealthReason.CONTRADICTORY_EVIDENCE
            identities.add((admission.portfolio_id, admission.policy_sha256))
            if (
                len(identities) > 1
                or row.state.last_good.marked_at_utc > event
                or (row.state.emergency is not None)
                != (admission.status == LossStatus.EMERGENCY_HALT)
            ):
                return None, HealthReason.CONTRADICTORY_EVIDENCE
            evidence = (event, admission.state_sha256)
        else:
            evidence = (event, row.status)
        key = event if seq is None else seq
        if chronology.setdefault(key, evidence) != evidence:
            return None, HealthReason.CONTRADICTORY_EVIDENCE
    return ordered[-1], None


def _observed_state(row: HealthObservation) -> tuple[HealthState, HealthReason]:
    if isinstance(row, RiskObservation):
        match row.state.admission.status:
            case LossStatus.EMERGENCY_HALT:
                return HealthState.CRITICAL, HealthReason.RISK_EMERGENCY_HALT
            case LossStatus.EXPOSURE_HALT:
                return HealthState.CRITICAL, HealthReason.RISK_EXPOSURE_HALT
            case LossStatus.WARNING | LossStatus.REVIEW:
                return HealthState.DEGRADED, HealthReason.RISK_WARNING
            case _:
                if not row.state.valuation_valid:
                    return HealthState.UNKNOWN, HealthReason.UNVERIFIED_EVIDENCE
    elif isinstance(row, ReconciliationObservation):
        if row.report.status == ReconciliationStatus.UNRESOLVED:
            return HealthState.CRITICAL, HealthReason.RECONCILIATION_UNRESOLVED
        if row.report.status == ReconciliationStatus.TIMING_DIFFERENCE:
            return HealthState.DEGRADED, HealthReason.RECONCILIATION_PENDING
    else:
        match row.status:
            case ProbeStatus.UNKNOWN:
                return HealthState.UNKNOWN, HealthReason.UNVERIFIED_EVIDENCE
            case ProbeStatus.IMPAIRED:
                return HealthState.DEGRADED, HealthReason.PROBE_IMPAIRED
            case ProbeStatus.FAILED:
                return HealthState.CRITICAL, HealthReason.PROBE_FAILED
    return HealthState.HEALTHY, HealthReason.VERIFIED


def _evaluate_check(
    check: HealthCheck,
    rows: list[HealthObservation],
    request: HealthInspection,
    session: SessionState,
    segment_open: datetime | None,
) -> CheckResult:
    closed_feed = check == HealthCheck.DATA and session == SessionState.CLOSED
    if not rows:
        return CheckResult(
            check=check,
            state=HealthState.HEALTHY if closed_feed else HealthState.UNKNOWN,
            reason=HealthReason.NOT_EXPECTED_WHILE_CLOSED
            if closed_feed
            else HealthReason.MISSING_EVIDENCE,
        )
    row, invalid = _inspect_history(rows, request.as_of_utc)
    if row is None:
        return CheckResult(
            check=check,
            state=HealthState.CRITICAL,
            reason=invalid or HealthReason.CONTRADICTORY_EVIDENCE,
        )
    event_at = (
        row.report.snapshot_at_utc
        if isinstance(row, ReconciliationObservation)
        else (_event_time(row))
    )
    if row.verified:
        state, reason = _observed_state(row)
    else:
        state, reason = HealthState.UNKNOWN, HealthReason.UNVERIFIED_EVIDENCE
    if state != HealthState.CRITICAL:
        if closed_feed:
            state, reason = HealthState.HEALTHY, HealthReason.NOT_EXPECTED_WHILE_CLOSED
        elif state != HealthState.UNKNOWN:
            if segment_open is not None and check == HealthCheck.DATA and event_at < segment_open:
                state, reason = HealthState.DEGRADED, HealthReason.AWAITING_SESSION_DATA
            elif request.as_of_utc - event_at > request.policy.max_age(check):
                state, reason = HealthState.DEGRADED, HealthReason.STALE_EVIDENCE
    return CheckResult(
        check=check,
        state=state,
        reason=reason,
        event_at_utc=event_at,
        observed_at_utc=row.observed_at_utc,
        evidence_sha256=fingerprint(row),
    )


def evaluate_health(request: HealthInspection) -> HealthEvaluation:
    """Evaluate one explicit cutoff without polling a clock or touching execution state."""
    grouped: dict[HealthCheck, list[HealthObservation]] = defaultdict(list)
    for row in request.observations:
        grouped[HealthCheck(row.kind)].append(row)
    session, session_reason, calendar, opened = _session(request)
    checks = tuple(
        _evaluate_check(check, grouped[check], request, session, opened) for check in HealthCheck
    )
    states = {row.state for row in checks}
    if session_reason == HealthReason.CONTRADICTORY_EVIDENCE:
        states.add(HealthState.CRITICAL)
    elif session == SessionState.UNKNOWN:
        states.add(HealthState.UNKNOWN)
    overall = next(
        state
        for state in (
            HealthState.CRITICAL,
            HealthState.UNKNOWN,
            HealthState.DEGRADED,
            HealthState.HEALTHY,
        )
        if state in states
    )
    return HealthEvaluation(
        as_of_utc=request.as_of_utc,
        policy_sha256=fingerprint(request.policy),
        calendar_sha256=None if calendar is None else fingerprint(calendar),
        session=session,
        session_reason=session_reason,
        state=overall,
        recommend_block_new_exposure=overall != HealthState.HEALTHY or session != SessionState.OPEN,
        checks=checks,
    )
