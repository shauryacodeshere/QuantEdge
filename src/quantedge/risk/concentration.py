"""Decision-scoped sector and direct positive-correlation exposure limits."""

from datetime import datetime, timedelta
from decimal import Decimal
from math import sqrt

from quantedge.features.alignment import is_stale, return_pair_moments
from quantedge.market_data import IST, AdjustmentStatus, AvailabilitySource
from quantedge.risk.contracts import (
    ConcentrationAssessment,
    ConcentrationEvidence,
    ConcentrationLimits,
    CorrelationEstimate,
    CorrelationLimit,
    IntervalReturn,
    Reason,
    ReturnHistory,
    RiskContext,
    SectorClassification,
    SectorLimit,
)

type Interval = tuple[datetime, datetime]
type Headroom = tuple[str, Reason, Decimal, Decimal]


def _sector(
    policy: SectorLimit,
    evidence: ConcentrationEvidence,
    instruments: set[str],
    decision: datetime,
) -> tuple[dict[str, str], Reason]:
    latest: dict[str, SectorClassification] = {}
    conflicts: set[str] = set()
    for row in evidence.classifications:
        if row.taxonomy_id != policy.taxonomy_id or row.instrument_id not in instruments:
            continue
        previous = latest.get(row.instrument_id)
        if previous is not None and (row.effective_from, row.available_at_utc) == (
            previous.effective_from,
            previous.available_at_utc,
        ):
            if row != previous:
                conflicts.add(row.instrument_id)
        else:
            conflicts.discard(row.instrument_id)
        latest[row.instrument_id] = row
    if instruments - latest.keys():
        return {}, Reason.MISSING_SECTOR
    today = decision.astimezone(IST).date()
    if conflicts or any(
        not row.verified
        or row.availability_source != AvailabilitySource.OBSERVED
        or (row.effective_until is not None and row.effective_until <= today)
        for row in latest.values()
    ):
        return {}, Reason.INVALID_SECTOR
    return {instrument: row.sector_id for instrument, row in latest.items()}, Reason.OK


def _window(
    history: ReturnHistory,
    start: datetime,
) -> tuple[dict[Interval, IntervalReturn], Reason]:
    if history.adjustment_status != AdjustmentStatus.RAW:
        return {}, Reason.INVALID_RETURN_HISTORY
    window: dict[Interval, IntervalReturn] = {}
    previous_end = start
    for row in history.observations:
        if row.start_at_utc < start:
            continue
        if (
            row.availability_source != AvailabilitySource.OBSERVED
            or row.start_at_utc < previous_end
        ):
            return {}, Reason.INVALID_RETURN_HISTORY
        window[row.interval] = row
        previous_end = row.end_at_utc
    return window, Reason.OK


def _correlations(
    policy: CorrelationLimit,
    evidence: ConcentrationEvidence,
    target: str,
    peers: set[str],
    decision: datetime,
) -> tuple[tuple[CorrelationEstimate, ...], Reason]:
    if not peers:
        return (), Reason.OK
    histories = {
        row.instrument_id: row for row in evidence.histories if row.timeframe == policy.timeframe
    }
    if {target, *peers} - histories.keys():
        return (), Reason.MISSING_RETURN_HISTORY
    start = decision - timedelta(seconds=policy.lookback_seconds)
    max_age = timedelta(seconds=policy.max_age_seconds)
    base, reason = _window(histories[target], start)
    if reason != Reason.OK:
        return (), reason
    results = []
    for peer in sorted(peers):
        other, reason = _window(histories[peer], start)
        if reason != Reason.OK:
            return (), reason
        # Base insertion order is chronological. Exact endpoints rule out partial overlaps.
        aligned = [(row, other[key]) for key, row in base.items() if key in other]
        if len(aligned) < policy.min_observations:
            return (), Reason.INSUFFICIENT_ALIGNED_RETURNS
        last_base, last_peer = aligned[-1]
        if is_stale(
            last_base.end_at_utc,
            max(last_base.available_at_utc, last_peer.available_at_utc),
            decision,
            max_age,
        ):
            return (), Reason.STALE_CORRELATION
        pairs = [(x.value, y.value, False) for x, y in aligned]
        cov, var_x, var_y, _ = return_pair_moments(pairs)
        denom = sqrt(var_x) * sqrt(var_y)
        if not denom:
            return (), Reason.CONSTANT_RETURNS
        value = max(-1.0, min(1.0, cov / denom))
        results.append(
            CorrelationEstimate(instrument_id=peer, observations=len(aligned), coefficient=value)
        )
    return tuple(results), Reason.OK


def concentration_headrooms(
    policy: ConcentrationLimits,
    context: RiskContext,
    target: str,
    notionals: dict[str, Decimal],
    equity: Decimal,
    unit: Decimal,
) -> tuple[list[Headroom], ConcentrationAssessment | None, Reason]:
    evidence = context.concentration or ConcentrationEvidence()
    headrooms: list[Headroom] = []
    sector_id = None
    sector_exposure = None
    correlated: tuple[str, ...] = ()
    estimates: tuple[CorrelationEstimate, ...] = ()
    correlated_exposure = None
    if policy.sector is not None:
        sectors, reason = _sector(
            policy.sector, evidence, {target, *notionals}, context.decision_at_utc
        )
        if reason != Reason.OK:
            return [], None, reason
        sector_id = sectors[target]
        sector_exposure = sum(
            (n for name, n in notionals.items() if sectors[name] == sector_id), Decimal(0)
        )
        headrooms.append(
            (
                "sector_exposure",
                Reason.SECTOR_EXPOSURE_LIMIT,
                equity * policy.sector.max_exposure_fraction - sector_exposure,
                unit,
            )
        )
    if policy.correlation is not None:
        estimates, reason = _correlations(
            policy.correlation,
            evidence,
            target,
            notionals.keys() - {target},
            context.decision_at_utc,
        )
        if reason != Reason.OK:
            return [], None, reason
        correlated = tuple(
            row.instrument_id
            for row in estimates
            if Decimal(str(row.coefficient)) >= policy.correlation.positive_threshold
        )
        correlated_exposure = notionals.get(target, Decimal(0)) + sum(
            (notionals[name] for name in correlated), Decimal(0)
        )
        headrooms.append(
            (
                "correlated_exposure",
                Reason.CORRELATED_EXPOSURE_LIMIT,
                equity * policy.correlation.max_exposure_fraction - correlated_exposure,
                unit,
            )
        )
    return (
        headrooms,
        ConcentrationAssessment(
            sector_id=sector_id,
            sector_exposure=sector_exposure,
            correlated_exposure=correlated_exposure,
            correlated_instruments=correlated,
            correlations=estimates,
        ),
        Reason.OK,
    )
