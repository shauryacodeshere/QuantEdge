"""Verify fixed as-of universe selection against archived reference evidence."""

from datetime import timedelta

from quantedge.backtesting.contracts import (
    BacktestConfig,
    ResearchRunMode,
    UniverseProvenance,
)
from quantedge.backtesting.exceptions import BacktestGovernanceError
from quantedge.backtesting.fingerprints import digest
from quantedge.market_data import IST, AvailabilitySource
from quantedge.reference_data import ReferenceDataError, ReferenceDataRepository


def resolve_universe(
    config: BacktestConfig,
    *,
    instruments: tuple[str, ...],
    snapshot_id: str | None,
    repository: ReferenceDataRepository | None,
    synthetic: bool,
) -> UniverseProvenance:
    selected = config.universe_selection
    members = tuple(sorted(instruments))
    effective = config.start_time_utc.astimezone(IST).date()
    authoritative = config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
    if selected is None:
        if authoritative:
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST requires as-of universe evidence."
            )
        return UniverseProvenance(
            kind="synthetic_exploratory" if synthetic else "declared_exploratory",
            effective_date=effective,
            instrument_ids=members,
            reference_snapshot_id=snapshot_id,
        )

    if repository is None or snapshot_id is None or selected.reference_snapshot_id != snapshot_id:
        raise BacktestGovernanceError(
            "Universe evidence must match the dataset reference snapshot."
        )
    cutoff = selected.known_as_of_utc
    if (
        not timedelta(0)
        <= config.start_time_utc - cutoff
        <= timedelta(seconds=selected.max_age_seconds)
    ):
        raise BacktestGovernanceError("Universe cutoff is stale or future-known.")
    try:
        snapshot, registry = repository.verify_constituent_snapshot(snapshot_id)
    except ReferenceDataError as exc:
        raise BacktestGovernanceError(f"Cannot verify universe snapshot: {exc}") from exc
    if authoritative and snapshot.contains_synthetic_fixtures:
        raise BacktestGovernanceError(
            "Synthetic reference snapshots cannot certify an authoritative universe."
        )

    windows = tuple(
        win
        for win in registry.coverage_known_as_of(cutoff)
        if win.index_id == selected.index_id and win.coverage_from <= effective <= win.coverage_to
    )
    if not windows or any(
        not win.is_complete or (authoritative and win.is_synthetic) for win in windows
    ):
        raise BacktestGovernanceError(
            "Universe coverage is missing or incomplete at the as-of cutoff."
        )
    records = tuple(
        rec
        for rec in registry.records_known_as_of(cutoff)
        if rec.index_id == selected.index_id and rec.covers_date(effective)
    )
    if not records or any(
        rec.availability_source != AvailabilitySource.OBSERVED
        or rec.availability_time_utc is None
        or (
            rec.announcement_time_utc is not None
            and rec.announcement_time_utc > rec.availability_time_utc
        )
        for rec in records
    ):
        raise BacktestGovernanceError("Universe membership requires observed as-of evidence.")
    if tuple(sorted(rec.instrument_id for rec in records)) != members:
        raise BacktestGovernanceError(
            "As-of membership and the strategy's complete universe disagree."
        )

    return UniverseProvenance(
        kind="reference_as_of",
        instrument_ids=members,
        effective_date=effective,
        index_id=selected.index_id,
        known_as_of_utc=cutoff,
        reference_snapshot_id=snapshot_id,
        reference_content_sha256=snapshot.content_fingerprint_sha256,
        selection_sha256=digest(
            {
                "membership": [rec.model_dump(mode="json") for rec in records],
                "coverage": [win.model_dump(mode="json") for win in windows],
            }
        ),
    )
