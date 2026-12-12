"""A frozen universe uses the membership and coverage visible at its selection cutoff."""

from datetime import UTC, datetime, timedelta

import pytest

from quantedge.backtesting.contracts import BacktestConfig, IndexUniverseSelection, ResearchRunMode
from quantedge.backtesting.exceptions import BacktestGovernanceError
from quantedge.backtesting.universe import resolve_universe
from quantedge.market_data import AvailabilitySource, Timeframe
from quantedge.reference_data import (
    IndexConstituentRecord,
    IndexCoverageWindow,
    LocalFixtureBundle,
    ReferenceDataRepository,
    SourceProvenance,
)

CUTOFF = datetime(2025, 1, 8, 4, tzinfo=UTC)
INDEX = "NSE:IDX:NIFTY50"


def _repository(path, *, coverage_delay=0):
    repo = ReferenceDataRepository(path)
    old = IndexConstituentRecord(
        record_id="member-a",
        index_id=INDEX,
        instrument_id="A",
        effective_from=CUTOFF.date() - timedelta(days=1),
        availability_time_utc=CUTOFF - timedelta(days=1),
        availability_source=AvailabilitySource.OBSERVED,
        ingestion_time_utc=CUTOFF - timedelta(days=1),
        source_id="fixture",
    )
    window = IndexCoverageWindow(
        coverage_id="complete",
        index_id=INDEX,
        coverage_from=CUTOFF.date(),
        coverage_to=CUTOFF.date(),
        is_complete=True,
        ingestion_time_utc=CUTOFF + timedelta(seconds=coverage_delay),
        source_id="fixture",
    )
    bundle = LocalFixtureBundle(
        is_synthetic=False,
        provenance=SourceProvenance(
            source_id="fixture", source_name="Local test", is_synthetic=False
        ),
        index_constituents=(old,),
        index_coverage=(window,),
    )
    repo.import_bundle(bundle)
    snap = repo.create_snapshot()
    return repo, bundle, snap


def _config(snapshot_id):
    return BacktestConfig(
        strategy_id="phase3d3a",
        dataset_id="fixture",
        dataset_version="v1",
        instrument_ids=("A",),
        timeframes=(Timeframe.D1,),
        start_time_utc=CUTOFF,
        end_time_utc=CUTOFF + timedelta(hours=6),
        run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
        universe_selection=IndexUniverseSelection(
            index_id=INDEX,
            reference_snapshot_id=snapshot_id,
            known_as_of_utc=CUTOFF,
        ),
    )


def _resolve(config, repo, snapshot_id, names=("A",)):
    return resolve_universe(
        config,
        instruments=names,
        snapshot_id=snapshot_id,
        repository=repo,
        synthetic=False,
    )


def test_future_revisions_do_not_rewrite_known_universe(tmp_path):
    repo, bundle, base_snapshot = _repository(tmp_path / "reference.sqlite")
    base = _resolve(_config(base_snapshot.snapshot_id), repo, base_snapshot.snapshot_id)
    original = bundle.index_constituents[0]
    revised = original.model_copy(
        update={
            "revision": 2,
            "effective_to": CUTOFF.date() - timedelta(days=1),
            "availability_time_utc": CUTOFF + timedelta(days=1),
        }
    )
    addition = original.model_copy(
        update={
            "record_id": "member-b",
            "instrument_id": "B",
            "effective_from": CUTOFF.date(),
            "availability_time_utc": CUTOFF + timedelta(days=1),
        }
    )
    repo.import_bundle(bundle.model_copy(update={"index_constituents": (revised, addition)}))
    future = repo.create_snapshot()
    result = _resolve(_config(future.snapshot_id), repo, future.snapshot_id)
    assert result.instrument_ids == base.instrument_ids == ("A",)
    assert result.selection_sha256 == base.selection_sha256
    assert result.reference_content_sha256 != base.reference_content_sha256
    with pytest.raises(BacktestGovernanceError, match="no longer matches"):
        _resolve(_config(base_snapshot.snapshot_id), repo, base_snapshot.snapshot_id)
    with pytest.raises(BacktestGovernanceError, match="complete universe disagree"):
        _resolve(_config(future.snapshot_id), repo, future.snapshot_id, ("B",))


def test_authoritative_cutoff_age_coverage_and_identity_fail_closed(tmp_path):
    repo, _, snapshot = _repository(tmp_path / "late.sqlite", coverage_delay=30)
    config = _config(snapshot.snapshot_id)
    with pytest.raises(BacktestGovernanceError, match="coverage is missing"):
        _resolve(config, repo, snapshot.snapshot_id)
    with pytest.raises(BacktestGovernanceError, match="dataset reference snapshot"):
        _resolve(config, repo, "refsnap_mismatched")
    for offset in (timedelta(days=-10), timedelta(seconds=1)):
        selection = config.universe_selection.model_copy(
            update={"known_as_of_utc": CUTOFF + offset}
        )
        with pytest.raises(BacktestGovernanceError, match="stale or future-known"):
            _resolve(
                config.model_copy(update={"universe_selection": selection}),
                repo,
                snapshot.snapshot_id,
            )
