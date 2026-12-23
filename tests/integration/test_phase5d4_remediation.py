"""Audit regressions for logical datasets, closing grace and decision-scoped metadata."""

from datetime import timedelta

import pytest

from quantedge.backtesting import run_backtest_replay
from quantedge.market_data import InstrumentLifecycleEvent, InstrumentRegistry
from quantedge.market_data.strategy_metadata import project_strategy_instrument
from quantedge.research.governed_warehouse import (
    GovernedStrategyBinding,
    GovernedWarehouseResult,
)
from quantedge.strategies import BarCountProbeStrategy
from tests.integration.test_governed_warehouse import (
    CLOSE,
    MINUTE,
    OPEN,
    PEER,
    SYMBOL,
    binding,
    setup,
)
from tests.unit.test_pretrade_risk import instrument


def lifecycle(event_id, *, available, effective, kind="DELISTING", **fields):
    return InstrumentLifecycleEvent(
        event_id=event_id,
        instrument_id=SYMBOL,
        event_type=kind,
        effective_date=effective,
        availability_source="OBSERVED" if available is not None else "UNKNOWN",
        announcement_time_utc=available,
        availability_time_utc=available,
        ingestion_time_utc=OPEN + timedelta(days=90),
        source_id="synthetic_5d2d",
        **fields,
    )


def independent_build(path, **kwargs):
    return setup(path, symbols=(SYMBOL, PEER), owners=("fixture", "other"), **kwargs)


def run_build(fixture):
    return fixture.run(strategies=(binding("fixture"), binding("other", name=PEER)))


def audit_announced_delisting():
    announce = OPEN + timedelta(days=20)
    effective = OPEN.date() + timedelta(days=30)
    return lifecycle("synthetic_delisting_5d4", available=announce, effective=effective)


def test_m1_fresh_seals_and_partition_layout_reproduce_semantics(tmp_path):
    one = independent_build(tmp_path / "one", buckets=1)
    two = independent_build(tmp_path / "two", buckets=16, reverse_instruments=True)
    first = run_build(one)
    second = run_build(two)
    assert len(first.manifest_checksums) == 1
    assert len(second.manifest_checksums) == 2
    assert first.dataset.snapshot_digest != second.dataset.snapshot_digest
    assert first.physical_provenance_sha256 != second.physical_provenance_sha256
    assert first.logical_dataset_sha256 == second.logical_dataset_sha256
    assert first.replay.decisions == second.replay.decisions
    assert first.replay_sha256 == second.replay_sha256
    assert first.execution_sha256 == second.execution_sha256
    assert first.accounting_sha256 == second.accounting_sha256
    assert first.result_sha256 == second.result_sha256
    assert GovernedWarehouseResult.model_validate_json(first.model_dump_json()) == first


def test_m1_attached_quality_report_preserves_logical_identity_and_physical_custody(tmp_path):
    from quantedge.backtesting import BacktestGovernanceError
    from quantedge.market_data import Timeframe
    from quantedge.quality.reconciler import reconcile_dataset_coverage
    from quantedge.quality.report_store import QualityReportStore

    def quality(fixture):
        args = fixture.arguments
        config = args["config"]
        warehouse = args["warehouse"]
        report = reconcile_dataset_coverage(
            warehouse=warehouse,
            registry=args["registry"],
            calendar=args["reference_repository"].load_calendar(),
            dataset_id=config.dataset_id,
            dataset_version=config.dataset_version,
            instrument_ids=config.instrument_ids,
            timeframe=Timeframe.M1,
            start_date=OPEN.date(),
            end_date=OPEN.date(),
            as_of_utc=CLOSE,
            reference_snapshot=fixture.snapshot,
        )
        return report, QualityReportStore(warehouse.config.warehouse_root)

    one = independent_build(tmp_path / "one", buckets=1)
    two = independent_build(tmp_path / "two", buckets=16, reverse_instruments=True)
    report_a, store_a = quality(one)
    report_b, store_b = quality(two)
    store_a.save_report(report_a)
    store_b.save_report(report_b)
    first, second = run_build(one), run_build(two)
    assert first.quality_report is not None and second.quality_report is not None
    assert first.quality_report.checksum_sha256 != second.quality_report.checksum_sha256
    assert first.logical_dataset_sha256 == second.logical_dataset_sha256
    assert first.logical_quality_sha256 is not None
    assert first.logical_quality_sha256 == second.logical_quality_sha256
    assert first.result_sha256 == second.result_sha256
    assert first.physical_provenance_sha256 != second.physical_provenance_sha256

    # A semantically equivalent quality report still belongs to its original physical seal.
    store_b.save_report(report_a)
    with pytest.raises(BacktestGovernanceError, match="Quality evidence does not match"):
        run_build(two)


@pytest.mark.parametrize(
    "changes",
    [
        {"prices": {5: (100, 99, 101)}},
        {"volumes": {5: 300}},
        {"delayed": {13: 1}},
        {"missing": (13,)},
        {"lifecycle": (audit_announced_delisting(),)},
    ],
    ids=["price", "volume", "availability", "coverage", "reference"],
)
def test_m1_meaningful_input_changes_change_logical_digest(tmp_path, changes):
    original = run_build(independent_build(tmp_path / "original"))
    modified = run_build(independent_build(tmp_path / "modified", **changes))
    assert original.logical_dataset_sha256 != modified.logical_dataset_sha256
    assert original.replay_sha256 != modified.replay_sha256
    assert original.result_sha256 != modified.result_sha256


def test_m1_legacy_report_keeps_original_full_artifact_fingerprint(tmp_path):
    from quantedge.backtesting.fingerprints import digest

    payload = setup(tmp_path).run().model_dump(mode="json")
    payload["schema_version"] = "1.0.0"
    payload.pop("logical_dataset_sha256")
    legacy = GovernedWarehouseResult.model_validate(payload)
    assert legacy.result_sha256 == digest(payload)
    assert legacy.physical_provenance_sha256 == legacy.result_sha256


@pytest.mark.parametrize(
    ("seconds", "age", "coverage", "has_close"),
    [
        (0, 120, 14, True),
        (1, 120, 14, True),
        (5, 120, 14, True),
        (6, 120, 13, False),
        (4, 3, 13, False),
    ],
)
def test_m2_close_grace_uses_observed_and_processing_cutoffs(
    tmp_path, seconds, age, coverage, has_close
):
    result = setup(
        tmp_path, delayed={13: seconds, 27: seconds}, sessions=2, max_valuation_age=age
    ).run()
    assert result.coverage.eligible_valuation_minutes == 2 * coverage
    assert (
        "missing_or_ineligible_minute_coverage" in result.coverage.quality_limitations
    ) != has_close
    first_close = [
        state.last_good.closing
        for state in result.replay.loss_transitions
        if state.last_good.closing and state.last_good.closing.economic_at_utc == CLOSE
    ]
    assert bool(first_close) == has_close
    if first_close:
        assert first_close[0].marks[0].available_at_utc == CLOSE + timedelta(seconds=seconds)
    assert all(fill.fill_time_utc < CLOSE for fill in result.replay.execution.fills)


def test_m2_staggered_close_contributes_to_next_session_correlation(tmp_path):
    delays = {(13, SYMBOL): 1, (13, PEER): 5}
    fixture = independent_build(tmp_path, delayed=delays, sessions=2)
    policy = fixture.arguments["risk_policy"]
    correlation = policy.concentration.correlation.model_copy(
        update={
            "lookback_seconds": 90000,
            "max_age_seconds": 90000,
        }
    )
    policy = policy.model_copy(
        update={
            "concentration": policy.concentration.model_copy(update={"correlation": correlation}),
        }
    )

    class NextSessionEntry(BarCountProbeStrategy):
        def on_market_observation(self, batch, context):
            signals = super().on_market_observation(batch, context)
            return signals if context.current_time_utc == OPEN + timedelta(days=1) + MINUTE else ()

    strategies = tuple(
        GovernedStrategyBinding(
            NextSessionEntry(
                strategy_id=owner,
                target_instrument_id=name,
                emit_every_n_bars=1,
                record_observations=False,
            ),
            request_quantity=5,
            stop_distance_ticks=100,
        )
        for owner, name in (("fixture", SYMBOL), ("other", PEER))
    )
    result = fixture.run(risk_policy=policy, strategies=strategies)
    assert result.coverage.eligible_valuation_minutes == 56
    assert "missing_or_ineligible_minute_coverage" not in result.coverage.quality_limitations
    first, second = result.replay.decisions
    assert first.quantity == second.quantity == 5
    (estimate,) = second.sizing.concentration.correlations
    assert estimate.observations == 13
    assert estimate.coefficient == pytest.approx(1)


def test_m2_missing_peer_stays_incomplete_even_with_valid_delayed_close(tmp_path):
    result = independent_build(tmp_path, delayed={(13, SYMBOL): 1, (13, PEER): 6})
    report = run_build(result)
    assert report.coverage.eligible_valuation_minutes == 27
    assert "missing_or_ineligible_minute_coverage" in report.coverage.quality_limitations


def test_m3_lifecycle_is_visible_from_announcement_and_applies_on_effective_date():
    event = audit_announced_delisting()
    announced = event.availability_time_utc
    effective = event.effective_date
    canonical = instrument(delisting_date=effective, lifecycle_events=(event,))
    before = project_strategy_instrument(canonical, announced - timedelta(microseconds=1))
    exact = project_strategy_instrument(canonical, announced)
    after = project_strategy_instrument(canonical, announced + timedelta(seconds=1))
    assert before.delisting_date is None and not before.lifecycle_events
    for view in (exact, after):
        assert view.delisting_date == effective
        assert view.lifecycle_events[0].availability_time_utc == announced
        assert "ingestion_time_utc" not in view.lifecycle_events[0].model_dump()
        assert view.trading_status_on(announced.date()).value == "ACTIVE"
    effective_at = OPEN + timedelta(days=30)
    assert (
        project_strategy_instrument(canonical, effective_at).trading_status_on(effective).value
        == "DELISTED"
    )
    assert canonical.delisting_date == effective
    assert canonical.lifecycle_events == (event,)


def test_m3_unknown_lifecycle_availability_is_withheld_after_effective_date():
    event = lifecycle(
        "unknown_delisting", available=None, effective=OPEN.date() + timedelta(days=4)
    )
    canonical = instrument(delisting_date=event.effective_date, lifecycle_events=(event,))
    projected = project_strategy_instrument(canonical, OPEN + timedelta(days=5))
    assert not projected.lifecycle_events and projected.delisting_date is None


def test_m3_suspension_and_resumption_respect_distinct_observed_cutoffs():
    from quantedge.market_data import InstrumentTradingStatus

    suspension = lifecycle(
        "suspended",
        kind="TEMPORARY_SUSPENSION",
        available=OPEN + timedelta(minutes=1),
        effective=OPEN.date(),
    )
    resumed_at = OPEN + timedelta(days=1, minutes=1)
    resumption = lifecycle(
        "resumed", kind="RESUMPTION", available=resumed_at, effective=resumed_at.date()
    )
    canonical = instrument(lifecycle_events=(suspension, resumption))
    prior = project_strategy_instrument(canonical, OPEN)
    assert prior == project_strategy_instrument(instrument(), OPEN)

    just_before = resumed_at - timedelta(microseconds=1)
    paused = project_strategy_instrument(canonical, just_before)
    assert paused == project_strategy_instrument(
        instrument(lifecycle_events=(suspension,)), just_before
    )
    assert paused.trading_status_on(just_before.date()) == (
        InstrumentTradingStatus.TEMPORARILY_SUSPENDED
    )
    assert not paused.is_tradable_on(just_before.date())

    resumed = project_strategy_instrument(canonical, resumed_at)
    assert resumed.is_tradable_on(resumed_at.date())
    assert tuple(event.event_id for event in resumed.lifecycle_events) == ("suspended", "resumed")


def test_m3_later_observed_lifecycle_revision_and_future_spec_are_separate():
    from quantedge.market_data import InstrumentSpecification

    first = audit_announced_delisting()
    revised = lifecycle(
        "revised_delisting",
        available=OPEN + timedelta(days=22),
        effective=first.effective_date + timedelta(days=3),
    )
    listed = lifecycle(
        "announced_listing",
        kind="LISTING",
        available=OPEN + timedelta(days=19),
        effective=OPEN.date() + timedelta(days=20),
    )
    switch = lifecycle(
        "announced_symbol",
        kind="SYMBOL_CHANGE",
        available=OPEN + timedelta(days=21),
        effective=OPEN.date() + timedelta(days=25),
        previous_symbol="OLD",
        new_symbol="NEW",
    )
    old = InstrumentSpecification(
        spec_effective_from=OPEN.date() - timedelta(days=10),
        spec_effective_to=OPEN.date() + timedelta(days=24),
        symbol="OLD",
        lot_size=5,
        tick_size="0.05",
        is_tradable=True,
        provider_symbols={"synthetic": "OLD-PROVIDER"},
    )
    new = InstrumentSpecification(
        spec_effective_from=switch.effective_date,
        symbol="NEW",
        lot_size=10,
        tick_size="0.10",
        is_tradable=True,
        provider_symbols={"synthetic": "NEW-PROVIDER"},
    )
    canonical = instrument(lifecycle_events=(first, revised, switch)).model_copy(
        update={"symbol": "NEW", "specifications": (old, new)}
    )
    canonical = canonical.model_validate(canonical.model_dump(mode="json"))
    before = project_strategy_instrument(canonical, first.availability_time_utc)
    exact = project_strategy_instrument(canonical, switch.availability_time_utc)
    correction = project_strategy_instrument(canonical, revised.availability_time_utc)
    after = project_strategy_instrument(canonical, OPEN + timedelta(days=25))
    assert before.symbol == SYMBOL and len(before.specifications) == 1
    assert before.specifications[0].spec_effective_to is None
    assert not before.specifications[0].provider_symbols
    assert exact.symbol == "OLD" and exact.lifecycle_events[0].new_symbol == "NEW"
    assert before.delisting_date == first.effective_date
    assert correction.delisting_date == revised.effective_date
    assert after.symbol == "NEW" and after.specifications[0].lot_size == 10
    assert canonical.specifications == (old, new)

    new_listing = instrument().model_copy(
        update={"listing_date": listed.effective_date, "lifecycle_events": (listed,)}
    )
    new_listing = new_listing.model_validate(new_listing.model_dump(mode="json"))
    assert project_strategy_instrument(new_listing, OPEN).listing_date is None
    assert project_strategy_instrument(new_listing, listed.availability_time_utc).listing_date == (
        listed.effective_date
    )


@pytest.mark.parametrize("governed", [False, True])
def test_m3_strategy_cannot_condition_an_intent_on_future_delisting(tmp_path, governed):
    from quantedge.backtesting import FixedLotSyntheticIntentProposer

    event = audit_announced_delisting()
    fixture = setup(tmp_path, lifecycle=(event,), warmup=0)
    registry = InstrumentRegistry.from_instruments(
        (instrument(delisting_date=event.effective_date, lifecycle_events=(event,)),)
    )

    class LookAheadBuyer(BarCountProbeStrategy):
        exposed = 0

        def validate_configuration(self, registry=None):
            assert registry.get(SYMBOL).delisting_date is None
            assert not registry.get(SYMBOL).lifecycle_events

        def on_market_observation(self, batch, context):
            view = context.get_instrument_metadata(SYMBOL)
            self.exposed += int(view.delisting_date is not None)
            signals = super().on_market_observation(batch, context)
            return signals if view.delisting_date is not None else ()

    strategy = LookAheadBuyer(
        strategy_id="fixture",
        target_instrument_id=SYMBOL,
        emit_every_n_bars=1,
        record_observations=False,
    )
    if governed:
        report = fixture.run(
            registry=registry,
            strategies=(GovernedStrategyBinding(strategy, 5, 100),),
        )
        assert not report.intents and not report.replay.execution.fills
    else:
        config = fixture.arguments["config"].model_copy(
            update={
                "execution_policy": None,
                "accounting_policy": None,
            }
        )
        report = run_backtest_replay(
            warehouse=fixture.arguments["warehouse"],
            config=config,
            strategy=strategy,
            registry=registry,
            calendar=fixture.arguments["reference_repository"].load_calendar(),
            order_proposer=FixedLotSyntheticIntentProposer(quantity_per_signal=5),
        )
        assert not report.signals and not report.execution_report.fills
    assert strategy.exposed == 0 and registry.get(SYMBOL).delisting_date == event.effective_date


def test_m2_staggered_held_owners_share_the_certified_close(tmp_path):
    from quantedge.portfolio import ProductType

    fixture = independent_build(tmp_path, delayed={(13, SYMBOL): 1, (13, PEER): 5})
    policy = fixture.arguments["risk_policy"]
    budgets = tuple(
        row.model_copy(update={"product_type": ProductType.DELIVERY})
        for row in policy.allocation.strategies
    )
    policy = policy.model_copy(
        update={
            "allocation": policy.allocation.model_copy(
                update={"strategies": budgets},
            )
        }
    )
    report = fixture.run(
        risk_policy=policy,
        strategies=(binding("fixture"), binding("other", name=PEER)),
    )
    assert report.status == "completed"
    assert report.coverage.eligible_valuation_minutes == 28
    closing = report.replay.final_loss.last_good.closing
    assert closing.economic_at_utc == CLOSE
    assert report.replay.final_loss.last_good.marked_at_utc == CLOSE + timedelta(seconds=5)
    assert {row.instrument_id: row.available_at_utc for row in closing.marks} == {
        SYMBOL: CLOSE + timedelta(seconds=1),
        PEER: CLOSE + timedelta(seconds=5),
    }


def test_m2_delayed_warehouse_close_matches_direct_local_financial_outcome(tmp_path):
    from scripts.benchmark_phase5d2d import comparison

    fixture = setup(tmp_path / "warehouse", delayed={13: 5})
    report = fixture.run()
    local = comparison(fixture, report, tmp_path / "local.sqlite", close_delay_seconds=5)
    assert local["final_equity"] == report.replay.final_equity
    assert local["fills"] == report.replay.execution.fills
