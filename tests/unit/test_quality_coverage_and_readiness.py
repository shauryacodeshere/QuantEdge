"""Unit tests for Phase 1C.4 audit fixes, expected coverage, readiness & report store."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time
from decimal import Decimal
from pathlib import Path

import pytest

from quantedge.ingestion import (
    IngestionPlanner,
    IngestionPlanSpec,
    InvalidSymbolError,
    ProviderCapabilities,
    RegistrySymbolResolver,
    SuspensionPolicy,
)
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    CalendarDayStatus,
    Exchange,
    ExchangeCalendar,
    ExchangeSessionSegment,
    Instrument,
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SessionType,
    SettlementType,
    Timeframe,
    TradingDayEntry,
)
from quantedge.quality import (
    DatasetQualityMetrics,
    IntervalClassification,
    QualityReportIntegrityError,
    QualityReportStore,
    ResearchPurpose,
    compute_expected_coverage,
    evaluate_all_readiness_purposes,
)
from quantedge.reference_data import (
    CorporateActionLedger,
    CorporateActionRecord,
    CorporateActionType,
    HistoricalConstituentRegistry,
    IndexConstituentRecord,
    IndexCoverageWindow,
    ReferenceSnapshot,
    SourceGovernanceRecord,
    VerificationStatus,
    compute_cumulative_price_factor,
)
from quantedge.storage import (
    DatasetHealthState,
    DatasetLifecycleState,
    DatasetSnapshot,
    GovernanceStatus,
    WarehouseLayer,
)


def _sample_equity(
    inst_id: str = "NSE:EQ:SUSP_TEST",
    lifecycle_events: tuple[InstrumentLifecycleEvent, ...] = (),
) -> Instrument:
    return Instrument(
        schema_version="1.1.0",
        instrument_id=inst_id,
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol=inst_id.split(":")[-1],
        settlement_type=SettlementType.PHYSICAL,
        listing_date=date(2020, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2020, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"fyers": f"NSE:{inst_id.split(':')[-1]}-EQ"},
            ),
        ),
        lifecycle_events=lifecycle_events,
    )


@pytest.mark.unit
def test_planner_splits_around_temporary_suspension_without_rejecting_valid_ranges() -> None:
    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    inst = _sample_equity(
        lifecycle_events=(
            InstrumentLifecycleEvent(
                event_id="EV-SUSP",
                instrument_id="NSE:EQ:SUSP_TEST",
                event_type=InstrumentLifecycleEventType.TEMPORARY_SUSPENSION,
                effective_date=date(2025, 10, 22),
                end_date=date(2025, 10, 23),
                ingestion_time_utc=ingested,
            ),
        )
    )
    reg = InstrumentRegistry.from_instruments([inst])
    caps = ProviderCapabilities(
        provider_name="fyers",
        supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
        supported_instrument_types=frozenset({InstrumentType.EQUITY}),
        max_intraday_days_per_request=100,
        max_daily_days_per_request=366,
    )
    planner = IngestionPlanner()
    resolver = RegistrySymbolResolver(reg, provider_name="fyers")
    spec = IngestionPlanSpec(
        dataset_id="susp_ds",
        dataset_version="v1",
        provider="fyers",
        instrument_ids=("NSE:EQ:SUSP_TEST",),
        timeframe=Timeframe.D1,
        start_time_utc=datetime(2025, 10, 20, 0, 0, tzinfo=UTC),
        end_time_utc=datetime(2025, 10, 26, 0, 0, tzinfo=UTC),
        as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
    )

    plan = planner.build_plan(spec=spec, capabilities=caps, registry=reg, symbol_resolver=resolver)
    # 2 valid intervals split cleanly around 2025-10-22..2025-10-23
    assert len(plan.jobs) == 2
    assert len(plan.excluded_suspended_intervals) == 1
    assert plan.excluded_suspended_intervals[0].reason == "TEMPORARILY_SUSPENDED"
    assert plan.jobs[0].end_time_utc <= plan.excluded_suspended_intervals[0].start_time_utc
    assert plan.jobs[1].start_time_utc >= plan.excluded_suspended_intervals[0].end_time_utc

    # Explicit REJECT policy fails fast cleanly when requested
    with pytest.raises(InvalidSymbolError, match="temporarily suspended"):
        planner.build_plan(
            spec=spec,
            capabilities=caps,
            registry=reg,
            symbol_resolver=resolver,
            suspension_policy=SuspensionPolicy.REJECT,
        )

    # Wholly suspended range rejected loudly
    wholly_susp = spec.model_copy(
        update={
            "start_time_utc": datetime(2025, 10, 22, 0, 0, tzinfo=UTC),
            "end_time_utc": datetime(2025, 10, 23, 0, 0, tzinfo=UTC),
        }
    )
    with pytest.raises(InvalidSymbolError, match="Entire requested interval"):
        planner.build_plan(
            spec=wholly_susp, capabilities=caps, registry=reg, symbol_resolver=resolver
        )


@pytest.mark.unit
def test_point_in_time_revisions_do_not_leak_future_corrections() -> None:
    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    t_rev1 = datetime(2025, 6, 1, 10, 0, tzinfo=UTC)
    t_query_mid = datetime(2025, 6, 5, 10, 0, tzinfo=UTC)
    t_rev2 = datetime(2025, 6, 10, 10, 0, tzinfo=UTC)

    # 1. Corporate Action Revision: rev1 = 1:1 bonus, rev2 = 2:1 bonus announced later
    rev1_ca = CorporateActionRecord(
        action_id="CA-REV-TEST",
        instrument_id="NSE:EQ:RELIANCE",
        action_type=CorporateActionType.BONUS,
        ex_date=date(2025, 7, 1),
        effective_date=date(2025, 7, 1),
        availability_time_utc=t_rev1,
        availability_source=AvailabilitySource.OBSERVED,
        ingestion_time_utc=ingested,
        revision=1,
        source_id="synth",
        ratio_numerator=1,
        ratio_denominator=1,
    )
    rev2_ca = rev1_ca.model_copy(
        update={"revision": 2, "ratio_numerator": 2, "availability_time_utc": t_rev2}
    )
    ledger = CorporateActionLedger([rev1_ca, rev2_ca])

    mid_res = ledger.query_actions(known_as_of_utc=t_query_mid)
    assert len(mid_res) == 1
    assert mid_res[0].revision == 1
    assert mid_res[0].ratio_numerator == 1

    late_res = ledger.query_actions(known_as_of_utc=t_rev2)
    assert len(late_res) == 1
    assert late_res[0].revision == 2
    assert late_res[0].ratio_numerator == 2

    # Cumulative helper deduplicates action_id across passed revisions
    ratio_mid, _ = compute_cumulative_price_factor(
        [rev1_ca, rev2_ca],
        bar_date=date(2025, 6, 20),
        target_as_of_date=date(2025, 7, 5),
        known_as_of_utc=t_query_mid,
    )
    assert float(ratio_mid) == 0.5  # rev1 only (1 / (1+1))

    # 2. Index Constituent Revision: rev1 excluded at 2025-09-30, rev2 extended to None later
    mem_r1 = IndexConstituentRecord(
        record_id="CONST-REV-1",
        index_id="NSE:IDX:NIFTY50",
        instrument_id="NSE:EQ:TESTCO",
        effective_from=date(2020, 1, 1),
        effective_to=date(2025, 9, 25),
        availability_time_utc=t_rev1,
        availability_source=AvailabilitySource.OBSERVED,
        ingestion_time_utc=ingested,
        revision=1,
        source_id="synth",
    )
    mem_r2 = mem_r1.model_copy(
        update={"revision": 2, "effective_to": None, "availability_time_utc": t_rev2}
    )
    cov = IndexCoverageWindow(
        coverage_id="COV-1",
        index_id="NSE:IDX:NIFTY50",
        coverage_from=date(2020, 1, 1),
        coverage_to=date(2025, 12, 31),
        is_complete=True,
        ingestion_time_utc=ingested,
        source_id="synth",
    )
    creg = HistoricalConstituentRegistry([mem_r1, mem_r2], coverage_windows=[cov])
    assert (
        creg.constituents_known_as_of(
            "NSE:IDX:NIFTY50",
            effective_date=date(2025, 10, 1),
            known_as_of_utc=t_query_mid,
        )
        == ()
    )
    assert creg.constituents_known_as_of(
        "NSE:IDX:NIFTY50",
        effective_date=date(2025, 10, 1),
        known_as_of_utc=t_rev2,
    ) == ("NSE:EQ:TESTCO",)

    # 3. Calendar Revision: rev1 closed holiday, rev2 opened later
    c1 = TradingDayEntry(
        trading_date=date(2025, 10, 22),
        is_trading_day=False,
        day_status=CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
        revision=1,
        availability_time_utc=t_rev1,
        availability_source="OBSERVED",
    )
    c2 = TradingDayEntry(
        trading_date=date(2025, 10, 22),
        is_trading_day=True,
        session=SessionSchedule(local_open=time(18, 0), local_close=time(19, 0)),
        revision=2,
        availability_time_utc=t_rev2,
        availability_source="OBSERVED",
    )
    cal = ExchangeCalendar.from_revision_log([c1, c2])
    assert (
        cal.describe_date_as_of(date(2025, 10, 22), known_as_of_utc=t_query_mid).is_trading_day
        is False
    )
    assert (
        cal.describe_date_as_of(date(2025, 10, 22), known_as_of_utc=t_rev2).is_trading_day is True
    )


@pytest.mark.unit
def test_expected_coverage_handles_sessions_suspensions_clipping_and_unknown_dates() -> None:
    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    inst = _sample_equity(
        lifecycle_events=(
            InstrumentLifecycleEvent(
                event_id="EV-S",
                instrument_id="NSE:EQ:SUSP_TEST",
                event_type=InstrumentLifecycleEventType.TEMPORARY_SUSPENSION,
                effective_date=date(2025, 10, 21),
                end_date=date(2025, 10, 21),
                ingestion_time_utc=ingested,
            ),
        )
    )
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2025, 10, 20), is_trading_day=True, session=SessionSchedule()
            ),
            TradingDayEntry(
                trading_date=date(2025, 10, 21), is_trading_day=True, session=SessionSchedule()
            ),
            TradingDayEntry(
                trading_date=date(2025, 10, 22),
                is_trading_day=False,
                day_status=CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
            ),
            TradingDayEntry(
                trading_date=date(2025, 10, 23),
                is_trading_day=True,
                session=SessionSchedule(
                    session_type=SessionType.SPECIAL,
                    segments=(
                        ExchangeSessionSegment(open_ist=time(9, 15), close_ist=time(10, 0)),
                        ExchangeSessionSegment(open_ist=time(11, 30), close_ist=time(12, 0)),
                    ),
                ),
            ),
            # 2025-10-24 intentionally omitted -> MISSING_CALENDAR_COVERAGE
        ]
    )

    # Full range with unknown date leaves total_expected_bars=None cleanly
    with_unknown = compute_expected_coverage(
        instrument=inst,
        calendar=cal,
        timeframe=Timeframe.M1,
        start_date=date(2025, 10, 20),
        end_date=date(2025, 10, 24),
        as_of_utc=datetime(2025, 10, 25, 0, 0, tzinfo=UTC),
    )
    assert with_unknown.verified_active_trading_days == 2  # 20th + 23rd
    assert with_unknown.known_unavailable_days == 1  # 21st suspended
    assert with_unknown.known_closed_days == 1  # 22nd holiday
    assert with_unknown.unknown_calendar_days == 1  # 24th unknown
    assert with_unknown.verified_expected_bars == 375 + 75  # 375 + (45 + 30)
    assert with_unknown.total_expected_bars is None

    # Verified-only range clipped mid-session on 2025-10-23 at 09:30 IST (04:00 UTC)
    clipped = compute_expected_coverage(
        instrument=inst,
        calendar=cal,
        timeframe=Timeframe.M1,
        start_date=date(2025, 10, 20),
        end_date=date(2025, 10, 23),
        as_of_utc=datetime(2025, 10, 23, 4, 0, tzinfo=UTC),
    )
    assert clipped.unknown_calendar_days == 0
    assert clipped.total_expected_bars == 375 + 15  # 15 bars from 09:15..09:29 IST
    assert clipped.expectations[-1].incomplete_tail_clipped is True


@pytest.mark.unit
def test_readiness_gates_and_report_store_integrity(tmp_path: Path) -> None:
    now = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    ref_snap = ReferenceSnapshot(
        snapshot_id="refsnap_" + "a" * 16,
        created_at_utc=now,
        calendar_count=5,
        corporate_action_count=1,
        constituent_record_count=2,
        lifecycle_event_count=0,
        governance_record_count=1,
        content_fingerprint_sha256="b" * 64,
        contains_synthetic_fixtures=True,
        authoritative_research_ready=False,
    )
    building_gov = GovernanceStatus(reference_snapshot_id=ref_snap.snapshot_id)
    building_snap = DatasetSnapshot(
        dataset_id="ds1",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="fyers",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        candle_schema_version="1.0.0",
        lifecycle_state=DatasetLifecycleState.BUILDING,
        health_state=DatasetHealthState.HEALTHY,
        instrument_buckets=16,
        daily_buckets=1,
        manifest_count=1,
        created_at_utc=now,
    )
    metrics = DatasetQualityMetrics(
        expected_candles=375,
        verified_expected_candles=375,
        valid_observed_candles=375,
        incomplete_observed_candles=0,
        missing_intervals=0,
        coverage_pct=100.0,
        duplicate_records=0,
        conflicting_records=0,
        invalid_ohlcv_records=0,
        out_of_session_records=0,
        unknown_availability_records=0,
        unverified_adjustment_records=375,
        quarantined_records=0,
        rejected_records=0,
        reference_coverage_complete=True,
        interval_breakdown={c: 0 for c in IntervalClassification},
    )

    # 100% coverage synthetic/unsealed dataset only passes EXPLORATORY_ANALYSIS
    res = evaluate_all_readiness_purposes(
        dataset_snapshot=building_snap,
        reference_snapshot=ref_snap,
        metrics=metrics,
        adjustment_statuses=frozenset({AdjustmentStatus.UNVERIFIED}),
        governance_status=building_gov,
        governance_policies=(),
        contains_synthetic_data=True,
    )
    by_p = {r.purpose: r for r in res}
    assert by_p[ResearchPurpose.EXPLORATORY_ANALYSIS].is_ready is True
    assert by_p[ResearchPurpose.REPRODUCIBLE_BACKTESTING].is_ready is False
    assert by_p[ResearchPurpose.POINT_IN_TIME_STRATEGY_RESEARCH].is_ready is False
    assert by_p[ResearchPurpose.EXECUTION_PRICE_SIMULATION].is_ready is False
    assert by_p[ResearchPurpose.TOTAL_RETURN_RESEARCH].is_ready is False

    # Verified sealed RAW dataset passes backtesting & execution sim, but blocks TOTAL_RETURN
    # without TOTAL_RETURN adjustment status.
    auth_ref = ref_snap.model_copy(
        update={"contains_synthetic_fixtures": False, "authoritative_research_ready": True}
    )
    sealed_gov = GovernanceStatus(
        fyers_licensing_verified=True,
        cash_dividend_adjustment_verified=True,
        raw_execution_prices_available=True,
        historical_constituents_verified=True,
        official_nse_calendar_verified=True,
        reference_snapshot_id=auth_ref.snapshot_id,
        contains_synthetic_reference_data=False,
    )
    sealed_raw = building_snap.model_copy(
        update={
            "lifecycle_state": DatasetLifecycleState.SEALED,
            "snapshot_digest": "c" * 64,
            "adjustment_status": AdjustmentStatus.RAW,
        }
    )
    gov_ok = (
        SourceGovernanceRecord(
            source_id="src1",
            source_name="Verified",
            verification_status=VerificationStatus.VERIFIED,
            derived_research_approved=True,
            permission_evidence=("signed_doc_ref",),
            verified_at_utc=now,
        ),
    )
    res_raw = evaluate_all_readiness_purposes(
        dataset_snapshot=sealed_raw,
        reference_snapshot=auth_ref,
        metrics=metrics.model_copy(update={"unverified_adjustment_records": 0}),
        adjustment_statuses=frozenset({AdjustmentStatus.RAW}),
        governance_status=sealed_gov,
        governance_policies=gov_ok,
        contains_synthetic_data=False,
    )
    by_p_raw = {r.purpose: r for r in res_raw}
    assert by_p_raw[ResearchPurpose.REPRODUCIBLE_BACKTESTING].is_ready is True
    assert by_p_raw[ResearchPurpose.EXECUTION_PRICE_SIMULATION].is_ready is True
    assert by_p_raw[ResearchPurpose.TOTAL_RETURN_RESEARCH].is_ready is False

    # Persisted QualityReportStore tamper verification & immutable revision history
    from quantedge.quality import DatasetReconciliationReport

    report = DatasetReconciliationReport(
        report_id="qrep_" + "1" * 24,
        dataset_id="ds1",
        dataset_version="v1",
        dataset_lifecycle_state="BUILDING",
        dataset_health_state="HEALTHY",
        dataset_snapshot_digest=None,
        reference_snapshot_id=ref_snap.snapshot_id,
        timeframe=Timeframe.M1,
        start_date=date(2025, 10, 20),
        end_date=date(2025, 10, 20),
        as_of_utc=now,
        created_at_utc=now,
        dataset_metrics=metrics,
        readiness_assessments=res,
    )
    store = QualityReportStore(tmp_path)
    rev1 = store.save_report(report)
    assert rev1.revision == 1
    assert store.save_report(report).revision == 1  # idempotent exact match

    report2 = report.model_copy(update={"notes": ("rev2",)})
    rev2 = store.save_report(report2)
    assert rev2.revision == 2
    assert store.verify_all_reports(dataset_id="ds1", dataset_version="v1") == 2

    # Tamper rev1 artifact on disk -> QualityReportIntegrityError
    p1 = tmp_path / rev1.relative_path
    data = json.loads(p1.read_text(encoding="utf-8"))
    data["notes"] = ["tampered"]
    p1.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(QualityReportIntegrityError, match="SHA-256 checksum mismatch"):
        store.load_report(dataset_id="ds1", dataset_version="v1", revision=1)


@pytest.mark.unit
def test_all_five_research_purposes_satisfiable_and_non_contradictory() -> None:
    """Each ResearchPurpose is independently satisfiable without contradictory requirements."""
    now = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    auth_ref = ReferenceSnapshot(
        snapshot_id="refsnap_" + "d" * 16,
        created_at_utc=now,
        calendar_count=5,
        corporate_action_count=1,
        constituent_record_count=2,
        lifecycle_event_count=0,
        governance_record_count=1,
        content_fingerprint_sha256="e" * 64,
        contains_synthetic_fixtures=False,
        authoritative_research_ready=True,
    )
    sealed_snap = DatasetSnapshot(
        dataset_id="auth_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="verified_feed",
        adjustment_status=AdjustmentStatus.RAW,
        candle_schema_version="1.0.0",
        lifecycle_state=DatasetLifecycleState.SEALED,
        health_state=DatasetHealthState.HEALTHY,
        instrument_buckets=16,
        daily_buckets=1,
        manifest_count=1,
        snapshot_digest="f" * 64,
        created_at_utc=now,
    )
    clean_metrics = DatasetQualityMetrics(
        expected_candles=375,
        verified_expected_candles=375,
        valid_observed_candles=375,
        incomplete_observed_candles=0,
        missing_intervals=0,
        coverage_pct=100.0,
        duplicate_records=0,
        conflicting_records=0,
        invalid_ohlcv_records=0,
        out_of_session_records=0,
        unknown_availability_records=0,
        unverified_adjustment_records=0,
        quarantined_records=0,
        rejected_records=0,
        reference_coverage_complete=True,
        interval_breakdown={c: 0 for c in IntervalClassification},
    )
    gov_policies = (
        SourceGovernanceRecord(
            source_id="auth_src",
            source_name="Authoritative Feed",
            verification_status=VerificationStatus.VERIFIED,
            derived_research_approved=True,
            permission_evidence=("signed_license_ref",),
            verified_at_utc=now,
        ),
    )

    # 1. SPLIT_ADJUSTED passes EXPLORATORY, REPRODUCIBLE_BACKTESTING & POINT_IN_TIME_STRATEGY
    #    even when cash_dividend_adjustment_verified=False and raw_execution_prices_available=False.
    split_gov = GovernanceStatus(
        fyers_licensing_verified=True,
        cash_dividend_adjustment_verified=False,
        raw_execution_prices_available=False,
        historical_constituents_verified=True,
        official_nse_calendar_verified=True,
        reference_snapshot_id=auth_ref.snapshot_id,
        contains_synthetic_reference_data=False,
    )
    split_res = {
        r.purpose: r
        for r in evaluate_all_readiness_purposes(
            dataset_snapshot=sealed_snap.model_copy(
                update={"adjustment_status": AdjustmentStatus.SPLIT_ADJUSTED}
            ),
            reference_snapshot=auth_ref,
            metrics=clean_metrics,
            adjustment_statuses=frozenset({AdjustmentStatus.SPLIT_ADJUSTED}),
            governance_status=split_gov,
            governance_policies=gov_policies,
            contains_synthetic_data=False,
        )
    }
    assert split_res[ResearchPurpose.EXPLORATORY_ANALYSIS].is_ready is True
    assert split_res[ResearchPurpose.REPRODUCIBLE_BACKTESTING].is_ready is True
    assert split_res[ResearchPurpose.POINT_IN_TIME_STRATEGY_RESEARCH].is_ready is True
    assert split_res[ResearchPurpose.EXECUTION_PRICE_SIMULATION].is_ready is False
    assert split_res[ResearchPurpose.TOTAL_RETURN_RESEARCH].is_ready is False

    # 2. RAW satisfies EXECUTION_PRICE_SIMULATION when raw_execution_prices_available=True
    #    (while correctly blocking POINT_IN_TIME_STRATEGY_RESEARCH and TOTAL_RETURN_RESEARCH).
    raw_gov = GovernanceStatus(
        fyers_licensing_verified=True,
        cash_dividend_adjustment_verified=False,
        raw_execution_prices_available=True,
        historical_constituents_verified=True,
        official_nse_calendar_verified=True,
        reference_snapshot_id=auth_ref.snapshot_id,
        contains_synthetic_reference_data=False,
    )
    raw_res = {
        r.purpose: r
        for r in evaluate_all_readiness_purposes(
            dataset_snapshot=sealed_snap,
            reference_snapshot=auth_ref,
            metrics=clean_metrics,
            adjustment_statuses=frozenset({AdjustmentStatus.RAW}),
            governance_status=raw_gov,
            governance_policies=gov_policies,
            contains_synthetic_data=False,
        )
    }
    assert raw_res[ResearchPurpose.REPRODUCIBLE_BACKTESTING].is_ready is True
    assert raw_res[ResearchPurpose.EXECUTION_PRICE_SIMULATION].is_ready is True
    assert raw_res[ResearchPurpose.POINT_IN_TIME_STRATEGY_RESEARCH].is_ready is False
    assert raw_res[ResearchPurpose.TOTAL_RETURN_RESEARCH].is_ready is False

    # 3. TOTAL_RETURN passes TOTAL_RETURN_RESEARCH (+ PIT/Backtesting), blocks EXECUTION_PRICE_SIM.
    tr_gov = raw_gov.model_copy(update={"cash_dividend_adjustment_verified": True})
    tr_res = {
        r.purpose: r
        for r in evaluate_all_readiness_purposes(
            dataset_snapshot=sealed_snap.model_copy(
                update={"adjustment_status": AdjustmentStatus.TOTAL_RETURN}
            ),
            reference_snapshot=auth_ref,
            metrics=clean_metrics,
            adjustment_statuses=frozenset({AdjustmentStatus.TOTAL_RETURN}),
            governance_status=tr_gov,
            governance_policies=gov_policies,
            contains_synthetic_data=False,
        )
    }
    assert tr_res[ResearchPurpose.TOTAL_RETURN_RESEARCH].is_ready is True
    assert tr_res[ResearchPurpose.POINT_IN_TIME_STRATEGY_RESEARCH].is_ready is True
    assert tr_res[ResearchPurpose.EXECUTION_PRICE_SIMULATION].is_ready is False

    # 4. Synthetic flag blocks ALL 4 formal profiles even with 100% coverage & flags!
    synth_res = {
        r.purpose: r
        for r in evaluate_all_readiness_purposes(
            dataset_snapshot=sealed_snap.model_copy(
                update={"adjustment_status": AdjustmentStatus.TOTAL_RETURN}
            ),
            reference_snapshot=auth_ref,
            metrics=clean_metrics,
            adjustment_statuses=frozenset({AdjustmentStatus.TOTAL_RETURN}),
            governance_status=tr_gov,
            governance_policies=gov_policies,
            contains_synthetic_data=True,
        )
    }
    assert synth_res[ResearchPurpose.EXPLORATORY_ANALYSIS].is_ready is True
    for formal in (
        ResearchPurpose.REPRODUCIBLE_BACKTESTING,
        ResearchPurpose.POINT_IN_TIME_STRATEGY_RESEARCH,
        ResearchPurpose.EXECUTION_PRICE_SIMULATION,
        ResearchPurpose.TOTAL_RETURN_RESEARCH,
    ):
        assert synth_res[formal].is_ready is False
