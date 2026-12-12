"""Unit tests for Phase 1C.3 reference data, sessions, corporate actions, constituents & CLI."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import polars as pl
import pytest

from quantedge.cli import main as cli_main
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    CalendarDayStatus,
    CandleRecord,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentTradingStatus,
    InstrumentType,
    MarketSegment,
    SessionClassification,
    SessionSchedule,
    SessionType,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    candles_to_polars,
    filter_regular_session_candles,
    scaled_int64_to_decimal,
    validate_candles,
)
from quantedge.reference_data import (
    CorporateActionLedger,
    CorporateActionRecord,
    CorporateActionType,
    HistoricalConstituentRegistry,
    IndexConstituentRecord,
    LocalFixtureBundle,
    ReferenceAdjustmentError,
    ReferenceConflictError,
    ReferenceCoverageError,
    ReferenceDataRepository,
    SourceGovernanceRecord,
    SourceProvenance,
    VerificationStatus,
    build_synthetic_reference_fixture_bundle,
    compute_cumulative_price_factor,
    compute_price_adjustment_ratio,
    default_external_source_governance,
    default_source_acquisition_checklist,
)


def _ts(hour_ist: int, minute_ist: int, trading_date: date = date(2025, 10, 25)) -> datetime:
    from quantedge.market_data import IST

    return datetime.combine(trading_date, time(hour_ist, minute_ist), tzinfo=IST).astimezone(UTC)


@pytest.mark.unit
def test_exchange_calendar_multi_segment_revisions_and_missing_coverage() -> None:
    bundle = build_synthetic_reference_fixture_bundle()
    rev1_holiday = TradingDayEntry(
        trading_date=date(2025, 10, 22),
        is_trading_day=False,
        day_status=CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
        note="Synthetic initial holiday notice",
        revision=1,
        source_id="synthetic_phase1c3_fixture",
    )
    rev2_reopened = TradingDayEntry(
        trading_date=date(2025, 10, 22),
        is_trading_day=True,
        session=SessionSchedule(
            session_name="SYNTH_REVISED_SHORT",
            local_open=time(10, 0),
            local_close=time(12, 0),
            session_type=SessionType.SPECIAL,
        ),
        note="Synthetic revised calendar notification",
        revision=2,
        source_id="synthetic_phase1c3_fixture",
    )
    cal = ExchangeCalendar.from_revision_log([*bundle.calendar_entries, rev2_reopened])
    assert len(cal.revisions_for(date(2025, 10, 22))) == 2
    assert cal.describe_date(date(2025, 10, 22)).status == CalendarDayStatus.VERIFIED_TRADING

    # Missing coverage is explicitly distinct from KNOWN_CLOSED_* (never assumes weekends/holidays)
    missing = cal.describe_date(date(2025, 10, 24))
    assert missing.status == CalendarDayStatus.MISSING_CALENDAR_COVERAGE
    assert missing.is_verified is False
    assert missing.is_trading_day is False

    exceptional = cal.describe_date(date(2025, 10, 27))
    assert exceptional.status == CalendarDayStatus.KNOWN_CLOSED_EXCEPTIONAL
    assert exceptional.is_verified is True
    assert exceptional.is_trading_day is False

    ok_cov, missing_dates = cal.has_full_coverage(date(2025, 10, 20), date(2025, 10, 25))
    assert ok_cov is False
    assert date(2025, 10, 23) in missing_dates
    assert date(2025, 10, 24) in missing_dates

    # Multi-segment special Saturday session (09:15-10:00 and 11:30-12:30)
    buckets = cal.expected_buckets(date(2025, 10, 25), Timeframe.M60)
    assert len(buckets) == 2
    assert buckets[0].expected_1m_count == 45  # 09:15-10:00
    assert buckets[1].expected_1m_count == 60  # 11:30-12:30

    # Candle falling inside the intraday gap (10:30 IST) must fail session validation
    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    gap_candle = CandleRecord(
        instrument_id="NSE:EQ:RELIANCE",
        timeframe=Timeframe.M1,
        bar_open_time=_ts(10, 30, date(2025, 10, 25)),
        bar_close_time=_ts(10, 31, date(2025, 10, 25)),
        event_time=_ts(10, 31, date(2025, 10, 25)),
        availability_time=_ts(10, 31, date(2025, 10, 25)),
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        ingestion_time=ingested,
        timestamp_provenance="test:1m",
        open=Decimal("100.00"),
        high=Decimal("101.00"),
        low=Decimal("99.50"),
        close=Decimal("100.50"),
        volume=100,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )
    valid_seg_candle = CandleRecord(
        instrument_id="NSE:EQ:RELIANCE",
        timeframe=Timeframe.M1,
        bar_open_time=_ts(9, 15, date(2025, 10, 25)),
        bar_close_time=_ts(9, 16, date(2025, 10, 25)),
        event_time=_ts(9, 16, date(2025, 10, 25)),
        availability_time=_ts(9, 16, date(2025, 10, 25)),
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        ingestion_time=ingested,
        timestamp_provenance="test:1m",
        open=Decimal("100.00"),
        high=Decimal("101.00"),
        low=Decimal("99.50"),
        close=Decimal("100.50"),
        volume=100,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )
    df = candles_to_polars([valid_seg_candle, gap_candle])
    report = validate_candles(df, calendar=cal)
    assert report.is_clean is False
    assert report.issue_counts == {"OUTSIDE_SESSION_BOUNDS": 1}
    assert (
        cal.classify_interval_utc(valid_seg_candle.bar_open_time, valid_seg_candle.bar_close_time)
        == SessionClassification.SPECIAL_SESSION
    )
    assert (
        cal.classify_interval_utc(gap_candle.bar_open_time, gap_candle.bar_close_time)
        == SessionClassification.UNKNOWN_SESSION
    )
    assert rev1_holiday.day_status == CalendarDayStatus.KNOWN_CLOSED_HOLIDAY


@pytest.mark.unit
def test_regular_session_filter_preserves_raw_and_excludes_post_close() -> None:
    d = date(2025, 10, 20)
    cal = ExchangeCalendar.from_entries(
        [TradingDayEntry(trading_date=d, is_trading_day=True, session=SessionSchedule())]
    )
    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    reg_bar = CandleRecord(
        instrument_id="NSE:EQ:RELIANCE",
        timeframe=Timeframe.M1,
        bar_open_time=_ts(15, 29, d),
        bar_close_time=_ts(15, 30, d),
        event_time=_ts(15, 30, d),
        availability_time=_ts(15, 30, d),
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        ingestion_time=ingested,
        timestamp_provenance="test:1m",
        open=Decimal("100.00"),
        high=Decimal("101.00"),
        low=Decimal("99.00"),
        close=Decimal("100.50"),
        volume=500,
        source="fyers",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )
    post_close_bar = CandleRecord(
        instrument_id="NSE:EQ:RELIANCE",
        timeframe=Timeframe.M1,
        bar_open_time=_ts(15, 30, d),
        bar_close_time=_ts(15, 31, d),
        event_time=_ts(15, 31, d),
        availability_time=_ts(15, 31, d),
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        ingestion_time=ingested,
        timestamp_provenance="test:1m",
        open=Decimal("100.50"),
        high=Decimal("100.50"),
        low=Decimal("100.50"),
        close=Decimal("100.50"),
        volume=0,
        source="fyers",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        quality_flags=(DataQualityFlag.POST_CLOSE_SESSION,),
    )
    raw_df = candles_to_polars([reg_bar, post_close_bar])
    assert raw_df.height == 2
    regular_only = filter_regular_session_candles(raw_df, calendar=cal)
    assert regular_only.height == 1
    assert regular_only["bar_open_time"][0] == reg_bar.bar_open_time
    assert cal.classify_interval_utc(
        post_close_bar.bar_open_time, post_close_bar.bar_close_time
    ) == (SessionClassification.POST_CLOSE)


@pytest.mark.unit
def test_corporate_action_factors_pit_and_safety_guards() -> None:
    bundle = build_synthetic_reference_fixture_bundle()
    ledger = CorporateActionLedger(bundle.corporate_actions)

    # Exact Fraction checks: 1:1 bonus -> 1/2, 5:1 split -> 1/5
    bonus = next(a for a in bundle.corporate_actions if a.action_type == CorporateActionType.BONUS)
    split = next(a for a in bundle.corporate_actions if a.action_type == CorporateActionType.SPLIT)
    div = next(
        a for a in bundle.corporate_actions if a.action_type == CorporateActionType.CASH_DIVIDEND
    )
    assert compute_price_adjustment_ratio(bonus) == Fraction(1, 2)
    assert compute_price_adjustment_ratio(split) == Fraction(1, 5)

    with pytest.raises(ReferenceAdjustmentError, match="total-return"):
        compute_price_adjustment_ratio(div)

    with pytest.raises(ValueError, match="formula_supported=True"):
        CorporateActionRecord(
            action_id="CA-MERGER-BAD",
            instrument_id="NSE:EQ:RELIANCE",
            action_type=CorporateActionType.MERGER_DEMERGER,
            ex_date=date(2025, 8, 1),
            effective_date=date(2025, 8, 1),
            ingestion_time_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            source_id="synthetic_phase1c3_fixture",
            formula_supported=True,
        )

    # Point-in-time query excludes split before its announcement availability_time
    before_avail = ledger.query_actions(
        instrument_id="NSE:EQ:SYNTHALPHA",
        known_as_of_utc=datetime(2025, 5, 31, 12, 0, tzinfo=UTC),
    )
    assert before_avail == ()
    after_avail = ledger.query_actions(
        instrument_id="NSE:EQ:SYNTHALPHA",
        known_as_of_utc=datetime(2025, 6, 1, 11, 0, tzinfo=UTC),
    )
    assert len(after_avail) == 1

    # Cumulative adjustment factor on pre-split date
    ratio, dec_factor = compute_cumulative_price_factor(
        bundle.corporate_actions,
        bar_date=date(2025, 7, 1),
        target_as_of_date=date(2025, 8, 1),
        known_as_of_utc=datetime(2025, 8, 1, 12, 0, tzinfo=UTC),
    )
    assert ratio == Fraction(1, 5)
    assert dec_factor == Decimal("0.20000000")

    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    d = date(2025, 7, 1)
    raw_df = candles_to_polars(
        [
            CandleRecord(
                instrument_id="NSE:EQ:SYNTHALPHA",
                timeframe=Timeframe.M1,
                bar_open_time=_ts(9, 15, d),
                bar_close_time=_ts(9, 16, d),
                event_time=_ts(9, 16, d),
                availability_time=_ts(9, 16, d),
                availability_source=AvailabilitySource.ESTIMATED_RULE,
                ingestion_time=ingested,
                timestamp_provenance="test:1m",
                open=Decimal("500.00"),
                high=Decimal("510.00"),
                low=Decimal("495.00"),
                close=Decimal("505.00"),
                volume=100,
                source="synthetic",
                adjustment_status=AdjustmentStatus.RAW,
            )
        ]
    )
    adjusted = ledger.adjust_raw_candles(raw_df, target_as_of_date=date(2025, 8, 1))
    assert adjusted["adjustment_status"][0] == AdjustmentStatus.SPLIT_ADJUSTED.value
    assert scaled_int64_to_decimal(adjusted["open"][0]) == Decimal("100.0000")
    assert scaled_int64_to_decimal(adjusted["close"][0]) == Decimal("101.0000")
    # Original RAW DataFrame remains unmutated
    assert raw_df["adjustment_status"][0] == AdjustmentStatus.RAW.value
    assert scaled_int64_to_decimal(raw_df["open"][0]) == Decimal("500.0000")

    # Double adjustment blocked
    with pytest.raises(ReferenceAdjustmentError, match="Double-adjustment blocked"):
        ledger.adjust_raw_candles(adjusted, target_as_of_date=date(2025, 8, 1))

    # UNVERIFIED candles (like unverified FYERS history) blocked from auto-adjustment
    unverified_df = raw_df.with_columns(
        pl.lit(AdjustmentStatus.UNVERIFIED.value).alias("adjustment_status")
    )
    with pytest.raises(ReferenceAdjustmentError, match=r"AdjustmentStatus\.UNVERIFIED"):
        ledger.adjust_raw_candles(unverified_df, target_as_of_date=date(2025, 8, 1))


@pytest.mark.unit
def test_historical_constituents_pit_and_overlap_conflicts() -> None:
    bundle = build_synthetic_reference_fixture_bundle()
    reg = HistoricalConstituentRegistry(
        records=bundle.index_constituents,
        coverage_windows=bundle.index_coverage,
    )

    # Effective on historical date includes delisted OLDCO, excludes future addition alpha
    assert reg.constituents_effective_on("NSE:IDX:NIFTY50", date(2025, 9, 1)) == (
        "NSE:EQ:RELIANCE",
        "NSE:EQ:SYNTHOLD",
    )
    # Effective after rebalance swaps OLDCO -> SYNTHALPHA
    assert reg.constituents_effective_on("NSE:IDX:NIFTY50", date(2025, 10, 1)) == (
        "NSE:EQ:RELIANCE",
        "NSE:EQ:SYNTHALPHA",
    )
    # Point-in-time as-of BEFORE announcement ignores upcoming rebalance knowledge
    assert reg.constituents_known_as_of(
        "NSE:IDX:NIFTY50",
        effective_date=date(2025, 10, 1),
        known_as_of_utc=datetime(2025, 8, 1, 12, 0, tzinfo=UTC),
    ) == ("NSE:EQ:RELIANCE",)

    # Uncovered historical range raises explicit ReferenceCoverageError
    with pytest.raises(ReferenceCoverageError, match="Missing or incomplete"):
        reg.constituents_effective_on("NSE:IDX:NIFTY50", date(2026, 2, 1))

    # Contradictory overlapping intervals rejected
    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    dup_overlap = IndexConstituentRecord(
        record_id="CONST-OVERLAP-BAD",
        index_id="NSE:IDX:NIFTY50",
        instrument_id="NSE:EQ:RELIANCE",
        effective_from=date(2022, 1, 1),
        effective_to=date(2022, 12, 31),
        ingestion_time_utc=ingested,
        source_id="synthetic",
    )
    with pytest.raises(ReferenceConflictError, match="Overlapping contradictory"):
        HistoricalConstituentRegistry(records=[*bundle.index_constituents, dup_overlap])


@pytest.mark.unit
def test_instrument_lifecycle_events_suspension_vs_delisting_and_merger() -> None:
    ingested = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    inst = Instrument(
        schema_version="1.1.0",
        instrument_id="NSE:EQ:LIFETEST",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="LIFETEST",
        settlement_type=SettlementType.PHYSICAL,
        listing_date=date(2022, 1, 10),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2022, 1, 10),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"fyers": "NSE:LIFETEST-EQ"},
            ),
        ),
        lifecycle_events=(
            InstrumentLifecycleEvent(
                event_id="EV-1-SUSP",
                instrument_id="NSE:EQ:LIFETEST",
                event_type=InstrumentLifecycleEventType.TEMPORARY_SUSPENSION,
                effective_date=date(2024, 5, 1),
                ingestion_time_utc=ingested,
            ),
            InstrumentLifecycleEvent(
                event_id="EV-2-RESUMP",
                instrument_id="NSE:EQ:LIFETEST",
                event_type=InstrumentLifecycleEventType.RESUMPTION,
                effective_date=date(2024, 5, 10),
                ingestion_time_utc=ingested,
            ),
            InstrumentLifecycleEvent(
                event_id="EV-3-MERGER",
                instrument_id="NSE:EQ:LIFETEST",
                event_type=InstrumentLifecycleEventType.MERGER_SUCCESSOR,
                effective_date=date(2025, 1, 15),
                successor_instrument_id="NSE:EQ:SUCCESSOR",
                ingestion_time_utc=ingested,
            ),
        ),
    )
    assert inst.trading_status_on(date(2022, 1, 9)) == InstrumentTradingStatus.PRE_LISTING
    assert inst.trading_status_on(date(2024, 4, 30)) == InstrumentTradingStatus.ACTIVE
    assert inst.trading_status_on(date(2024, 5, 5)) == InstrumentTradingStatus.TEMPORARILY_SUSPENDED
    assert inst.is_active_on(date(2024, 5, 5)) is True
    assert inst.is_tradable_on(date(2024, 5, 5)) is False
    assert inst.trading_status_on(date(2024, 5, 10)) == InstrumentTradingStatus.ACTIVE
    assert inst.trading_status_on(date(2025, 1, 15)) == InstrumentTradingStatus.MERGED_TERMINATED
    assert inst.is_active_on(date(2025, 1, 15)) is False

    reg = InstrumentRegistry.from_instruments([inst])
    assert reg.resolve_successor_chain("NSE:EQ:LIFETEST") == (
        "NSE:EQ:LIFETEST",
        "NSE:EQ:SUCCESSOR",
    )
    # Registry JSON round-trip preserves lifecycle events under schema 1.1.0
    roundtrip = InstrumentRegistry.from_canonical_json(reg.to_canonical_json())
    assert len(roundtrip.lifecycle_events_for("NSE:EQ:LIFETEST")) == 3


@pytest.mark.unit
def test_repository_governance_snapshots_conflicts_and_offline_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # FYERS has scoped written evidence. Other defaults remain unverified.
    policies = default_external_source_governance()
    checklist = default_source_acquisition_checklist()
    assert len(policies) == 5
    assert len(checklist) == 5
    fyers, *other_policies = policies
    assert fyers.verification_status == VerificationStatus.PARTIALLY_VERIFIED
    assert fyers.is_permission_granted("local_storage_approved")
    assert not fyers.is_permission_granted("cloud_storage_approved")
    for p in other_policies:
        assert p.verification_status == VerificationStatus.UNVERIFIED
        assert p.is_permission_granted("historical_retrieval_approved") is False
        assert p.is_permission_granted("local_storage_approved") is False
        assert p.is_permission_granted("derived_research_approved") is False

    with pytest.raises(ValueError, match="permission_evidence"):
        SourceGovernanceRecord(
            source_id="test_src",
            source_name="Test",
            historical_retrieval_approved=True,
        )

    db_path = tmp_path / "reference_data.sqlite"
    repo = ReferenceDataRepository(db_path)
    bundle = build_synthetic_reference_fixture_bundle()
    res1 = repo.import_bundle(bundle, import_id="batch_1")
    assert res1["status"] == "IMPORTED"
    assert res1["inserted"] > 0

    # Idempotent replay
    res_dup = repo.import_bundle(bundle, import_id="batch_1")
    assert res_dup["status"] == "IDEMPOTENT_NOOP"

    # Reusing import_id with changed content fails loudly
    altered = LocalFixtureBundle(
        is_synthetic=True,
        provenance=SourceProvenance(
            source_id="synthetic_phase1c3_fixture",
            source_name="Altered",
            is_synthetic=True,
        ),
    )
    with pytest.raises(ReferenceConflictError, match="already exists with different content"):
        repo.import_bundle(altered, import_id="batch_1")

    snap1 = repo.create_snapshot()
    snap2 = repo.create_snapshot()
    assert snap1.snapshot_id == snap2.snapshot_id
    assert snap1.content_fingerprint_sha256 == snap2.content_fingerprint_sha256
    assert snap1.contains_synthetic_fixtures is True
    assert snap1.authoritative_research_ready is False

    # Offline CLI smoke test using temporary TOML pointing warehouse_root to tmp_path
    cfg = tmp_path / "test.toml"
    cfg.write_text(f'warehouse_root = "{tmp_path.as_posix()}"\n', encoding="utf-8")

    capsys.readouterr()
    assert (
        cli_main(
            [
                "ref-import-fixture",
                "--config",
                str(cfg),
                "--env-file",
                "/dev/null",
                "--synthetic-fixture",
            ]
        )
        == 0
    )
    imp_out = json.loads(capsys.readouterr().out)
    assert imp_out["authoritative_research_ready"] is False
    assert imp_out["network_contacted"] is False

    assert (
        cli_main(
            [
                "ref-sessions",
                "--config",
                str(cfg),
                "--env-file",
                "/dev/null",
                "--date",
                "2025-10-25",
            ]
        )
        == 0
    )
    sess_out = json.loads(capsys.readouterr().out)
    assert sess_out["date_status"]["status"] == "VERIFIED_TRADING"

    assert (
        cli_main(
            [
                "ref-actions",
                "--config",
                str(cfg),
                "--env-file",
                "/dev/null",
                "--instrument-id",
                "NSE:EQ:SYNTHALPHA",
            ]
        )
        == 0
    )
    act_out = json.loads(capsys.readouterr().out)
    assert act_out["count"] == 1

    assert (
        cli_main(
            [
                "ref-constituents",
                "--config",
                str(cfg),
                "--env-file",
                "/dev/null",
                "--date",
                "2025-09-01",
            ]
        )
        == 0
    )
    const_out = json.loads(capsys.readouterr().out)
    assert const_out["instrument_ids"] == ["NSE:EQ:RELIANCE", "NSE:EQ:SYNTHOLD"]

    assert (
        cli_main(
            [
                "ref-coverage",
                "--config",
                str(cfg),
                "--env-file",
                "/dev/null",
            ]
        )
        == 0
    )
    cov_out = json.loads(capsys.readouterr().out)
    assert cov_out["coverage"]["authoritative_research_ready"] is False

    assert (
        cli_main(
            [
                "ref-governance",
                "--config",
                str(cfg),
                "--env-file",
                "/dev/null",
            ]
        )
        == 0
    )
    gov_out = json.loads(capsys.readouterr().out)
    assert len(gov_out["acquisition_checklist"]) == 5
