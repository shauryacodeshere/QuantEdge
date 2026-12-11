"""Deterministic synthetic reference-data fixtures (non-authoritative local test/CLI data)."""

from __future__ import annotations

from datetime import UTC, date, datetime, time
from decimal import Decimal

from quantedge.market_data.candles import AvailabilitySource
from quantedge.market_data.instruments import (
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
)
from quantedge.market_data.sessions import (
    CalendarDayStatus,
    ExchangeSessionSegment,
    SessionSchedule,
    SessionType,
    TradingDayEntry,
)
from quantedge.reference_data.contracts import (
    CorporateActionRecord,
    CorporateActionType,
    IndexConstituentRecord,
    IndexCoverageWindow,
    LocalFixtureBundle,
    SourceProvenance,
)


def build_synthetic_reference_fixture_bundle() -> LocalFixtureBundle:
    """Create a purely synthetic reference fixture bundle covering sessions, actions, & membership.

    Explicitly marked `is_synthetic=True`; must never be mistaken for official NSE records.
    """
    ingested_utc = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    provenance = SourceProvenance(
        source_id="synthetic_phase1c3_fixture",
        source_name="QuantEdge Phase 1C.3 Synthetic Test Fixture",
        source_document="synthetic://phase1c3/v1",
        is_synthetic=True,
        retrieved_at_utc=ingested_utc,
        notes="Purely synthetic fixture for deterministic tests and offline CLI demos.",
    )

    calendar_entries = (
        TradingDayEntry(
            trading_date=date(2025, 10, 20),
            is_trading_day=True,
            session=SessionSchedule(),
            note="Synthetic regular NSE trading session",
            source_id="synthetic_phase1c3_fixture",
        ),
        TradingDayEntry(
            trading_date=date(2025, 10, 21),
            is_trading_day=True,
            session=SessionSchedule(
                session_name="SYNTH_MUHURAT",
                local_open=time(18, 0),
                local_close=time(19, 0),
                session_type=SessionType.SPECIAL,
            ),
            note="Synthetic Muhurat special evening session",
            source_id="synthetic_phase1c3_fixture",
        ),
        TradingDayEntry(
            trading_date=date(2025, 10, 22),
            is_trading_day=False,
            day_status=CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
            note="Synthetic exchange holiday closure",
            source_id="synthetic_phase1c3_fixture",
        ),
        TradingDayEntry(
            trading_date=date(2025, 10, 25),
            is_trading_day=True,
            session=SessionSchedule(
                session_name="SYNTH_SPECIAL_SATURDAY_DRILL",
                session_type=SessionType.SPECIAL,
                segments=(
                    ExchangeSessionSegment(
                        segment_id="morning_dr",
                        open_ist=time(9, 15),
                        close_ist=time(10, 0),
                        segment_type="SPECIAL",
                    ),
                    ExchangeSessionSegment(
                        segment_id="afternoon_dr",
                        open_ist=time(11, 30),
                        close_ist=time(12, 30),
                        segment_type="SPECIAL",
                    ),
                ),
            ),
            note="Synthetic multi-segment special Saturday session",
            source_id="synthetic_phase1c3_fixture",
        ),
        TradingDayEntry(
            trading_date=date(2025, 10, 27),
            is_trading_day=False,
            day_status=CalendarDayStatus.KNOWN_CLOSED_EXCEPTIONAL,
            note="Synthetic exceptional intraday closure",
            source_id="synthetic_phase1c3_fixture",
        ),
    )

    corporate_actions = (
        CorporateActionRecord(
            action_id="CA-SYNTH-RELIANCE-BONUS-2024",
            instrument_id="NSE:EQ:RELIANCE",
            action_type=CorporateActionType.BONUS,
            announcement_date=date(2024, 9, 5),
            ex_date=date(2024, 10, 28),
            record_date=date(2024, 10, 28),
            effective_date=date(2024, 10, 28),
            availability_time_utc=datetime(2024, 9, 5, 13, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.ESTIMATED_RULE,
            ingestion_time_utc=ingested_utc,
            source_id="synthetic_phase1c3_fixture",
            ratio_numerator=1,
            ratio_denominator=1,
            notes="Synthetic 1:1 bonus fixture echoing observed Phase 1B.2 Reliance ex-date",
        ),
        CorporateActionRecord(
            action_id="CA-SYNTH-ALPHA-SPLIT-2025",
            instrument_id="NSE:EQ:SYNTHALPHA",
            action_type=CorporateActionType.SPLIT,
            announcement_date=date(2025, 6, 1),
            ex_date=date(2025, 7, 15),
            record_date=date(2025, 7, 15),
            effective_date=date(2025, 7, 15),
            availability_time_utc=datetime(2025, 6, 1, 11, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.OBSERVED,
            ingestion_time_utc=ingested_utc,
            source_id="synthetic_phase1c3_fixture",
            ratio_numerator=5,
            ratio_denominator=1,
            notes="Synthetic 5:1 stock split",
        ),
        CorporateActionRecord(
            action_id="CA-SYNTH-TCS-DIV-2025",
            instrument_id="NSE:EQ:TCS",
            action_type=CorporateActionType.CASH_DIVIDEND,
            announcement_date=date(2025, 7, 10),
            ex_date=date(2025, 7, 25),
            record_date=date(2025, 7, 25),
            effective_date=date(2025, 7, 25),
            availability_time_utc=datetime(2025, 7, 10, 12, 30, tzinfo=UTC),
            availability_source=AvailabilitySource.OBSERVED,
            ingestion_time_utc=ingested_utc,
            source_id="synthetic_phase1c3_fixture",
            cash_amount_inr=Decimal("10.00"),
            notes="Synthetic cash dividend (retained separately from split/bonus ratios)",
        ),
    )

    index_constituents = (
        IndexConstituentRecord(
            record_id="CONST-SYNTH-N50-RELIANCE",
            index_id="NSE:IDX:NIFTY50",
            instrument_id="NSE:EQ:RELIANCE",
            effective_from=date(2020, 1, 1),
            effective_to=None,
            announcement_time_utc=datetime(2019, 12, 1, 12, 0, tzinfo=UTC),
            availability_time_utc=datetime(2019, 12, 1, 12, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.ESTIMATED_RULE,
            ingestion_time_utc=ingested_utc,
            change_reason="Synthetic baseline constituent",
            source_id="synthetic_phase1c3_fixture",
        ),
        IndexConstituentRecord(
            record_id="CONST-SYNTH-N50-OLDCO",
            index_id="NSE:IDX:NIFTY50",
            instrument_id="NSE:EQ:SYNTHOLD",
            effective_from=date(2020, 1, 1),
            effective_to=date(2025, 9, 29),
            announcement_time_utc=datetime(2025, 8, 25, 12, 0, tzinfo=UTC),
            availability_time_utc=datetime(2025, 8, 25, 12, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.OBSERVED,
            ingestion_time_utc=ingested_utc,
            change_reason="Synthetic historical exclusion preventing survivorship bias",
            source_id="synthetic_phase1c3_fixture",
        ),
        IndexConstituentRecord(
            record_id="CONST-SYNTH-N50-NEWCO",
            index_id="NSE:IDX:NIFTY50",
            instrument_id="NSE:EQ:SYNTHALPHA",
            effective_from=date(2025, 9, 30),
            effective_to=None,
            announcement_time_utc=datetime(2025, 8, 25, 12, 0, tzinfo=UTC),
            availability_time_utc=datetime(2025, 8, 25, 12, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.OBSERVED,
            ingestion_time_utc=ingested_utc,
            change_reason="Synthetic index rebalance addition",
            source_id="synthetic_phase1c3_fixture",
        ),
    )

    index_coverage = (
        IndexCoverageWindow(
            coverage_id="COV-SYNTH-N50-2020-2025",
            index_id="NSE:IDX:NIFTY50",
            coverage_from=date(2020, 1, 1),
            coverage_to=date(2025, 12, 31),
            is_complete=True,
            is_synthetic=True,
            ingestion_time_utc=ingested_utc,
            source_id="synthetic_phase1c3_fixture",
            notes="Synthetic completeness declaration covering test dates",
        ),
    )

    lifecycle_events = (
        InstrumentLifecycleEvent(
            event_id="LIFE-SYNTH-OLD-DELIST",
            instrument_id="NSE:EQ:SYNTHOLD",
            event_type=InstrumentLifecycleEventType.DELISTING,
            effective_date=date(2025, 10, 15),
            announcement_time_utc=datetime(2025, 9, 30, 12, 0, tzinfo=UTC),
            availability_time_utc=datetime(2025, 9, 30, 12, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.OBSERVED,
            ingestion_time_utc=ingested_utc,
            source_id="synthetic_phase1c3_fixture",
            notes="Synthetic permanent delisting",
        ),
    )

    return LocalFixtureBundle(
        is_synthetic=True,
        provenance=provenance,
        calendar_entries=calendar_entries,
        corporate_actions=corporate_actions,
        index_constituents=index_constituents,
        index_coverage=index_coverage,
        lifecycle_events=lifecycle_events,
    )
