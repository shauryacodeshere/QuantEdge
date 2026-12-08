"""Unit tests for exchange sessions, synthetic calendars, and session-aware aggregation."""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import polars as pl
import pytest

from quantedge.market_data import (
    INT64_MAX,
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketDataValidationError,
    MarketSegment,
    PriceOverflowError,
    SessionError,
    SessionSchedule,
    SessionType,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    aggregate_1m_candles,
    candles_to_polars,
    validate_candles,
)


def _build_synthetic_calendar() -> ExchangeCalendar:
    regular = SessionSchedule()
    muhurat = SessionSchedule(
        session_name="SYNTH_MUHURAT",
        local_open=time(18, 15),
        local_close=time(19, 15),
        session_type=SessionType.SPECIAL,
    )
    return ExchangeCalendar.from_entries(
        [
            TradingDayEntry(trading_date=date(2024, 1, 2), is_trading_day=True, session=regular),
            TradingDayEntry(
                trading_date=date(2024, 1, 3),
                is_trading_day=False,
                note="Synthetic Exchange Holiday",
            ),
            TradingDayEntry(trading_date=date(2024, 1, 4), is_trading_day=True, session=regular),
            TradingDayEntry(
                trading_date=date(2024, 11, 1),
                is_trading_day=True,
                session=muhurat,
                note="Synthetic Special Evening Session",
            ),
        ]
    )


def _generate_1m_session_candles(
    *,
    instrument_id: str,
    trading_date: date,
    calendar: ExchangeCalendar,
    count: int | None = None,
    nullable_volume: bool = False,
    availability_source: AvailabilitySource = AvailabilitySource.ESTIMATED_RULE,
    adjustment_status: AdjustmentStatus = AdjustmentStatus.RAW,
) -> pl.DataFrame:
    open_utc, close_utc = calendar.session_bounds_utc(trading_date)
    total_bars = int((close_utc - open_utc).total_seconds() // 60)
    bar_count = total_bars if count is None else count
    records: list[CandleRecord] = []
    for i in range(bar_count):
        b_open = open_utc + timedelta(minutes=i)
        b_close = b_open + timedelta(minutes=1)
        avail = (
            None
            if availability_source == AvailabilitySource.UNKNOWN
            else b_close + timedelta(seconds=2)
        )
        base_price = Decimal("100.00") + Decimal(i) * Decimal("0.10")
        records.append(
            CandleRecord(
                instrument_id=instrument_id,
                timeframe=Timeframe.M1,
                bar_open_time=b_open,
                bar_close_time=b_close,
                event_time=b_close,
                availability_time=avail,
                availability_source=availability_source,
                ingestion_time=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
                timestamp_provenance="synthetic_1m_utc",
                open=base_price,
                high=base_price + Decimal("0.50"),
                low=base_price - Decimal("0.20"),
                close=base_price + Decimal("0.25"),
                volume=None if nullable_volume else (1000 + i),
                source="synthetic_feed",
                adjustment_status=adjustment_status,
                is_complete=True,
            )
        )
    return candles_to_polars(records)


@pytest.mark.unit
def test_exchange_calendar_and_partial_60m_tail_buckets() -> None:
    cal = _build_synthetic_calendar()
    assert cal.is_trading_day(date(2024, 1, 2)) is True
    assert cal.is_trading_day(date(2024, 1, 3)) is False
    assert cal.expected_1m_bars(date(2024, 1, 2)) == 375
    assert cal.expected_1m_bars(date(2024, 11, 1)) == 60

    # Unverified weekday is never assumed to be a trading day
    with pytest.raises(SessionError, match="Unverified exchange calendar date"):
        cal.is_trading_day(date(2024, 1, 5))

    buckets_60m = cal.expected_buckets(date(2024, 1, 2), Timeframe.M60)
    assert len(buckets_60m) == 7  # 6 full 60m bars + 1 partial 15m tail (15:15-15:30 IST)
    assert all(not b.is_partial_tail for b in buckets_60m[:-1])
    assert buckets_60m[-1].is_partial_tail is True
    assert buckets_60m[-1].expected_1m_count == 15


@pytest.mark.unit
def test_session_aware_aggregation_preserves_ohlcv_incomplete_tails_and_daily_flag() -> None:
    cal = _build_synthetic_calendar()
    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:IDX:SYNTH_IDX",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="SYNTH_IDX",
                settlement_type=SettlementType.NONE,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=False,
                    ),
                ),
            ),
        ]
    )

    df_day1 = _generate_1m_session_candles(
        instrument_id="NSE:EQ:SYNTH_A", trading_date=date(2024, 1, 2), calendar=cal, count=375
    )
    df_day2_partial = _generate_1m_session_candles(
        instrument_id="NSE:EQ:SYNTH_A", trading_date=date(2024, 1, 4), calendar=cal, count=3
    )
    df_idx_special = _generate_1m_session_candles(
        instrument_id="NSE:IDX:SYNTH_IDX",
        trading_date=date(2024, 11, 1),
        calendar=cal,
        count=60,
        nullable_volume=True,
        availability_source=AvailabilitySource.UNKNOWN,
    )
    combined = pl.concat([df_day1, df_day2_partial, df_idx_special])

    # 60m aggregation:
    # day1 has 6 full 60m bars + 1 shortened 15m tail (all 15 bars present -> complete!);
    # day2 has 1 incomplete bar (only 3 of 60 bars -> is_complete=False);
    # idx special has 1 complete 60m bar.
    agg_60m = aggregate_1m_candles(
        combined, target_timeframe=Timeframe.M60, calendar=cal, registry=reg
    )
    eq_60m = agg_60m.filter(pl.col("instrument_id") == "NSE:EQ:SYNTH_A")
    assert eq_60m.height == 8
    assert eq_60m["is_complete"].to_list() == [True, True, True, True, True, True, True, False]
    assert DataQualityFlag.SHORTENED_SESSION_INTERVAL.value in eq_60m["quality_flags"][6]
    assert DataQualityFlag.INCOMPLETE_BAR.value not in eq_60m["quality_flags"][6]
    assert DataQualityFlag.INCOMPLETE_BAR.value in eq_60m["quality_flags"][7]
    assert eq_60m["availability_time"][7] is None
    assert eq_60m["availability_source"][7] == AvailabilitySource.UNKNOWN.value

    # Index special evening session preserves null volume and UNKNOWN availability
    idx_60m = agg_60m.filter(pl.col("instrument_id") == "NSE:IDX:SYNTH_IDX")
    assert idx_60m.height == 1
    assert idx_60m["is_complete"][0] is True
    assert idx_60m["volume"][0] is None
    assert idx_60m["availability_time"][0] is None
    assert idx_60m["availability_source"][0] == AvailabilitySource.UNKNOWN.value

    # Derived daily bars carry DERIVED_FROM_INTRADAY and do not merge across sessions
    agg_1d = aggregate_1m_candles(
        combined, target_timeframe=Timeframe.D1, calendar=cal, registry=reg
    )
    assert agg_1d.height == 3
    for flags in agg_1d["quality_flags"].to_list():
        assert DataQualityFlag.DERIVED_FROM_INTRADAY.value in flags
    assert agg_1d.filter(pl.col("instrument_id") == "NSE:EQ:SYNTH_A")["is_complete"].to_list() == [
        True,
        False,
    ]
    assert agg_1d["source"][0].endswith(":derived_1d")

    # Rejects non-1m input
    with pytest.raises(MarketDataValidationError, match="only 1m bars"):
        aggregate_1m_candles(agg_60m, target_timeframe=Timeframe.D1, calendar=cal)


@pytest.mark.unit
def test_aggregation_missing_final_bar_incomplete_constituents_mixed_sources_and_overflow() -> None:
    cal = _build_synthetic_calendar()
    # 4 bars (missing final 5th minute 09:19-09:20): availability must become UNKNOWN/None,
    # never violating availability_time < bar_close_time.
    df_missing_final = _generate_1m_session_candles(
        instrument_id="NSE:EQ:SYNTH_A", trading_date=date(2024, 1, 2), calendar=cal, count=4
    )
    agg_missing = aggregate_1m_candles(
        df_missing_final, target_timeframe=Timeframe.M5, calendar=cal
    )
    assert agg_missing.height == 1
    assert agg_missing["is_complete"][0] is False
    assert agg_missing["availability_time"][0] is None
    assert agg_missing["availability_source"][0] == AvailabilitySource.UNKNOWN.value
    assert DataQualityFlag.INCOMPLETE_BAR.value in agg_missing["quality_flags"][0]
    assert validate_candles(agg_missing, calendar=cal).is_valid is True

    # Full 5 bars where 1 constituent bar is incomplete -> aggregated bar is incomplete & UNKNOWN.
    df_5 = _generate_1m_session_candles(
        instrument_id="NSE:EQ:SYNTH_A", trading_date=date(2024, 1, 2), calendar=cal, count=5
    )
    df_incomp_const = (
        df_5.with_row_index("_i")
        .with_columns(
            pl.when(pl.col("_i") == 2)
            .then(False)
            .otherwise(pl.col("is_complete"))
            .alias("is_complete")
        )
        .drop("_i")
    )
    agg_incomp = aggregate_1m_candles(df_incomp_const, target_timeframe=Timeframe.M5, calendar=cal)
    assert agg_incomp["is_complete"][0] is False
    assert agg_incomp["availability_time"][0] is None
    assert agg_incomp["availability_source"][0] == AvailabilitySource.UNKNOWN.value

    # Complete bucket with mixed availability sources and mixed data providers.
    df_mixed = (
        df_5.with_row_index("_i")
        .with_columns(
            pl.when(pl.col("_i") == 0)
            .then(pl.lit(AvailabilitySource.OBSERVED.value))
            .otherwise(pl.col("availability_source"))
            .alias("availability_source"),
            pl.when(pl.col("_i") == 4)
            .then(pl.lit("secondary_feed"))
            .otherwise(pl.col("source"))
            .alias("source"),
        )
        .drop("_i")
    )
    agg_mixed = aggregate_1m_candles(df_mixed, target_timeframe=Timeframe.M5, calendar=cal)
    assert agg_mixed["is_complete"][0] is True
    assert agg_mixed["availability_source"][0] == AvailabilitySource.ESTIMATED_RULE.value
    assert agg_mixed["source"][0] == "MIXED_SOURCES"
    assert DataQualityFlag.MIXED_AVAILABILITY_SOURCE.value in agg_mixed["quality_flags"][0]
    assert DataQualityFlag.MIXED_DATA_SOURCE.value in agg_mixed["quality_flags"][0]

    # Volume overflow check
    df_vol_overflow = df_5.with_columns(pl.lit(INT64_MAX // 2).cast(pl.Int64).alias("volume"))
    with pytest.raises(PriceOverflowError, match="Aggregated volume"):
        aggregate_1m_candles(df_vol_overflow, target_timeframe=Timeframe.M5, calendar=cal)


@pytest.mark.unit
def test_aggregation_requires_clean_output_rejecting_quarantined_results() -> None:
    cal = _build_synthetic_calendar()
    # Registry spec starts 2024-02-01, so 2024-01-02 bars are valid structurally
    # but quarantined (OUTSIDE_SPECIFICATION_WINDOW -> is_valid=True, is_clean=False).
    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 2, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                    ),
                ),
            )
        ]
    )
    df_5 = _generate_1m_session_candles(
        instrument_id="NSE:EQ:SYNTH_A", trading_date=date(2024, 1, 2), calendar=cal, count=5
    )
    assert validate_candles(df_5, registry=reg, calendar=cal).is_valid is True
    assert validate_candles(df_5, registry=reg, calendar=cal).is_clean is False

    with pytest.raises(MarketDataValidationError, match="clean candle validation"):
        aggregate_1m_candles(
            df_5,
            target_timeframe=Timeframe.M5,
            calendar=cal,
            registry=reg,
            validate_input=False,
        )
