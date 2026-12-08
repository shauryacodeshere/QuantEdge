"""Unit tests for candle schema, price precision/overflow, and vectorized batch validation."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, localcontext
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from pydantic import ValidationError

from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    PriceInputUnit,
    PriceOverflowError,
    PricePrecisionError,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    candles_to_polars,
    decimal_to_scaled_int64,
    encode_price_columns_to_int64,
    partition_candles,
    scaled_int64_to_decimal,
    validate_candles,
)


def _sample_record(
    *,
    instrument_id: str = "NSE:EQ:SYNTH_A",
    bar_open: datetime | None = None,
    volume: int | None = 1500,
    open_px: Decimal = Decimal("100.0525"),
    high_px: Decimal = Decimal("101.0000"),
    low_px: Decimal = Decimal("99.5000"),
    close_px: Decimal = Decimal("100.7500"),
    availability_source: AvailabilitySource = AvailabilitySource.ESTIMATED_RULE,
) -> CandleRecord:
    b_open = bar_open or datetime(2024, 1, 2, 3, 45, tzinfo=UTC)
    b_close = b_open + timedelta(minutes=1)
    avail = None if availability_source == AvailabilitySource.UNKNOWN else b_close
    return CandleRecord(
        instrument_id=instrument_id,
        timeframe=Timeframe.M1,
        bar_open_time=b_open,
        bar_close_time=b_close,
        event_time=b_close,
        availability_time=avail,
        availability_source=availability_source,
        ingestion_time=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
        timestamp_provenance="synthetic_fixture",
        open=open_px,
        high=high_px,
        low=low_px,
        close=close_px,
        volume=volume,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
        is_complete=True,
    )


@pytest.mark.unit
def test_price_precision_overflow_context_independence_and_explicit_units() -> None:
    assert decimal_to_scaled_int64(Decimal("100.0525")) == 1_000_525
    assert scaled_int64_to_decimal(1_000_525) == Decimal("100.0525")

    with localcontext() as ctx:
        ctx.prec = 4
        assert decimal_to_scaled_int64(Decimal("12345.6789")) == 123_456_789
        assert scaled_int64_to_decimal(123_456_789) == Decimal("12345.6789")

    with pytest.raises(PricePrecisionError, match="more than 4 decimal places"):
        decimal_to_scaled_int64(Decimal("123.45678"))

    rounded = decimal_to_scaled_int64(Decimal("123.45678"), rounding=ROUND_HALF_UP)
    assert rounded == 1_234_568

    with pytest.raises(PriceOverflowError, match="exceeds signed Int64"):
        decimal_to_scaled_int64(Decimal("1000000000000000.0000"))

    raw_int_df = pl.DataFrame({"open": [100], "high": [105], "low": [99], "close": [102]})
    scaled_from_raw = encode_price_columns_to_int64(raw_int_df, input_unit=PriceInputUnit.RAW_INR)
    assert scaled_from_raw["open"][0] == 1_000_000

    already_scaled = encode_price_columns_to_int64(
        scaled_from_raw, input_unit=PriceInputUnit.SCALED_1E4
    )
    assert already_scaled["open"][0] == 1_000_000

    with pytest.raises(PricePrecisionError, match="requires integer dtype"):
        encode_price_columns_to_int64(
            pl.DataFrame({"open": [100.5], "high": [101.0], "low": [100.0], "close": [100.5]}),
            input_unit=PriceInputUnit.SCALED_1E4,
        )

    bad_str_df = pl.DataFrame(
        {"open": ["12.34567"], "high": ["13.0"], "low": ["12.0"], "close": ["12.5"]}
    )
    with pytest.raises(PricePrecisionError):
        encode_price_columns_to_int64(bad_str_df, input_unit=PriceInputUnit.RAW_INR)


@pytest.mark.unit
def test_candle_record_utc_and_availability_invariants() -> None:
    # Naive timestamp rejected
    with pytest.raises(ValidationError, match="UTC"):
        _sample_record(bar_open=datetime(2024, 1, 2, 9, 15))

    # Nullable index volume allowed; UNKNOWN availability forbids availability_time
    idx_rec = _sample_record(
        instrument_id="NSE:IDX:SYNTH_50",
        volume=None,
        availability_source=AvailabilitySource.UNKNOWN,
    )
    assert idx_rec.volume is None
    assert idx_rec.availability_time is None


@pytest.mark.unit
def test_vectorized_validation_catches_invalid_ohlcv_duplicates_and_missing_bars() -> None:
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2024, 1, 2), is_trading_day=True, session=SessionSchedule()
            )
        ]
    )
    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                listing_date=date(2020, 1, 1),
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                    ),
                ),
            )
        ]
    )

    rec1 = _sample_record(bar_open=datetime(2024, 1, 2, 3, 45, tzinfo=UTC))
    rec2 = _sample_record(bar_open=datetime(2024, 1, 2, 3, 46, tzinfo=UTC))
    base_df = candles_to_polars([rec1, rec2])

    # Missing expected bars warning on valid subset (2 of 375 bars) without auto-filling
    report_ok = validate_candles(
        base_df, registry=reg, calendar=cal, expect_full_session_for_equities=True
    )
    assert report_ok.is_valid is True
    assert report_ok.is_clean is True
    assert report_ok.issue_counts["MISSING_EXPECTED_BARS"] == 373

    # Identical duplicate vs conflicting duplicate + invalid OHLC + negative volume
    ident_dup = base_df.slice(0, 1)
    conflict_dup = base_df.slice(1, 1).with_columns(pl.lit(1_008_000).cast(pl.Int64).alias("close"))
    bad_ohlc = base_df.slice(0, 1).with_columns(
        (pl.col("bar_open_time") + timedelta(minutes=2)).alias("bar_open_time"),
        (pl.col("bar_close_time") + timedelta(minutes=2)).alias("bar_close_time"),
        (pl.col("event_time") + timedelta(minutes=2)).alias("event_time"),
        (pl.col("availability_time") + timedelta(minutes=2)).alias("availability_time"),
        pl.lit(10_000).cast(pl.Int64).alias("high"),
        pl.lit(-5).cast(pl.Int64).alias("volume"),
    )
    raw_df = pl.concat([base_df, ident_dup, conflict_dup, bad_ohlc])
    raw_height_before = raw_df.height

    clean_df, flagged_df, report_bad = partition_candles(raw_df, registry=reg, calendar=cal)
    # Raw input DataFrame must remain untouched
    assert raw_df.height == raw_height_before
    assert report_bad.is_valid is False
    assert report_bad.issue_counts["DUPLICATE_IDENTICAL"] == 1
    assert report_bad.issue_counts["DUPLICATE_CONFLICT"] == 2
    assert report_bad.issue_counts["INVALID_OHLC_RELATIONSHIP"] == 1
    assert report_bad.issue_counts["NEGATIVE_VOLUME"] == 1
    assert clean_df.height == 1  # rec1 kept once; rec2 conflicted; ident_dup & bad_ohlc flagged
    assert flagged_df.height == 4

    # Non-UTC timestamp dtype rejected at schema check
    ist_df = base_df.with_columns(
        pl.col("bar_open_time").dt.convert_time_zone(str(ZoneInfo("Asia/Kolkata")))
    )
    ist_report = validate_candles(ist_df)
    assert ist_report.is_valid is False
    assert "NON_UTC_TIMESTAMP_DTYPE" in ist_report.issue_counts


@pytest.mark.unit
def test_validation_provenance_duplicates_subsecond_duration_spec_and_adjustment_splits() -> None:
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2024, 1, 2), is_trading_day=True, session=SessionSchedule()
            )
        ]
    )
    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                listing_date=date(2020, 1, 1),
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 10),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                    ),
                ),
            )
        ]
    )

    rec1 = _sample_record(bar_open=datetime(2024, 1, 2, 3, 45, tzinfo=UTC))
    df1 = candles_to_polars([rec1])

    # 1. Ingestion-time-only difference is IDENTICAL duplicate (quarantine), whereas differing
    #    availability_time, provenance, or quality_flags is CONFLICTING duplicate (reject).
    dup_reingest = df1.with_columns(
        (pl.col("ingestion_time") + timedelta(hours=1)).alias("ingestion_time")
    )
    rep_ident = validate_candles(pl.concat([df1, dup_reingest]))
    assert rep_ident.issue_counts == {"DUPLICATE_IDENTICAL": 1}

    dup_diff_prov = df1.with_columns(pl.lit("other_provenance").alias("timestamp_provenance"))
    assert validate_candles(pl.concat([df1, dup_diff_prov])).issue_counts["DUPLICATE_CONFLICT"] == 2

    dup_diff_avail = df1.with_columns(
        (pl.col("availability_time") + timedelta(seconds=5)).alias("availability_time")
    )
    assert (
        validate_candles(pl.concat([df1, dup_diff_avail])).issue_counts["DUPLICATE_CONFLICT"] == 2
    )

    dup_diff_flags = df1.with_columns(pl.lit(["NULL_VOLUME"]).alias("quality_flags"))
    assert (
        validate_candles(pl.concat([df1, dup_diff_flags])).issue_counts["DUPLICATE_CONFLICT"] == 2
    )

    # 2. Unsupported schema_version, invalid quality flag, empty provenance, and ms timestamp unit
    bad_meta = df1.with_columns(
        pl.lit("9.9.9").alias("schema_version"),
        pl.lit(["BOGUS_FLAG"]).alias("quality_flags"),
        pl.lit("   ").alias("source"),
    )
    rep_meta = validate_candles(bad_meta)
    assert rep_meta.issue_counts["UNSUPPORTED_SCHEMA_VERSION"] == 1
    assert rep_meta.issue_counts["INVALID_QUALITY_FLAG"] == 1
    assert rep_meta.issue_counts["EMPTY_IDENTIFIER_OR_PROVENANCE"] == 1

    ms_df = df1.with_columns(pl.col("bar_open_time").cast(pl.Datetime("ms", "UTC")))
    assert "INVALID_TIMESTAMP_UNIT" in validate_candles(ms_df).issue_counts

    # 3. Subsecond misalignment + spec window violation
    subsec_df = df1.with_columns(
        (pl.col("bar_open_time") + timedelta(milliseconds=500)).alias("bar_open_time"),
        (pl.col("bar_close_time") + timedelta(milliseconds=500)).alias("bar_close_time"),
        (pl.col("event_time") + timedelta(milliseconds=500)).alias("event_time"),
        (pl.col("availability_time") + timedelta(milliseconds=500)).alias("availability_time"),
    )
    rep_sub = validate_candles(subsec_df, registry=reg, calendar=cal)
    assert rep_sub.issue_counts["MISALIGNED_SESSION_BAR"] == 1
    assert rep_sub.issue_counts["OUTSIDE_SPECIFICATION_WINDOW"] == 1

    # 4. Invalid 5m bar duration (4 minutes marked complete before session close)
    bad_5m = df1.with_columns(
        pl.lit(Timeframe.M5.value).alias("timeframe"),
        (pl.col("bar_close_time") + timedelta(minutes=3)).alias("bar_close_time"),
        (pl.col("event_time") + timedelta(minutes=3)).alias("event_time"),
        (pl.col("availability_time") + timedelta(minutes=3)).alias("availability_time"),
    )
    rep_5m = validate_candles(bad_5m, calendar=cal)
    assert rep_5m.issue_counts["INVALID_COMPLETE_SHORT_BAR"] == 1

    # 5. Missing-bar diagnostics track RAW and SPLIT_ADJUSTED separately (374 missing each = 748)
    raw_and_adj = pl.concat(
        [
            df1,
            df1.with_columns(
                pl.lit(AdjustmentStatus.SPLIT_ADJUSTED.value).alias("adjustment_status")
            ),
        ]
    )
    rep_missing = validate_candles(raw_and_adj, calendar=cal, expect_full_session_for_equities=True)
    assert rep_missing.issue_counts["MISSING_EXPECTED_BARS"] == 374 * 2
