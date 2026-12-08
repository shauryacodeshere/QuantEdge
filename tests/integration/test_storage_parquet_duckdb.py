"""Integration test for synthetic Parquet storage POC and DuckDB queries."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketDataValidationError,
    MarketSegment,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    aggregate_1m_candles,
    candles_to_polars,
    scaled_int64_to_decimal,
)
from quantedge.storage import (
    aggregate_summary_duckdb,
    query_candles_duckdb,
    read_candles_parquet,
    write_candles_parquet,
)


@pytest.mark.integration
def test_parquet_and_duckdb_roundtrip_and_queries(tmp_path: Path) -> None:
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
                instrument_id="NSE:IDX:SYNTH_50",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="SYNTH_50",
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

    open_utc, _ = cal.session_bounds_utc(date(2024, 1, 2))
    records: list[CandleRecord] = []
    for inst_id, is_idx in (("NSE:EQ:SYNTH_A", False), ("NSE:IDX:SYNTH_50", True)):
        for minute in range(10):
            b_open = open_utc + timedelta(minutes=minute)
            b_close = b_open + timedelta(minutes=1)
            px = Decimal("250.1234") + Decimal(minute) * Decimal("0.25")
            records.append(
                CandleRecord(
                    instrument_id=inst_id,
                    timeframe=Timeframe.M1,
                    bar_open_time=b_open,
                    bar_close_time=b_close,
                    event_time=b_close,
                    availability_time=None if is_idx else b_close,
                    availability_source=(
                        AvailabilitySource.UNKNOWN if is_idx else AvailabilitySource.OBSERVED
                    ),
                    ingestion_time=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
                    timestamp_provenance="synthetic_poc",
                    open=px,
                    high=px + Decimal("0.5000"),
                    low=px - Decimal("0.1000"),
                    close=px + Decimal("0.2000"),
                    volume=None if is_idx else 100 * (minute + 1),
                    source="synthetic",
                    adjustment_status=AdjustmentStatus.RAW,
                    is_complete=True,
                )
            )

    raw_1m = candles_to_polars(records)
    agg_5m = aggregate_1m_candles(raw_1m, target_timeframe=Timeframe.M5, calendar=cal, registry=reg)

    pq_path = tmp_path / "candles_5m.parquet"
    write_candles_parquet(agg_5m, pq_path)

    polars_df = read_candles_parquet(pq_path)
    assert polars_df.schema == CANDLE_POLARS_SCHEMA
    assert polars_df.equals(agg_5m)

    # Exact 4-decimal price round-trip & UTC timestamp preservation
    first_eq = polars_df.filter(pl.col("instrument_id") == "NSE:EQ:SYNTH_A").sort("bar_open_time")
    assert scaled_int64_to_decimal(first_eq["open"][0]) == Decimal("250.1234")
    assert first_eq.schema["bar_close_time"] == pl.Datetime("us", "UTC")
    assert str(first_eq["bar_close_time"][0].tzinfo) == "UTC"

    # DuckDB instrument & time-range filtering
    t_mid = open_utc + timedelta(minutes=5)
    duck_filtered = query_candles_duckdb(
        pq_path, instrument_id="NSE:EQ:SYNTH_A", start_time=t_mid, end_time=t_mid
    )
    assert duck_filtered.height == 1
    assert duck_filtered["volume"][0] == 100 + 200 + 300 + 400 + 500  # 1500

    # DuckDB analytical summary separates by (instrument_id, timeframe, adjustment_status)
    summary = aggregate_summary_duckdb(
        pq_path,
        instrument_id="NSE:EQ:SYNTH_A",
        timeframe=Timeframe.M5,
        adjustment_status=AdjustmentStatus.RAW,
    )
    assert summary["bar_count"][0] == 2
    assert summary["total_volume"][0] == sum(100 * (m + 1) for m in range(10))

    # Rejects quarantined duplicate records on write (report.is_clean required)
    dirty_dup = pl.concat([agg_5m, agg_5m.slice(0, 1)])
    with pytest.raises(MarketDataValidationError, match="dirty candles"):
        write_candles_parquet(dirty_dup, tmp_path / "dirty.parquet", registry=reg, calendar=cal)

    # Requires registry & calendar when require_full_validation=True
    with pytest.raises(MarketDataValidationError, match="Full market-data validation"):
        write_candles_parquet(agg_5m, tmp_path / "unverified.parquet", require_full_validation=True)

    # Rejects naive datetime boundaries in Polars and DuckDB readers
    naive_dt = datetime(2024, 1, 2, 9, 20)
    with pytest.raises(MarketDataValidationError, match="naive timestamps"):
        read_candles_parquet(pq_path, start_time=naive_dt)
    with pytest.raises(MarketDataValidationError, match="naive timestamps"):
        query_candles_duckdb(pq_path, end_time=naive_dt)

    # Mixed timeframes & adjustment statuses remain strictly grouped apart in DuckDB summary
    mixed_df = pl.concat(
        [
            raw_1m,
            agg_5m,
            agg_5m.with_columns(
                pl.lit(AdjustmentStatus.SPLIT_ADJUSTED.value).alias("adjustment_status")
            ),
        ]
    )
    mixed_path = tmp_path / "mixed.parquet"
    write_candles_parquet(
        mixed_df, mixed_path, registry=reg, calendar=cal, require_full_validation=True
    )
    mixed_summary = aggregate_summary_duckdb(mixed_path, instrument_id="NSE:EQ:SYNTH_A")
    assert mixed_summary.height == 3
    assert set(mixed_summary["timeframe"].to_list()) == {"1m", "5m"}
    assert set(mixed_summary["adjustment_status"].to_list()) == {"RAW", "SPLIT_ADJUSTED"}
