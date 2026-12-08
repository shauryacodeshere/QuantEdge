"""Session-aware O(N) timeframe aggregation from validated 1-minute OHLCV candles."""

from __future__ import annotations

from datetime import date
from typing import Any

import polars as pl

from quantedge.market_data.candles import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    INT64_MAX,
    AvailabilitySource,
    DataQualityFlag,
    empty_candles_df,
)
from quantedge.market_data.exceptions import MarketDataValidationError, PriceOverflowError
from quantedge.market_data.registry import InstrumentRegistry
from quantedge.market_data.sessions import ExchangeCalendar, Timeframe
from quantedge.market_data.validation import validate_candles

_MICROSECONDS_PER_MINUTE = 60_000_000


def _build_sessions_df(calendar: ExchangeCalendar, dates: list[date]) -> pl.DataFrame:
    """Build a 1-row-per-date session table (avoids bucket row multiplication)."""
    rows: list[dict[str, Any]] = []
    for trading_date in dates:
        if not calendar.is_verified_date(trading_date):
            continue
        entry = calendar.get_entry(trading_date)
        if not entry.is_trading_day or entry.session is None:
            continue
        open_utc, close_utc = entry.session.bounds_utc(trading_date)
        rows.append(
            {
                "_ist_date": trading_date,
                "_sess_open_utc": open_utc,
                "_sess_close_utc": close_utc,
                "_sess_total_minutes": entry.session.duration_minutes(trading_date),
            }
        )
    return pl.DataFrame(
        rows,
        schema={
            "_ist_date": pl.Date(),
            "_sess_open_utc": pl.Datetime("us", "UTC"),
            "_sess_close_utc": pl.Datetime("us", "UTC"),
            "_sess_total_minutes": pl.Int64(),
        },
    )


def aggregate_1m_candles(
    candles: pl.DataFrame,
    *,
    target_timeframe: Timeframe,
    calendar: ExchangeCalendar,
    registry: InstrumentRegistry | None = None,
    validate_input: bool = True,
) -> pl.DataFrame:
    """Aggregate validated 1-minute candles into session-aligned higher timeframes.

    Uses direct O(N) session-relative bucket math (zero intermediate bucket joins).

    Rules enforced:
    - Never merges across instruments, trading sessions, or adjustment statuses.
    - Shortened session-ending buckets containing all expected constituent bars (e.g.
      `15:15-15:30 IST` for `60m`) have `is_complete=True` and `SHORTENED_SESSION_INTERVAL`.
    - Genuinely incomplete buckets (missing bars or incomplete constituents) set
      `is_complete=False`, `INCOMPLETE_BAR`, and `UNKNOWN`/`None` availability.
    - Mixed-provider constituents set `source="MIXED_SOURCES"` and `MIXED_DATA_SOURCE`.
    - Derived daily (`1d`) bars carry `DERIVED_FROM_INTRADAY` and `:derived_1d` source suffix.
    """
    if candles.height == 0:
        return empty_candles_df()

    if target_timeframe == Timeframe.M1:
        raise MarketDataValidationError("target_timeframe must be higher than 1m for aggregation.")

    non_m1 = candles.filter(pl.col("timeframe") != Timeframe.M1.value).height
    if non_m1 > 0:
        raise MarketDataValidationError("Input to aggregate_1m_candles must contain only 1m bars.")

    if validate_input:
        report = validate_candles(candles, registry=registry, calendar=calendar)
        if not report.is_clean:
            raise MarketDataValidationError(
                f"Cannot aggregate unvalidated/dirty 1m candles: {report.issue_counts}"
            )

    work = candles.with_columns(
        pl.col("bar_open_time").dt.convert_time_zone("Asia/Kolkata").dt.date().alias("_ist_date")
    )
    unique_dates = work["_ist_date"].unique().to_list()
    sessions_df = _build_sessions_df(calendar, unique_dates)
    if sessions_df.height == 0:
        return empty_candles_df()

    # 1:1 join per row on trading date: zero bucket row multiplication.
    joined = work.join(sessions_df, on="_ist_date", how="inner").filter(
        (pl.col("bar_open_time") >= pl.col("_sess_open_utc"))
        & (pl.col("bar_close_time") <= pl.col("_sess_close_utc"))
    )
    if joined.height == 0:
        return empty_candles_df()

    if target_timeframe == Timeframe.D1:
        bucketed = joined.with_columns(
            pl.lit(0, dtype=pl.Int64).alias("_bucket_index"),
            pl.col("_sess_open_utc").alias("_bucket_open_utc"),
            pl.col("_sess_close_utc").alias("_bucket_close_utc"),
            pl.col("_sess_total_minutes").alias("_expected_1m_count"),
            pl.lit(False).alias("_is_shortened_interval"),
        )
    else:
        tf_minutes = target_timeframe.minutes
        if tf_minutes is None:
            raise MarketDataValidationError(f"Unsupported intraday timeframe: {target_timeframe}")
        tf_us = tf_minutes * _MICROSECONDS_PER_MINUTE
        bucketed = (
            joined.with_columns(
                (
                    (pl.col("bar_open_time") - pl.col("_sess_open_utc")).dt.total_microseconds()
                    // tf_us
                )
                .cast(pl.Int64)
                .alias("_bucket_index")
            )
            .with_columns(
                (
                    pl.col("_sess_open_utc")
                    + pl.duration(microseconds=pl.col("_bucket_index") * tf_us)
                ).alias("_bucket_open_utc")
            )
            .with_columns(
                pl.min_horizontal(
                    [
                        pl.col("_bucket_open_utc") + pl.duration(microseconds=tf_us),
                        pl.col("_sess_close_utc"),
                    ]
                ).alias("_bucket_close_utc")
            )
            .with_columns(
                (
                    (
                        pl.col("_bucket_close_utc") - pl.col("_bucket_open_utc")
                    ).dt.total_microseconds()
                    // _MICROSECONDS_PER_MINUTE
                )
                .cast(pl.Int64)
                .alias("_expected_1m_count")
            )
            .with_columns(
                (pl.col("_expected_1m_count") < tf_minutes).alias("_is_shortened_interval")
            )
        )

    agg_df = (
        bucketed.sort("bar_open_time")
        .group_by(["instrument_id", "_ist_date", "_bucket_index", "adjustment_status"])
        .agg(
            pl.col("_bucket_open_utc").first().alias("bar_open_time"),
            pl.col("_bucket_close_utc").first().alias("bar_close_time"),
            pl.col("_expected_1m_count").first().alias("_expected_1m_count"),
            pl.col("_is_shortened_interval").first().alias("_is_shortened_interval"),
            pl.col("open").first().alias("open"),
            pl.col("high").max().alias("high"),
            pl.col("low").min().alias("low"),
            pl.col("close").last().alias("close"),
            pl.when(pl.col("volume").null_count() == 0)
            .then(pl.col("volume").cast(pl.Int128).sum())
            .otherwise(None)
            .alias("_volume_sum_i128"),
            pl.col("availability_time").max().alias("_max_avail_time"),
            (
                (pl.col("availability_source") == AvailabilitySource.UNKNOWN.value).any()
                | (pl.col("availability_time").null_count() > 0)
            ).alias("_has_unknown_avail"),
            (pl.col("availability_source") == AvailabilitySource.OBSERVED.value)
            .all()
            .alias("_all_observed_avail"),
            pl.col("availability_source").n_unique().alias("_avail_source_n"),
            pl.col("ingestion_time").max().alias("ingestion_time"),
            pl.col("source").first().alias("_base_source"),
            pl.col("source").n_unique().alias("_source_n"),
            pl.col("is_complete").all().alias("_all_constituents_complete"),
            pl.len().cast(pl.Int64).alias("_observed_count"),
            pl.col("quality_flags")
            .list.explode(keep_nulls=False, empty_as_null=False)
            .unique()
            .alias("_inherited_flags"),
        )
    )

    max_vol = agg_df["_volume_sum_i128"].max()
    if isinstance(max_vol, int) and max_vol > INT64_MAX:
        raise PriceOverflowError("Aggregated volume sum overflows signed Int64.")

    is_complete_expr = (pl.col("_observed_count") == pl.col("_expected_1m_count")) & pl.col(
        "_all_constituents_complete"
    )

    # Complete candles propagate constituent availability conservatively;
    # incomplete candles become UNKNOWN/None to avoid fabricating availability.
    avail_time_expr = (
        pl.when((~is_complete_expr) | pl.col("_has_unknown_avail"))
        .then(None)
        .otherwise(pl.col("_max_avail_time"))
        .cast(pl.Datetime("us", "UTC"))
    )
    avail_source_expr = (
        pl.when((~is_complete_expr) | pl.col("_has_unknown_avail"))
        .then(pl.lit(AvailabilitySource.UNKNOWN.value))
        .when(pl.col("_all_observed_avail"))
        .then(pl.lit(AvailabilitySource.OBSERVED.value))
        .otherwise(pl.lit(AvailabilitySource.ESTIMATED_RULE.value))
    )

    is_daily = target_timeframe == Timeframe.D1
    base_source_expr = (
        pl.when(pl.col("_source_n") > 1)
        .then(pl.lit("MIXED_SOURCES"))
        .otherwise(pl.col("_base_source"))
    )
    source_expr = (base_source_expr + pl.lit(":derived_1d")) if is_daily else base_source_expr
    provenance_value = (
        "derived_from_1m_session_aggregation_daily"
        if is_daily
        else f"derived_from_1m_session_aggregation_{target_timeframe.value}"
    )

    empty_flags = pl.lit([], dtype=pl.List(pl.String()))
    extra_flags = pl.concat_list(
        [
            pl.when(~is_complete_expr)
            .then(pl.lit([DataQualityFlag.INCOMPLETE_BAR.value]))
            .otherwise(empty_flags),
            pl.when(pl.col("_is_shortened_interval"))
            .then(pl.lit([DataQualityFlag.SHORTENED_SESSION_INTERVAL.value]))
            .otherwise(empty_flags),
            pl.when(pl.col("_volume_sum_i128").is_null())
            .then(pl.lit([DataQualityFlag.NULL_VOLUME.value]))
            .otherwise(empty_flags),
            pl.when(avail_time_expr.is_null())
            .then(pl.lit([DataQualityFlag.MISSING_AVAILABILITY_TIME.value]))
            .otherwise(empty_flags),
            pl.when(pl.col("_avail_source_n") > 1)
            .then(pl.lit([DataQualityFlag.MIXED_AVAILABILITY_SOURCE.value]))
            .otherwise(empty_flags),
            pl.when(pl.col("_source_n") > 1)
            .then(pl.lit([DataQualityFlag.MIXED_DATA_SOURCE.value]))
            .otherwise(empty_flags),
            pl.lit([DataQualityFlag.DERIVED_FROM_INTRADAY.value]) if is_daily else empty_flags,
        ]
    )

    result = (
        agg_df.with_columns(
            pl.lit(target_timeframe.value).alias("timeframe"),
            pl.col("bar_close_time").alias("event_time"),
            avail_time_expr.alias("availability_time"),
            avail_source_expr.alias("availability_source"),
            pl.lit(provenance_value).alias("timestamp_provenance"),
            pl.col("_volume_sum_i128").cast(pl.Int64).alias("volume"),
            source_expr.alias("source"),
            is_complete_expr.alias("is_complete"),
            pl.lit(CANDLE_SCHEMA_VERSION).alias("schema_version"),
            pl.concat_list([pl.col("_inherited_flags"), extra_flags])
            .list.drop_nulls()
            .list.unique()
            .list.sort()
            .alias("quality_flags"),
        )
        .select(list(CANDLE_POLARS_SCHEMA.keys()))
        .sort(["instrument_id", "adjustment_status", "bar_open_time"])
        .cast(CANDLE_POLARS_SCHEMA)
    )

    out_report = validate_candles(result, registry=registry, calendar=calendar)
    if not out_report.is_clean:
        raise MarketDataValidationError(
            f"Aggregated output failed clean candle validation: {out_report.issue_counts}"
        )
    return result
