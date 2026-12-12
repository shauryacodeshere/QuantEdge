"""Vectorized Polars batch validation for canonical OHLCV candles."""

from __future__ import annotations

from datetime import date
from enum import StrEnum
from typing import Any

import polars as pl
from pydantic import BaseModel, ConfigDict, Field

from quantedge.market_data.candles import (
    CANDLE_POLARS_SCHEMA,
    INT64_MAX,
    SUPPORTED_CANDLE_SCHEMA_VERSIONS,
    AdjustmentStatus,
    AvailabilitySource,
    DataQualityFlag,
)
from quantedge.market_data.instruments import InstrumentType
from quantedge.market_data.registry import InstrumentRegistry
from quantedge.market_data.sessions import ExchangeCalendar, Timeframe

_DUPLICATE_KEY = (
    "instrument_id",
    "timeframe",
    "bar_open_time",
    "bar_close_time",
    "adjustment_status",
)

# ingestion_time is intentionally excluded: re-ingesting identical data at a later wall-clock
# time is harmless, whereas differences in prices, availability, provenance, or flags conflict.
_VALUE_SIGNATURE_COLS = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "is_complete",
    "source",
    "availability_source",
    "availability_time",
    "timestamp_provenance",
    "schema_version",
)

_MICROSECONDS_PER_MINUTE = 60_000_000


class ValidationSeverity(StrEnum):
    """Action classification for detected batch validation issues."""

    REJECT = "REJECT"
    QUARANTINE = "QUARANTINE"
    WARNING = "WARNING"


class ValidationIssue(BaseModel):
    """Structured diagnostic summary for a single validation rule violation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    category: str
    severity: ValidationSeverity
    count: int = Field(ge=1)
    message: str
    sample_rows: tuple[dict[str, Any], ...] = Field(default=())


class ValidationReport(BaseModel):
    """Aggregate result of vectorized candle batch validation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    is_valid: bool
    is_clean: bool
    total_rows: int = Field(ge=0)
    rejected_rows: int = Field(ge=0)
    quarantined_rows: int = Field(ge=0)
    issues: tuple[ValidationIssue, ...] = Field(default=())
    issue_counts: dict[str, int] = Field(default_factory=dict)


def _sample_records(
    df: pl.DataFrame, mask: pl.Series, *, limit: int = 5
) -> tuple[dict[str, Any], ...]:
    subset = df.filter(mask).select(
        [
            col
            for col in (
                "instrument_id",
                "timeframe",
                "adjustment_status",
                "bar_open_time",
                "bar_close_time",
                "open",
                "high",
                "low",
                "close",
                "volume",
            )
            if col in df.columns
        ]
    )
    return tuple(subset.head(limit).to_dicts())


def _check_schema(schema: pl.Schema) -> list[ValidationIssue]:
    issues: list[ValidationIssue] = []
    missing = [col for col in CANDLE_POLARS_SCHEMA if col not in schema]
    if missing:
        issues.append(
            ValidationIssue(
                category="MISSING_REQUIRED_COLUMNS",
                severity=ValidationSeverity.REJECT,
                count=len(missing),
                message=f"Missing required columns: {', '.join(missing)}",
            )
        )
        return issues

    wrong_dtypes: list[str] = []
    non_utc: list[str] = []
    wrong_units: list[str] = []
    for col, expected_dtype in CANDLE_POLARS_SCHEMA.items():
        actual = schema[col]
        if isinstance(expected_dtype, pl.Datetime):
            if not isinstance(actual, pl.Datetime) or actual.time_zone != "UTC":
                non_utc.append(f"{col}={actual}")
            elif actual.time_unit != expected_dtype.time_unit:
                wrong_units.append(f"{col}={actual} (expected {expected_dtype})")
        elif actual != expected_dtype:
            wrong_dtypes.append(f"{col}={actual} (expected {expected_dtype})")

    if non_utc:
        issues.append(
            ValidationIssue(
                category="NON_UTC_TIMESTAMP_DTYPE",
                severity=ValidationSeverity.REJECT,
                count=len(non_utc),
                message=f"Timestamp columns must be timezone-aware UTC: {', '.join(non_utc)}",
            )
        )
    if wrong_units:
        issues.append(
            ValidationIssue(
                category="INVALID_TIMESTAMP_UNIT",
                severity=ValidationSeverity.REJECT,
                count=len(wrong_units),
                message=(f"Timestamp columns must use 'us' precision: {', '.join(wrong_units)}"),
            )
        )
    if wrong_dtypes:
        issues.append(
            ValidationIssue(
                category="INVALID_COLUMN_DTYPE",
                severity=ValidationSeverity.REJECT,
                count=len(wrong_dtypes),
                message=f"Column dtype mismatch: {', '.join(wrong_dtypes)}",
            )
        )
    return issues


def _build_calendar_lookup_df(calendar: ExchangeCalendar, dates: list[date]) -> pl.DataFrame:
    rows: list[dict[str, Any]] = []
    for trading_date in dates:
        if not calendar.is_verified_date(trading_date):
            rows.append(
                {
                    "_ist_date": trading_date,
                    "_cal_verified": False,
                    "_cal_trading": False,
                    "_sess_open_utc": None,
                    "_sess_close_utc": None,
                    "_expected_1m": 0,
                }
            )
            continue
        entry = calendar.get_entry(trading_date)
        if not entry.is_trading_day or entry.session is None:
            rows.append(
                {
                    "_ist_date": trading_date,
                    "_cal_verified": True,
                    "_cal_trading": False,
                    "_sess_open_utc": None,
                    "_sess_close_utc": None,
                    "_expected_1m": 0,
                }
            )
            continue
        open_utc, close_utc = entry.session.bounds_utc(trading_date)
        rows.append(
            {
                "_ist_date": trading_date,
                "_cal_verified": True,
                "_cal_trading": True,
                "_sess_open_utc": open_utc,
                "_sess_close_utc": close_utc,
                "_expected_1m": entry.session.duration_minutes(trading_date),
            }
        )
    return pl.DataFrame(
        rows,
        schema={
            "_ist_date": pl.Date(),
            "_cal_verified": pl.Boolean(),
            "_cal_trading": pl.Boolean(),
            "_sess_open_utc": pl.Datetime("us", "UTC"),
            "_sess_close_utc": pl.Datetime("us", "UTC"),
            "_expected_1m": pl.Int64(),
        },
    )


def _timeframe_minutes_expr() -> pl.Expr:
    return (
        pl.when(pl.col("timeframe") == Timeframe.M1.value)
        .then(1)
        .when(pl.col("timeframe") == Timeframe.M5.value)
        .then(5)
        .when(pl.col("timeframe") == Timeframe.M15.value)
        .then(15)
        .when(pl.col("timeframe") == Timeframe.M30.value)
        .then(30)
        .when(pl.col("timeframe") == Timeframe.M60.value)
        .then(60)
        .otherwise(None)
        .cast(pl.Int64)
    )


def _evaluate_row_masks(
    df: pl.DataFrame,
    *,
    registry: InstrumentRegistry | None,
    calendar: ExchangeCalendar | None,
    max_price_scaled: int,
) -> tuple[pl.DataFrame, list[ValidationIssue], pl.Series, pl.Series]:
    """Compute per-row reject and quarantine boolean Series preserving exact row identity."""
    n = df.height
    valid_timeframes = [tf.value for tf in Timeframe]
    valid_avail_sources = [src.value for src in AvailabilitySource]
    valid_adjustments = [adj.value for adj in AdjustmentStatus]
    valid_quality_flags = [flag.value for flag in DataQualityFlag]
    supported_versions = list(SUPPORTED_CANDLE_SCHEMA_VERSIONS)

    non_null_cols = [
        col for col in CANDLE_POLARS_SCHEMA if col not in {"availability_time", "volume"}
    ]
    null_expr = pl.any_horizontal([pl.col(c).is_null() for c in non_null_cols])
    empty_str_expr = pl.any_horizontal(
        [
            pl.col(c).str.strip_chars().str.len_chars() == 0
            for c in ("instrument_id", "timestamp_provenance", "source", "schema_version")
        ]
    )
    invalid_qflag_expr = pl.col("quality_flags").list.contains(None) | (
        ~pl.col("quality_flags").list.eval(pl.element().is_in(valid_quality_flags)).list.all()
    )

    rule_specs: list[tuple[str, ValidationSeverity, pl.Expr, str]] = [
        (
            "NULL_REQUIRED_FIELD",
            ValidationSeverity.REJECT,
            null_expr,
            "Required non-nullable candle field contains null.",
        ),
        (
            "EMPTY_IDENTIFIER_OR_PROVENANCE",
            ValidationSeverity.REJECT,
            empty_str_expr,
            "Identifier, source, provenance, and schema_version fields must be non-empty.",
        ),
        (
            "UNSUPPORTED_SCHEMA_VERSION",
            ValidationSeverity.REJECT,
            ~pl.col("schema_version").is_in(supported_versions),
            "Unsupported candle schema_version.",
        ),
        (
            "INVALID_QUALITY_FLAG",
            ValidationSeverity.REJECT,
            invalid_qflag_expr,
            "quality_flags contains null or unrecognized DataQualityFlag values.",
        ),
        (
            "INVALID_ENUM_VALUE",
            ValidationSeverity.REJECT,
            (
                ~pl.col("timeframe").is_in(valid_timeframes)
                | ~pl.col("availability_source").is_in(valid_avail_sources)
                | ~pl.col("adjustment_status").is_in(valid_adjustments)
            ),
            "Invalid timeframe, availability_source, or adjustment_status value.",
        ),
        (
            "INVALID_BAR_BOUNDARIES",
            ValidationSeverity.REJECT,
            (pl.col("bar_open_time") >= pl.col("bar_close_time"))
            | (pl.col("event_time") != pl.col("bar_close_time")),
            "Bars must satisfy bar_open_time < bar_close_time and event_time == bar_close_time.",
        ),
        (
            "INVALID_AVAILABILITY_TIME",
            ValidationSeverity.REJECT,
            (
                (pl.col("availability_source") == AvailabilitySource.UNKNOWN.value)
                & pl.col("availability_time").is_not_null()
            )
            | (
                (pl.col("availability_source") != AvailabilitySource.UNKNOWN.value)
                & pl.col("availability_time").is_null()
            )
            | (
                pl.col("availability_time").is_not_null()
                & (pl.col("availability_time") < pl.col("bar_close_time"))
            ),
            "Availability timestamp violates UNKNOWN-nullable or >= bar_close_time invariants.",
        ),
        (
            "NON_POSITIVE_OR_OVERFLOW_PRICE",
            ValidationSeverity.REJECT,
            (
                (pl.col("open") <= 0)
                | (pl.col("high") <= 0)
                | (pl.col("low") <= 0)
                | (pl.col("close") <= 0)
                | (pl.col("open") > max_price_scaled)
                | (pl.col("high") > max_price_scaled)
                | (pl.col("low") > max_price_scaled)
                | (pl.col("close") > max_price_scaled)
            ),
            "Prices must be strictly positive and within Int64 scaled limits.",
        ),
        (
            "INVALID_OHLC_RELATIONSHIP",
            ValidationSeverity.REJECT,
            (
                (pl.col("high") < pl.col("open"))
                | (pl.col("high") < pl.col("close"))
                | (pl.col("high") < pl.col("low"))
                | (pl.col("low") > pl.col("open"))
                | (pl.col("low") > pl.col("close"))
            ),
            "OHLC invariant violated (high >= open/close/low and low <= open/close).",
        ),
        (
            "NEGATIVE_VOLUME",
            ValidationSeverity.REJECT,
            pl.col("volume").is_not_null() & (pl.col("volume") < 0),
            "Volume must be non-negative when present.",
        ),
    ]

    work = df.with_row_index("_row_idx")
    work = work.with_columns(
        pl.col("bar_open_time").dt.convert_time_zone("Asia/Kolkata").dt.date().alias("_ist_date"),
        (pl.col("bar_close_time") - pl.col("bar_open_time"))
        .dt.total_microseconds()
        .alias("_bar_duration_us"),
        _timeframe_minutes_expr().alias("_tf_minutes"),
    )

    if registry is not None:
        instruments = registry.list_instruments()
        known_ids = [inst.instrument_id for inst in instruments]
        rule_specs.append(
            (
                "UNKNOWN_INSTRUMENT",
                ValidationSeverity.REJECT,
                ~pl.col("instrument_id").is_in(known_ids),
                "Instrument ID is not registered in InstrumentRegistry.",
            )
        )
        lifetime_rows = [
            {
                "instrument_id": inst.instrument_id,
                "_listing_date": inst.listing_date,
                "_delisting_date": inst.delisting_date,
            }
            for inst in instruments
        ]
        if lifetime_rows:
            lifetime_df = pl.DataFrame(
                lifetime_rows,
                schema={
                    "instrument_id": pl.String(),
                    "_listing_date": pl.Date(),
                    "_delisting_date": pl.Date(),
                },
            )
            work = work.join(lifetime_df, on="instrument_id", how="left")
            rule_specs.append(
                (
                    "OUTSIDE_INSTRUMENT_LIFETIME",
                    ValidationSeverity.QUARANTINE,
                    (
                        pl.col("_listing_date").is_not_null()
                        & (pl.col("_ist_date") < pl.col("_listing_date"))
                    )
                    | (
                        pl.col("_delisting_date").is_not_null()
                        & (pl.col("_ist_date") > pl.col("_delisting_date"))
                    ),
                    "Bar date falls outside known instrument listing/delisting dates.",
                )
            )

            spec_rows = [
                {
                    "instrument_id": inst.instrument_id,
                    "_spec_from": spec.spec_effective_from,
                    "_spec_to": spec.spec_effective_to,
                }
                for inst in instruments
                for spec in inst.specifications
            ]
            spec_df = pl.DataFrame(
                spec_rows,
                schema={
                    "instrument_id": pl.String(),
                    "_spec_from": pl.Date(),
                    "_spec_to": pl.Date(),
                },
            )
            spec_coverage = (
                work.select(["_row_idx", "instrument_id", "_ist_date"])
                .join(spec_df, on="instrument_id", how="left")
                .with_columns(
                    (
                        pl.col("_spec_from").is_not_null()
                        & (pl.col("_ist_date") >= pl.col("_spec_from"))
                        & (
                            pl.col("_spec_to").is_null()
                            | (pl.col("_ist_date") <= pl.col("_spec_to"))
                        )
                    ).alias("_spec_ok")
                )
                .group_by("_row_idx")
                .agg(pl.col("_spec_ok").any().alias("_has_valid_spec"))
            )
            work = work.join(spec_coverage, on="_row_idx", how="left")
            rule_specs.append(
                (
                    "OUTSIDE_SPECIFICATION_WINDOW",
                    ValidationSeverity.QUARANTINE,
                    pl.col("instrument_id").is_in(known_ids) & (~pl.col("_has_valid_spec")),
                    "Bar date falls outside all effective InstrumentSpecification windows.",
                )
            )

    # Duplicate detection: include prices, availability, provenance, and normalized quality flags.
    # Only ingestion_time may differ harmlessly for identical re-ingestion duplicates.
    key_list = list(_DUPLICATE_KEY)
    work = work.with_columns(
        pl.col("quality_flags").list.sort().list.join("\x1f").alias("_qflags_sig")
    )
    sig_struct = pl.struct([*_VALUE_SIGNATURE_COLS, "_qflags_sig"])
    work = work.with_columns(
        pl.len().over(key_list).alias("_dup_key_count"),
        sig_struct.n_unique().over(key_list).alias("_dup_sig_count"),
        pl.int_range(pl.len()).over(key_list).alias("_dup_occ_idx"),
    )
    rule_specs.append(
        (
            "DUPLICATE_CONFLICT",
            ValidationSeverity.REJECT,
            (pl.col("_dup_key_count") > 1) & (pl.col("_dup_sig_count") > 1),
            "Conflicting duplicate candles share the same key with differing values or metadata.",
        )
    )
    rule_specs.append(
        (
            "DUPLICATE_IDENTICAL",
            ValidationSeverity.QUARANTINE,
            (pl.col("_dup_key_count") > 1)
            & (pl.col("_dup_sig_count") == 1)
            & (pl.col("_dup_occ_idx") > 0),
            "Identical duplicate candle records detected (excess rows quarantined).",
        )
    )

    # Timestamp ordering within each (instrument_id, timeframe, adjustment_status)
    work = work.with_columns(
        pl.col("bar_close_time")
        .shift(1)
        .over(["instrument_id", "timeframe", "adjustment_status"])
        .alias("_prev_close_time")
    )
    rule_specs.append(
        (
            "OUT_OF_ORDER_TIMESTAMPS",
            ValidationSeverity.QUARANTINE,
            pl.col("_prev_close_time").is_not_null()
            & (pl.col("bar_close_time") < pl.col("_prev_close_time")),
            "Timestamps are not monotonically non-decreasing within instrument/timeframe.",
        )
    )

    # Baseline duration checks even when calendar is omitted
    rule_specs.append(
        (
            "INVALID_BAR_DURATION",
            ValidationSeverity.REJECT,
            (
                (pl.col("timeframe") == Timeframe.M1.value)
                & (pl.col("_bar_duration_us") != _MICROSECONDS_PER_MINUTE)
            )
            | (
                (pl.col("timeframe").is_in(["5m", "15m", "30m", "60m"]))
                & (
                    (pl.col("_bar_duration_us") <= 0)
                    | (
                        pl.col("_bar_duration_us")
                        > pl.col("_tf_minutes") * _MICROSECONDS_PER_MINUTE
                    )
                    | ((pl.col("_bar_duration_us") % _MICROSECONDS_PER_MINUTE) != 0)
                )
            ),
            "Candle bar_close_time - bar_open_time violates timeframe duration invariants.",
        )
    )

    if calendar is not None and n > 0:
        unique_dates = work["_ist_date"].unique().drop_nulls().to_list()
        cal_df = _build_calendar_lookup_df(calendar, unique_dates)
        work = work.join(cal_df, on="_ist_date", how="left")

        # Identify multi-segment trading dates (e.g., halt resumption / split special sessions).
        multi_seg_rows: list[dict[str, Any]] = []
        for trading_date in unique_dates:
            if not calendar.is_verified_date(trading_date):
                continue
            entry = calendar.get_entry(trading_date)
            if (
                entry.is_trading_day
                and entry.session is not None
                and len(entry.session.segments) > 1
            ):
                for seg_open, seg_close in entry.session.segment_bounds_utc(trading_date):
                    multi_seg_rows.append(
                        {
                            "_ist_date": trading_date,
                            "_seg_open_utc": seg_open,
                            "_seg_close_utc": seg_close,
                        }
                    )

        if multi_seg_rows:
            seg_df = pl.DataFrame(
                multi_seg_rows,
                schema={
                    "_ist_date": pl.Date(),
                    "_seg_open_utc": pl.Datetime("us", "UTC"),
                    "_seg_close_utc": pl.Datetime("us", "UTC"),
                },
            )
            seg_coverage = (
                work.select(
                    ["_row_idx", "_ist_date", "bar_open_time", "bar_close_time", "timeframe"]
                )
                .join(seg_df, on="_ist_date", how="left")
                .with_columns(
                    (
                        pl.col("_seg_open_utc").is_null()
                        | (pl.col("timeframe") == Timeframe.D1.value)
                        | (
                            (pl.col("bar_open_time") >= pl.col("_seg_open_utc"))
                            & (pl.col("bar_close_time") <= pl.col("_seg_close_utc"))
                        )
                    ).alias("_in_segment")
                )
                .group_by("_row_idx")
                .agg(pl.col("_in_segment").any().alias("_in_any_segment"))
            )
            work = work.join(seg_coverage, on="_row_idx", how="left")
        else:
            work = work.with_columns(pl.lit(True).alias("_in_any_segment"))

        rule_specs.append(
            (
                "UNVERIFIED_OR_NON_TRADING_DATE",
                ValidationSeverity.QUARANTINE,
                (~pl.col("_cal_verified")) | (~pl.col("_cal_trading")),
                "Bar falls on an unverified calendar date or non-trading holiday.",
            )
        )
        rule_specs.append(
            (
                "OUTSIDE_SESSION_BOUNDS",
                ValidationSeverity.QUARANTINE,
                pl.col("_cal_trading")
                & (
                    (pl.col("bar_open_time") < pl.col("_sess_open_utc"))
                    | (pl.col("bar_close_time") > pl.col("_sess_close_utc"))
                    | (~pl.col("_in_any_segment"))
                ),
                "Bar interval falls outside verified trading session bounds.",
            )
        )
        # Short complete intraday bars are valid only if closing at session close.
        rule_specs.append(
            (
                "INVALID_COMPLETE_SHORT_BAR",
                ValidationSeverity.REJECT,
                pl.col("_cal_trading")
                & pl.col("_tf_minutes").is_not_null()
                & (pl.col("timeframe") != Timeframe.M1.value)
                & pl.col("is_complete")
                & (pl.col("_bar_duration_us") < pl.col("_tf_minutes") * _MICROSECONDS_PER_MINUTE)
                & (pl.col("bar_close_time") != pl.col("_sess_close_utc")),
                "Short intraday bar marked complete before session close.",
            )
        )
        # Subsecond-exact alignment check using microseconds relative to session_open_utc.
        rule_specs.append(
            (
                "MISALIGNED_SESSION_BAR",
                ValidationSeverity.QUARANTINE,
                pl.col("_cal_trading")
                & pl.col("_tf_minutes").is_not_null()
                & (
                    (
                        (pl.col("bar_open_time") - pl.col("_sess_open_utc")).dt.total_microseconds()
                        % (pl.col("_tf_minutes") * _MICROSECONDS_PER_MINUTE)
                    )
                    != 0
                ),
                "Intraday bar open time is not aligned to verified session timeframe boundaries.",
            )
        )

    # Guarantee 1:1 row identity preservation across any joins prior to mask extraction.
    work = work.sort("_row_idx")
    if work.height != n:
        raise RuntimeError("Internal validation join altered row multiplicity.")

    issues: list[ValidationIssue] = []
    reject_mask = pl.Series("_reject", [False] * n, dtype=pl.Boolean)
    rule_specs.append(
        (
            "UNRESOLVED_CLOSING_AUCTION",
            ValidationSeverity.QUARANTINE,
            pl.col("quality_flags").list.contains(DataQualityFlag.UNRESOLVED_CLOSING_AUCTION.value),
            "Closing auction candidate lacks verified date and instrument evidence.",
        )
    )
    quarantine_mask = pl.Series("_quarantine", [False] * n, dtype=pl.Boolean)

    eval_cols = [expr.fill_null(False).alias(cat) for cat, _, expr, _ in rule_specs]
    evaluated = work.select(eval_cols)

    for category, severity, _, message in rule_specs:
        col_series = evaluated[category]
        count = int(col_series.sum())
        if count == 0:
            continue
        if severity == ValidationSeverity.REJECT:
            reject_mask = reject_mask | col_series
        elif severity == ValidationSeverity.QUARANTINE:
            quarantine_mask = quarantine_mask | col_series
        issues.append(
            ValidationIssue(
                category=category,
                severity=severity,
                count=count,
                message=message,
                sample_rows=_sample_records(df, col_series),
            )
        )

    return work, issues, reject_mask, quarantine_mask


def validate_candles(
    candles: pl.DataFrame | pl.LazyFrame,
    *,
    registry: InstrumentRegistry | None = None,
    calendar: ExchangeCalendar | None = None,
    expect_full_session_for_equities: bool = False,
    max_price_scaled: int = INT64_MAX,
) -> ValidationReport:
    """Validate canonical candles using vectorized Polars expressions without mutating input."""
    df = candles.collect() if isinstance(candles, pl.LazyFrame) else candles
    schema_issues = _check_schema(df.schema)
    if schema_issues:
        counts = {issue.category: issue.count for issue in schema_issues}
        return ValidationReport(
            is_valid=False,
            is_clean=False,
            total_rows=df.height,
            rejected_rows=df.height,
            quarantined_rows=0,
            issues=tuple(schema_issues),
            issue_counts=counts,
        )

    if df.height == 0:
        return ValidationReport(
            is_valid=True,
            is_clean=True,
            total_rows=0,
            rejected_rows=0,
            quarantined_rows=0,
            issues=(),
            issue_counts={},
        )

    work, issues, reject_mask, quarantine_mask = _evaluate_row_masks(
        df,
        registry=registry,
        calendar=calendar,
        max_price_scaled=max_price_scaled,
    )

    # Check missing expected 1-minute candles per (instrument_id, adjustment_status, trading_date)
    # without fabricating or forward-filling data.
    if calendar is not None and expect_full_session_for_equities:
        equity_ids: set[str] | None = None
        if registry is not None:
            equity_ids = {
                inst.instrument_id
                for inst in registry.list_instruments(instrument_type=InstrumentType.EQUITY)
            }

        valid_m1 = work.filter(
            (~reject_mask)
            & (~quarantine_mask)
            & (pl.col("timeframe") == Timeframe.M1.value)
            & pl.col("_cal_trading")
        )
        if equity_ids is not None:
            valid_m1 = valid_m1.filter(pl.col("instrument_id").is_in(list(equity_ids)))

        if valid_m1.height > 0:
            session_counts = valid_m1.group_by(
                ["instrument_id", "adjustment_status", "_ist_date"]
            ).agg(
                pl.col("bar_open_time").n_unique().alias("_observed_1m"),
                pl.col("_expected_1m").first().alias("_expected_1m"),
            )
            missing_sessions = session_counts.filter(
                pl.col("_observed_1m") < pl.col("_expected_1m")
            )
            if missing_sessions.height > 0:
                total_missing = int(
                    (missing_sessions["_expected_1m"] - missing_sessions["_observed_1m"]).sum()
                )
                samples = tuple(
                    missing_sessions.sort(["instrument_id", "_ist_date"]).head(5).to_dicts()
                )
                issues.append(
                    ValidationIssue(
                        category="MISSING_EXPECTED_BARS",
                        severity=ValidationSeverity.WARNING,
                        count=total_missing,
                        message=(
                            "Observed 1m count is lower than verified session expectation "
                            "(may indicate no-trade intervals, halts, or provider gaps; "
                            "never auto-filled)."
                        ),
                        sample_rows=samples,
                    )
                )

    rejected_rows = int(reject_mask.sum())
    quarantined_rows = int((quarantine_mask & (~reject_mask)).sum())
    counts = {issue.category: issue.count for issue in issues}

    return ValidationReport(
        is_valid=rejected_rows == 0,
        is_clean=(rejected_rows == 0 and quarantined_rows == 0),
        total_rows=df.height,
        rejected_rows=rejected_rows,
        quarantined_rows=quarantined_rows,
        issues=tuple(issues),
        issue_counts=counts,
    )


def partition_candles(
    candles: pl.DataFrame,
    *,
    registry: InstrumentRegistry | None = None,
    calendar: ExchangeCalendar | None = None,
    expect_full_session_for_equities: bool = False,
    max_price_scaled: int = INT64_MAX,
) -> tuple[pl.DataFrame, pl.DataFrame, ValidationReport]:
    """Partition candles into `(clean_df, flagged_df, report)` while preserving raw `candles`."""
    report = validate_candles(
        candles,
        registry=registry,
        calendar=calendar,
        expect_full_session_for_equities=expect_full_session_for_equities,
        max_price_scaled=max_price_scaled,
    )
    if candles.height == 0 or _check_schema(candles.schema):
        empty = candles.clear()
        return (empty, candles.clone(), report)

    _, _, reject_mask, quarantine_mask = _evaluate_row_masks(
        candles,
        registry=registry,
        calendar=calendar,
        max_price_scaled=max_price_scaled,
    )
    flagged_mask = reject_mask | quarantine_mask
    clean_df = candles.filter(~flagged_mask)
    flagged_df = candles.filter(flagged_mask)
    return clean_df, flagged_df, report
