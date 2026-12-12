"""Canonical versioned OHLCV candle schema and fixed-point price helpers.

Design notes:
- Bulk historical datasets use Polars/Arrow columnar representations (`Int64` scaled by
  `PRICE_SCALE = 10_000`, approved in principle per ADR-012) with batch validation rather
  than instantiating millions of Pydantic or Python `Decimal` objects.
- `CandleRecord` is provided strictly for discrete boundary validation and small fixtures.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation, localcontext
from enum import StrEnum

import polars as pl
import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.market_data.exceptions import PriceOverflowError, PricePrecisionError
from quantedge.market_data.sessions import ExchangeCalendar, SessionClassification, Timeframe

PRICE_SCALE = 10_000
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
CANDLE_SCHEMA_VERSION = "1.0.0"
PROVIDER_ADJUSTED_CANDLE_SCHEMA_VERSION = "1.1.0"
SUPPORTED_CANDLE_SCHEMA_VERSIONS = frozenset(
    {CANDLE_SCHEMA_VERSION, PROVIDER_ADJUSTED_CANDLE_SCHEMA_VERSION}
)
_DECIMAL_WORK_PRECISION = 50


class PriceInputUnit(StrEnum):
    """Explicit unit declaration for batch price encoding."""

    RAW_INR = "raw_inr"
    SCALED_1E4 = "scaled_1e4"


class AvailabilitySource(StrEnum):
    """Provenance classification of historical/live bar availability timestamps."""

    OBSERVED = "OBSERVED"
    ESTIMATED_RULE = "ESTIMATED_RULE"
    UNKNOWN = "UNKNOWN"


class AdjustmentStatus(StrEnum):
    """Corporate-action price adjustment state."""

    RAW = "RAW"
    SPLIT_ADJUSTED = "SPLIT_ADJUSTED"
    TOTAL_RETURN = "TOTAL_RETURN"
    PROVIDER_ADJUSTED = "PROVIDER_ADJUSTED"
    UNVERIFIED = "UNVERIFIED"


class DataQualityFlag(StrEnum):
    """Canonical non-fatal or diagnostic quality annotations for candle bars."""

    INCOMPLETE_BAR = "INCOMPLETE_BAR"
    SHORTENED_SESSION_INTERVAL = "SHORTENED_SESSION_INTERVAL"
    DERIVED_FROM_INTRADAY = "DERIVED_FROM_INTRADAY"
    MISSING_AVAILABILITY_TIME = "MISSING_AVAILABILITY_TIME"
    NULL_VOLUME = "NULL_VOLUME"
    DUPLICATE_IDENTICAL_RESOLVED = "DUPLICATE_IDENTICAL_RESOLVED"
    HALT_OR_NO_TRADE_GAP = "HALT_OR_NO_TRADE_GAP"
    MISSING_EXPECTED_BARS = "MISSING_EXPECTED_BARS"
    MIXED_AVAILABILITY_SOURCE = "MIXED_AVAILABILITY_SOURCE"
    MIXED_DATA_SOURCE = "MIXED_DATA_SOURCE"
    CLOSING_AUCTION_SESSION = "CLOSING_AUCTION_SESSION"
    UNRESOLVED_CLOSING_AUCTION = "UNRESOLVED_CLOSING_AUCTION"
    POST_CLOSE_SESSION = "POST_CLOSE_SESSION"
    SPECIAL_SESSION_BAR = "SPECIAL_SESSION_BAR"
    UNKNOWN_SESSION_BAR = "UNKNOWN_SESSION_BAR"
    UNVERIFIED_CALENDAR_DATE = "UNVERIFIED_CALENDAR_DATE"


CANDLE_POLARS_SCHEMA: pl.Schema = pl.Schema(
    {
        "instrument_id": pl.String(),
        "timeframe": pl.String(),
        "bar_open_time": pl.Datetime("us", "UTC"),
        "bar_close_time": pl.Datetime("us", "UTC"),
        "event_time": pl.Datetime("us", "UTC"),
        "availability_time": pl.Datetime("us", "UTC"),
        "availability_source": pl.String(),
        "ingestion_time": pl.Datetime("us", "UTC"),
        "timestamp_provenance": pl.String(),
        "open": pl.Int64(),
        "high": pl.Int64(),
        "low": pl.Int64(),
        "close": pl.Int64(),
        "volume": pl.Int64(),
        "source": pl.String(),
        "adjustment_status": pl.String(),
        "is_complete": pl.Boolean(),
        "schema_version": pl.String(),
        "quality_flags": pl.List(pl.String()),
    }
)

CANDLE_ARROW_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("instrument_id", pa.string(), nullable=False),
        pa.field("timeframe", pa.string(), nullable=False),
        pa.field("bar_open_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("bar_close_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("availability_time", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("availability_source", pa.string(), nullable=False),
        pa.field("ingestion_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("timestamp_provenance", pa.string(), nullable=False),
        pa.field("open", pa.int64(), nullable=False),
        pa.field("high", pa.int64(), nullable=False),
        pa.field("low", pa.int64(), nullable=False),
        pa.field("close", pa.int64(), nullable=False),
        pa.field("volume", pa.int64(), nullable=True),
        pa.field("source", pa.string(), nullable=False),
        pa.field("adjustment_status", pa.string(), nullable=False),
        pa.field("is_complete", pa.bool_(), nullable=False),
        pa.field("schema_version", pa.string(), nullable=False),
        pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
    ]
)


def decimal_to_scaled_int64(value: Decimal, *, rounding: str | None = None) -> int:
    """Convert a finite `Decimal` INR price to `Int64` scaled by 10,000 (1e-4 INR).

    Independent of ambient `decimal.getcontext().prec`. Never silently truncates precision
    beyond 4 decimal places: raises `PricePrecisionError` unless `rounding` is supplied.
    Raises `PriceOverflowError` if the scaled integer exceeds signed 64-bit bounds.
    """
    if not value.is_finite():
        raise PricePrecisionError("Price must be a finite Decimal.")

    with localcontext() as ctx:
        ctx.prec = _DECIMAL_WORK_PRECISION
        scaled = value * PRICE_SCALE
        if scaled != scaled.to_integral_value():
            if rounding is None:
                raise PricePrecisionError(
                    "Price has more than 4 decimal places; pass an explicit rounding mode."
                )
            quantized = value.quantize(Decimal("0.0001"), rounding=rounding)
            scaled_int = int(quantized * PRICE_SCALE)
        else:
            scaled_int = int(scaled)

    if scaled_int < INT64_MIN or scaled_int > INT64_MAX:
        raise PriceOverflowError("Scaled price exceeds signed Int64 storage range.")
    return scaled_int


def scaled_int64_to_decimal(value: int) -> Decimal:
    """Convert a `10,000`-scaled `Int64` price back to an exact `Decimal`."""
    if value < INT64_MIN or value > INT64_MAX:
        raise PriceOverflowError("Scaled price is outside signed Int64 range.")
    with localcontext() as ctx:
        ctx.prec = _DECIMAL_WORK_PRECISION
        return Decimal(value) / Decimal(PRICE_SCALE)


def encode_price_columns_to_int64(
    df: pl.DataFrame,
    columns: Sequence[str] = ("open", "high", "low", "close"),
    *,
    input_unit: PriceInputUnit,
    rounding: str | None = None,
) -> pl.DataFrame:
    """Validate and encode explicit-unit price columns into canonical `Int64 * 10_000`.

    Requires explicit `input_unit` (`RAW_INR` or `SCALED_1E4`) rather than inferring units
    from column dtype. Never silently truncates >4-decimal prices or wraps on overflow.
    """
    updates: list[pl.Series] = []
    for col in columns:
        if col not in df.columns:
            raise PricePrecisionError(f"Missing price column for encoding: {col}")
        dtype = df.schema[col]
        series = df[col]
        if series.null_count() > 0:
            raise PricePrecisionError(f"Null price encountered in column {col}.")

        if input_unit == PriceInputUnit.SCALED_1E4:
            if dtype not in (
                pl.Int8,
                pl.Int16,
                pl.Int32,
                pl.Int64,
                pl.UInt8,
                pl.UInt16,
                pl.UInt32,
                pl.UInt64,
            ):
                raise PricePrecisionError(
                    f"SCALED_1E4 input_unit requires integer dtype in column {col}, got {dtype}."
                )
            if dtype == pl.UInt64:
                max_val = series.max()
                if isinstance(max_val, int) and max_val > INT64_MAX:
                    raise PriceOverflowError(f"UInt64 value in column {col} overflows Int64.")
            if dtype != pl.Int64:
                updates.append(series.cast(pl.Int64).alias(col))
            continue

        # input_unit == PriceInputUnit.RAW_INR
        if dtype in (
            pl.Int8,
            pl.Int16,
            pl.Int32,
            pl.Int64,
            pl.UInt8,
            pl.UInt16,
            pl.UInt32,
            pl.UInt64,
        ):
            max_raw = series.max()
            min_raw = series.min()
            if isinstance(max_raw, int) and max_raw > INT64_MAX // PRICE_SCALE:
                raise PriceOverflowError(f"Raw integer price in {col} overflows scaled Int64.")
            if isinstance(min_raw, int) and min_raw < INT64_MIN // PRICE_SCALE:
                raise PriceOverflowError(f"Raw integer price in {col} underflows scaled Int64.")
            updates.append((series.cast(pl.Int64) * PRICE_SCALE).alias(col))
            continue

        if dtype in (pl.Float32, pl.Float64):
            if not bool(series.is_finite().all()):
                raise PricePrecisionError(f"Non-finite float price in column {col}.")
            encoded_vals = [
                decimal_to_scaled_int64(Decimal(str(val)), rounding=rounding)
                for val in series.to_list()
            ]
            updates.append(pl.Series(col, encoded_vals, dtype=pl.Int64))
            continue

        if dtype == pl.String or isinstance(dtype, pl.Decimal):
            try:
                encoded_vals = [
                    decimal_to_scaled_int64(
                        val if isinstance(val, Decimal) else Decimal(str(val).strip()),
                        rounding=rounding,
                    )
                    for val in series.to_list()
                ]
            except InvalidOperation as exc:
                raise PricePrecisionError(f"Invalid numeric price string in column {col}.") from exc
            updates.append(pl.Series(col, encoded_vals, dtype=pl.Int64))
            continue

        raise PricePrecisionError(f"Unsupported price dtype {dtype} in column {col}.")

    return df.with_columns(updates) if updates else df


def _require_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware UTC.")
    return dt.astimezone(UTC)


class CandleRecord(BaseModel):
    """Single-row Pydantic boundary contract for canonical OHLCV candles (fixtures/tests only)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=CANDLE_SCHEMA_VERSION, min_length=1)
    instrument_id: str = Field(min_length=1)
    timeframe: Timeframe
    bar_open_time: datetime
    bar_close_time: datetime
    event_time: datetime
    availability_time: datetime | None = Field(default=None)
    availability_source: AvailabilitySource
    ingestion_time: datetime
    timestamp_provenance: str = Field(min_length=1)
    open: Decimal = Field(gt=Decimal("0"))
    high: Decimal = Field(gt=Decimal("0"))
    low: Decimal = Field(gt=Decimal("0"))
    close: Decimal = Field(gt=Decimal("0"))
    volume: int | None = Field(default=None, ge=0)
    source: str = Field(min_length=1)
    adjustment_status: AdjustmentStatus = Field(default=AdjustmentStatus.RAW)
    is_complete: bool = Field(default=True)
    quality_flags: tuple[DataQualityFlag, ...] = Field(default=())

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_CANDLE_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported CandleRecord schema_version: {value!r}")
        return value

    @field_validator("instrument_id", "timestamp_provenance", "source")
    @classmethod
    def _validate_non_empty_strings(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Identifier/provenance fields must not be empty or whitespace.")
        return stripped

    @field_validator("bar_open_time", "bar_close_time", "event_time", "ingestion_time")
    @classmethod
    def _validate_required_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)

    @field_validator("availability_time")
    @classmethod
    def _validate_optional_utc(cls, value: datetime | None) -> datetime | None:
        return _require_utc(value) if value is not None else None

    @field_validator("open", "high", "low", "close")
    @classmethod
    def _validate_price_encoding(cls, value: Decimal) -> Decimal:
        decimal_to_scaled_int64(value)
        return value

    @model_validator(mode="after")
    def _validate_invariants(self) -> CandleRecord:
        if self.bar_close_time <= self.bar_open_time:
            raise ValueError("bar_close_time must be strictly after bar_open_time.")
        if self.event_time != self.bar_close_time:
            raise ValueError("Canonical candle event_time must equal bar_close_time.")

        if self.availability_source == AvailabilitySource.UNKNOWN:
            if self.availability_time is not None:
                raise ValueError("availability_time must be None when availability_source=UNKNOWN.")
        else:
            if self.availability_time is None:
                raise ValueError(
                    "availability_time is required for OBSERVED or ESTIMATED_RULE sources."
                )
            if self.availability_time < self.bar_close_time:
                raise ValueError("availability_time cannot precede bar_close_time.")

        if self.high < max(self.open, self.close) or self.high < self.low:
            raise ValueError("high must be >= open, close, and low.")
        if self.low > min(self.open, self.close):
            raise ValueError("low must be <= open, close, and high.")
        return self


def empty_candles_df() -> pl.DataFrame:
    """Return an empty Polars DataFrame adhering strictly to `CANDLE_POLARS_SCHEMA`."""
    return pl.DataFrame(schema=CANDLE_POLARS_SCHEMA)


def candles_to_polars(records: Sequence[CandleRecord]) -> pl.DataFrame:
    """Convert a small sequence of `CandleRecord` fixtures into a canonical Polars DataFrame."""
    if not records:
        return empty_candles_df()

    rows = [
        {
            "instrument_id": rec.instrument_id,
            "timeframe": rec.timeframe.value,
            "bar_open_time": rec.bar_open_time,
            "bar_close_time": rec.bar_close_time,
            "event_time": rec.event_time,
            "availability_time": rec.availability_time,
            "availability_source": rec.availability_source.value,
            "ingestion_time": rec.ingestion_time,
            "timestamp_provenance": rec.timestamp_provenance,
            "open": decimal_to_scaled_int64(rec.open),
            "high": decimal_to_scaled_int64(rec.high),
            "low": decimal_to_scaled_int64(rec.low),
            "close": decimal_to_scaled_int64(rec.close),
            "volume": rec.volume,
            "source": rec.source,
            "adjustment_status": rec.adjustment_status.value,
            "is_complete": rec.is_complete,
            "schema_version": rec.schema_version,
            "quality_flags": [flag.value for flag in rec.quality_flags],
        }
        for rec in records
    ]
    return pl.DataFrame(rows, schema=CANDLE_POLARS_SCHEMA)


def classify_candles_sessions(
    candles: pl.DataFrame, *, calendar: ExchangeCalendar | None
) -> tuple[SessionClassification, ...]:
    """Classify each row of `candles` against verified session windows without mutating input."""
    if candles.height == 0:
        return ()
    if calendar is None:
        return tuple(SessionClassification.UNKNOWN_SESSION for _ in range(candles.height))
    results: list[SessionClassification] = []
    for instrument, open_dt, close_dt in zip(
        candles["instrument_id"].to_list(),
        candles["bar_open_time"].to_list(),
        candles["bar_close_time"].to_list(),
        strict=True,
    ):
        results.append(calendar.classify_interval_utc(open_dt, close_dt, instrument_id=instrument))
    return tuple(results)


def filter_regular_session_candles(
    candles: pl.DataFrame, *, calendar: ExchangeCalendar
) -> pl.DataFrame:
    """Keep verified regular-session bars and exclude unverified/post-close candles cleanly."""
    if candles.height == 0:
        return candles
    flags_col = candles["quality_flags"].to_list()
    classifications = classify_candles_sessions(candles, calendar=calendar)
    keep_mask = [
        cls_val == SessionClassification.REGULAR_SESSION
        and DataQualityFlag.POST_CLOSE_SESSION.value not in row_flags
        and DataQualityFlag.UNKNOWN_SESSION_BAR.value not in row_flags
        and DataQualityFlag.UNRESOLVED_CLOSING_AUCTION.value not in row_flags
        for cls_val, row_flags in zip(classifications, flags_col, strict=True)
    ]
    return candles.filter(pl.Series("_keep_regular", keep_mask, dtype=pl.Boolean))
