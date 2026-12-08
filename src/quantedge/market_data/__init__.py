"""Canonical market data domain contracts, instrument registry, sessions, and validation.

Dependency boundaries:
- Depends only on `core` (and vectorized data libraries Polars/PyArrow).
- Must NOT depend on external provider SDKs, storage engines, strategies, or brokers.
"""

from quantedge.market_data.aggregation import aggregate_1m_candles
from quantedge.market_data.candles import (
    CANDLE_ARROW_SCHEMA,
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    INT64_MAX,
    PRICE_SCALE,
    SUPPORTED_CANDLE_SCHEMA_VERSIONS,
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    DataQualityFlag,
    PriceInputUnit,
    candles_to_polars,
    decimal_to_scaled_int64,
    empty_candles_df,
    encode_price_columns_to_int64,
    scaled_int64_to_decimal,
)
from quantedge.market_data.exceptions import (
    AmbiguousInstrumentMappingError,
    InstrumentNotFoundError,
    MarketDataError,
    MarketDataValidationError,
    PriceOverflowError,
    PricePrecisionError,
    SessionError,
)
from quantedge.market_data.instruments import (
    SUPPORTED_INSTRUMENT_SCHEMA_VERSIONS,
    DerivativeMetadata,
    Exchange,
    ExerciseStyle,
    Instrument,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    OptionType,
    SettlementType,
)
from quantedge.market_data.registry import (
    SUPPORTED_REGISTRY_SCHEMA_VERSIONS,
    InstrumentRegistry,
)
from quantedge.market_data.sessions import (
    IST,
    ExchangeCalendar,
    SessionBucket,
    SessionSchedule,
    SessionType,
    Timeframe,
    TradingDayEntry,
)
from quantedge.market_data.validation import (
    ValidationIssue,
    ValidationReport,
    ValidationSeverity,
    partition_candles,
    validate_candles,
)

__all__ = [
    "CANDLE_ARROW_SCHEMA",
    "CANDLE_POLARS_SCHEMA",
    "CANDLE_SCHEMA_VERSION",
    "INT64_MAX",
    "IST",
    "PRICE_SCALE",
    "SUPPORTED_CANDLE_SCHEMA_VERSIONS",
    "SUPPORTED_INSTRUMENT_SCHEMA_VERSIONS",
    "SUPPORTED_REGISTRY_SCHEMA_VERSIONS",
    "AdjustmentStatus",
    "AmbiguousInstrumentMappingError",
    "AvailabilitySource",
    "CandleRecord",
    "DataQualityFlag",
    "DerivativeMetadata",
    "Exchange",
    "ExchangeCalendar",
    "ExerciseStyle",
    "Instrument",
    "InstrumentNotFoundError",
    "InstrumentRegistry",
    "InstrumentSpecification",
    "InstrumentType",
    "MarketDataError",
    "MarketDataValidationError",
    "MarketSegment",
    "OptionType",
    "PriceInputUnit",
    "PriceOverflowError",
    "PricePrecisionError",
    "SessionBucket",
    "SessionError",
    "SessionSchedule",
    "SessionType",
    "SettlementType",
    "Timeframe",
    "TradingDayEntry",
    "ValidationIssue",
    "ValidationReport",
    "ValidationSeverity",
    "aggregate_1m_candles",
    "candles_to_polars",
    "decimal_to_scaled_int64",
    "empty_candles_df",
    "encode_price_columns_to_int64",
    "partition_candles",
    "scaled_int64_to_decimal",
    "validate_candles",
]
