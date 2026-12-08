"""Domain exceptions for canonical market data contracts, registry, and validation."""

from quantedge.core.exceptions import QuantEdgeError


class MarketDataError(QuantEdgeError):
    """Base exception for market_data domain failures."""


class InstrumentNotFoundError(MarketDataError):
    """Raised when an instrument ID, symbol, or mapping cannot be resolved."""


class AmbiguousInstrumentMappingError(MarketDataError):
    """Raised when multiple instruments or conflicting specs match a query."""


class PricePrecisionError(MarketDataError):
    """Raised when a price exceeds supported decimal precision without explicit rounding."""


class PriceOverflowError(MarketDataError):
    """Raised when a scaled price exceeds Int64 or Decimal storage bounds."""


class SessionError(MarketDataError):
    """Raised when a trading date or session schedule is missing or invalid."""


class MarketDataValidationError(MarketDataError):
    """Raised when market data fails hard contract or batch validation checks."""
