"""Typed exception hierarchy for provider-independent market data ingestion."""

from __future__ import annotations

from quantedge.core.exceptions import QuantEdgeError


class IngestionError(QuantEdgeError):
    """Base exception for market data provider ingestion failures."""


class ProviderAuthenticationError(IngestionError):
    """Raised when provider credentials, auth codes, or tokens are missing/invalid/expired."""


class ProviderPermissionError(IngestionError):
    """Raised when plan tier or app permissions disallow the requested endpoint/scope."""


class ProviderRateLimitError(IngestionError):
    """Raised when provider or local client rate limits are exhausted."""

    def __init__(self, message: str, *, retry_after_s: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_s = retry_after_s


class ProviderNetworkError(IngestionError):
    """Raised on transient network timeouts or transport errors."""


class ProviderResponseError(IngestionError):
    """Raised when a provider returns malformed JSON or an unexpected error payload."""


class InvalidSymbolError(IngestionError):
    """Raised when an instrument or provider symbol mapping cannot be resolved or is invalid."""


class InvalidHistoryRequestError(IngestionError):
    """Raised when a historical data request violates range, timeframe, or parameter constraints."""


class DataUnavailableError(IngestionError):
    """Raised when historical data is explicitly unavailable for the requested scope."""
