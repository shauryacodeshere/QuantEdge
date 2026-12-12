"""Provider-independent domain contracts and ports for historical market data ingestion."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable

import polars as pl
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.ingestion.exceptions import InvalidSymbolError
from quantedge.market_data import (
    Exchange,
    InstrumentNotFoundError,
    InstrumentRegistry,
    InstrumentType,
    Timeframe,
    ValidationReport,
)


class AuthStatus(StrEnum):
    """Normalized provider authentication state."""

    UNAUTHENTICATED = "UNAUTHENTICATED"
    AUTHENTICATED = "AUTHENTICATED"
    EXPIRED = "EXPIRED"
    INVALID = "INVALID"


class ResponseStatus(StrEnum):
    """Semantic classification of provider historical data query results."""

    OK = "OK"
    NO_DATA = "NO_DATA"
    UNAVAILABLE = "UNAVAILABLE"


class AdvertisedHistoryCoverage(BaseModel):
    """Provider-confirmed product depth, separate from per-instrument observations."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    exchange: Exchange | None = None
    timeframe: Timeframe
    earliest_date: date | None = None
    rolling_years: int | None = Field(default=None, ge=1)
    evidence_reference: str

    @model_validator(mode="after")
    def _validate_depth(self) -> AdvertisedHistoryCoverage:
        if (self.earliest_date is None) == (self.rolling_years is None):
            raise ValueError("Specify exactly one historical coverage boundary.")
        return self


class ProviderCapabilities(BaseModel):
    """Static and plan-scoped capabilities declared by a market data provider."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider_name: str = Field(min_length=1)
    supported_timeframes: frozenset[Timeframe]
    supported_instrument_types: frozenset[InstrumentType]
    max_intraday_days_per_request: int = Field(ge=1)
    max_daily_days_per_request: int = Field(ge=1)
    supports_index_volume: bool = Field(default=False)
    requires_daily_auth: bool = Field(default=True)
    advertised_history: tuple[AdvertisedHistoryCoverage, ...] = ()


class AuthenticationState(BaseModel):
    """Non-secret authentication status summary for a provider."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: str = Field(min_length=1)
    status: AuthStatus
    authenticated_at_utc: datetime | None = Field(default=None)
    expires_at_utc: datetime | None = Field(default=None)
    redirect_uri_configured: bool = Field(default=False)
    token_file_configured: bool = Field(default=False)
    detail: str = Field(default="")


class HistoricalCandleRequest(BaseModel):
    """Provider-independent historical OHLCV retrieval request."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    timeframe: Timeframe
    start_time_utc: datetime
    end_time_utc: datetime

    @field_validator("instrument_id")
    @classmethod
    def _strip_instrument_id(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("instrument_id must not be empty.")
        return stripped

    @field_validator("start_time_utc", "end_time_utc")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Request timestamps must be timezone-aware UTC.")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _validate_range(self) -> HistoricalCandleRequest:
        if self.end_time_utc <= self.start_time_utc:
            raise ValueError("end_time_utc must be strictly after start_time_utc.")
        return self


class RequestProvenance(BaseModel):
    """Auditable metadata describing how a provider response was requested and normalized."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: str = Field(min_length=1)
    plan: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    requested_at_utc: datetime
    received_at_utc: datetime
    range_from_utc: datetime
    range_to_utc: datetime
    provider_symbol: str = Field(min_length=1)
    raw_record_count: int = Field(ge=0)
    http_status: int = Field(ge=100, le=599)
    http_attempts: int = Field(default=1, ge=1)
    timestamp_convention: str = Field(min_length=1)
    notes: tuple[str, ...] = Field(default=())


@dataclass(frozen=True)
class HistoricalCandleResponse:
    """Normalized historical candle batch accompanied by provenance and validation status."""

    candles: pl.DataFrame
    status: ResponseStatus
    provenance: RequestProvenance
    validation_report: ValidationReport
    sanitized_raw_payload: Mapping[str, Any] | None = None


@runtime_checkable
class ProviderSymbolResolver(Protocol):
    """Port resolving internal `instrument_id` values to provider-specific symbols."""

    def resolve_provider_symbol(self, instrument_id: str, *, as_of: date) -> str:
        """Return the provider symbol for `instrument_id` on `as_of` or raise."""

    def resolve_provider_symbol_for_range(
        self,
        instrument_id: str,
        *,
        start_date: date,
        end_date: date,
    ) -> str:
        """Return the single unambiguous provider symbol over `[start_date, end_date]`."""


class RegistrySymbolResolver:
    """`ProviderSymbolResolver` backed by QuantEdge's point-in-time `InstrumentRegistry`."""

    def __init__(self, registry: InstrumentRegistry, *, provider_name: str) -> None:
        self._registry = registry
        self._provider_name = provider_name.strip().lower()

    def resolve_provider_symbol(self, instrument_id: str, *, as_of: date) -> str:
        """Resolve `instrument_id` to `self._provider_name` symbol active on `as_of`."""
        try:
            spec = self._registry.get_specification(instrument_id, as_of=as_of)
        except InstrumentNotFoundError as exc:
            raise InvalidSymbolError(
                f"Cannot resolve active instrument {instrument_id!r} on {as_of.isoformat()}."
            ) from exc

        symbol = spec.provider_symbols.get(self._provider_name)
        if not symbol:
            raise InvalidSymbolError(
                f"Instrument {instrument_id!r} has no {self._provider_name!r} mapping "
                f"on {as_of.isoformat()}."
            )
        return symbol

    def resolve_provider_symbol_for_range(
        self,
        instrument_id: str,
        *,
        start_date: date,
        end_date: date,
    ) -> str:
        """Resolve a single unambiguous provider symbol across `[start_date, end_date]`."""
        if end_date < start_date:
            raise InvalidSymbolError(
                f"Invalid symbol resolution range: end_date ({end_date.isoformat()}) "
                f"< start_date ({start_date.isoformat()})."
            )
        try:
            instrument = self._registry.get(instrument_id)
        except InstrumentNotFoundError as exc:
            raise InvalidSymbolError(
                f"Cannot resolve active instrument {instrument_id!r} across "
                f"[{start_date.isoformat()}, {end_date.isoformat()}]."
            ) from exc

        segments: list[tuple[str, date, date]] = []
        cursor = start_date
        while cursor <= end_date:
            try:
                spec = instrument.specification_on(cursor)
            except InstrumentNotFoundError as exc:
                raise InvalidSymbolError(
                    f"Instrument {instrument_id!r} is inactive or lacks a specification on "
                    f"{cursor.isoformat()} within "
                    f"[{start_date.isoformat()}, {end_date.isoformat()}]. "
                    "Split the request to active specification bounds."
                ) from exc

            symbol = spec.provider_symbols.get(self._provider_name)
            if not symbol:
                raise InvalidSymbolError(
                    f"Instrument {instrument_id!r} has no {self._provider_name!r} mapping "
                    f"on {cursor.isoformat()}."
                )

            seg_end = end_date
            if spec.spec_effective_to is not None:
                seg_end = min(seg_end, spec.spec_effective_to)
            if instrument.delisting_date is not None:
                seg_end = min(seg_end, instrument.delisting_date)
            segments.append((symbol, cursor, seg_end))
            cursor = seg_end + timedelta(days=1)

        distinct_symbols = {sym for sym, _, _ in segments}
        if len(distinct_symbols) > 1:
            windows_desc = ", ".join(
                f"{sym} ({s.isoformat()}..{e.isoformat()})" for sym, s, e in segments
            )
            raise InvalidSymbolError(
                f"Instrument {instrument_id!r} crosses {self._provider_name!r} symbol mapping "
                f"boundaries across [{start_date.isoformat()}, {end_date.isoformat()}]: "
                f"{windows_desc}. Split the request at each mapping boundary."
            )
        return segments[0][0]


@runtime_checkable
class HistoricalDataProvider(Protocol):
    """Port for read-only historical OHLCV data providers."""

    @property
    def capabilities(self) -> ProviderCapabilities:
        """Return static/plan-scoped provider capabilities."""

    def auth_state(self) -> AuthenticationState:
        """Return current non-secret authentication state without making network calls."""

    def fetch_historical_candles(
        self, request: HistoricalCandleRequest
    ) -> HistoricalCandleResponse:
        """Fetch, normalize, and validate historical candles for `request`."""
