"""Canonical versioned instrument domain contracts (equities, indices, and F&O extension points)."""

from __future__ import annotations

import itertools
from collections.abc import Mapping
from datetime import date
from decimal import Decimal
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Any

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    field_validator,
    model_validator,
)

from quantedge.market_data.exceptions import InstrumentNotFoundError

SUPPORTED_INSTRUMENT_SCHEMA_VERSIONS = frozenset({"1.0.0"})


class InstrumentType(StrEnum):
    """Supported asset classes across cash and derivatives markets."""

    EQUITY = "EQUITY"
    INDEX = "INDEX"
    FUTURE = "FUTURE"
    OPTION = "OPTION"


class Exchange(StrEnum):
    """Supported Indian exchange identifiers."""

    NSE = "NSE"
    BSE = "BSE"


class MarketSegment(StrEnum):
    """Exchange market segment."""

    CM = "CM"
    FO = "FO"
    INDEX = "INDEX"


class OptionType(StrEnum):
    """Option contract right."""

    CALL = "CALL"
    PUT = "PUT"


class ExerciseStyle(StrEnum):
    """Option exercise style."""

    EUROPEAN = "EUROPEAN"
    AMERICAN = "AMERICAN"


class SettlementType(StrEnum):
    """Contract settlement mechanism."""

    CASH = "CASH"
    PHYSICAL = "PHYSICAL"
    NONE = "NONE"


def _freeze_provider_symbols(value: Any) -> MappingProxyType[str, str]:
    if isinstance(value, MappingProxyType):
        mapping: Mapping[Any, Any] = value
    elif isinstance(value, Mapping):
        mapping = value
    else:
        raise ValueError("provider_symbols must be a mapping of provider -> symbol.")

    cleaned: dict[str, str] = {}
    for provider, symbol in mapping.items():
        if not isinstance(provider, str) or not isinstance(symbol, str):
            raise ValueError("Provider name and symbol mapping must be strings.")
        p = provider.strip().lower()
        s = symbol.strip()
        if not p or not s:
            raise ValueError("Provider name and symbol mapping must be non-empty.")
        if p in cleaned and cleaned[p] != s:
            raise ValueError(f"Duplicate normalized provider key {p!r} with conflicting symbols.")
        cleaned[p] = s
    return MappingProxyType(dict(sorted(cleaned.items())))


ProviderSymbolMap = Annotated[
    MappingProxyType[str, str],
    BeforeValidator(_freeze_provider_symbols),
    PlainSerializer(lambda v: dict(v), return_type=dict[str, str]),
]


class DerivativeMetadata(BaseModel):
    """Architectural extension point for future NSE F&O metadata (unused in Phase 1A)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    series_type: str | None = Field(default=None, min_length=1)
    margin_category: str | None = Field(default=None, min_length=1)


class InstrumentSpecification(BaseModel):
    """Time-versioned contract spec capturing symbol, lot, tick, and mapping changes."""

    model_config = ConfigDict(frozen=True, extra="forbid", arbitrary_types_allowed=True)

    schema_version: str = Field(default="1.0.0", min_length=1)
    spec_effective_from: date
    spec_effective_to: date | None = Field(default=None)
    symbol: str | None = Field(default=None)
    lot_size: int = Field(ge=1)
    contract_multiplier: Decimal = Field(default=Decimal("1"), gt=Decimal("0"))
    tick_size: Decimal = Field(gt=Decimal("0"))
    is_tradable: bool
    provider_symbols: ProviderSymbolMap = Field(default_factory=lambda: MappingProxyType({}))

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_INSTRUMENT_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported InstrumentSpecification schema_version: {value!r}")
        return value

    @field_validator("symbol")
    @classmethod
    def _validate_optional_symbol(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("Specification symbol override must be non-empty when provided.")
        return stripped

    @field_validator("contract_multiplier", "tick_size")
    @classmethod
    def _ensure_finite_decimal(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("Decimal specification fields must be finite.")
        return value

    @model_validator(mode="after")
    def _validate_dates(self) -> InstrumentSpecification:
        if self.spec_effective_to is not None and self.spec_effective_to < self.spec_effective_from:
            raise ValueError("spec_effective_to must be >= spec_effective_from.")
        return self

    def covers(self, as_of: date) -> bool:
        """Return True if this specification is effective on `as_of`."""
        if as_of < self.spec_effective_from:
            return False
        return not (self.spec_effective_to is not None and as_of > self.spec_effective_to)


class Instrument(BaseModel):
    """Canonical provider-independent instrument contract."""

    model_config = ConfigDict(frozen=True, extra="forbid", arbitrary_types_allowed=True)

    schema_version: str = Field(default="1.0.0", min_length=1)
    instrument_id: str = Field(min_length=1)
    instrument_type: InstrumentType
    exchange: Exchange
    segment: MarketSegment
    symbol: str = Field(min_length=1)
    currency: str = Field(default="INR", min_length=3, max_length=3)
    isin: str | None = Field(default=None, min_length=12, max_length=12)
    underlying_id: str | None = Field(default=None, min_length=1)
    listing_date: date | None = Field(default=None)
    delisting_date: date | None = Field(default=None)
    expiry_date: date | None = Field(default=None)
    strike_price: Decimal | None = Field(default=None)
    option_type: OptionType | None = Field(default=None)
    exercise_style: ExerciseStyle | None = Field(default=None)
    settlement_type: SettlementType = Field(default=SettlementType.PHYSICAL)
    derivative_metadata: DerivativeMetadata | None = Field(default=None)
    specifications: tuple[InstrumentSpecification, ...] = Field(min_length=1)

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_INSTRUMENT_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported Instrument schema_version: {value!r}")
        return value

    @field_validator("instrument_id", "symbol")
    @classmethod
    def _validate_non_empty_identifier(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Identifier fields must not be empty or whitespace.")
        return stripped

    @field_validator("underlying_id", "isin")
    @classmethod
    def _validate_optional_identifier(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("Optional identifier fields must not be whitespace.")
        return stripped

    @field_validator("currency")
    @classmethod
    def _validate_currency(cls, value: str) -> str:
        normalized = value.strip().upper()
        if len(normalized) != 3 or not normalized.isalpha():
            raise ValueError("currency must be a 3-letter ISO-4217 code.")
        return normalized

    @field_validator("strike_price")
    @classmethod
    def _validate_strike(cls, value: Decimal | None) -> Decimal | None:
        if value is not None and (not value.is_finite() or value <= Decimal("0")):
            raise ValueError("strike_price must be a finite positive Decimal.")
        return value

    @model_validator(mode="after")
    def _validate_invariants(self) -> Instrument:
        if (
            self.listing_date is not None
            and self.delisting_date is not None
            and self.delisting_date < self.listing_date
        ):
            raise ValueError("delisting_date must be >= listing_date.")

        if self.instrument_type == InstrumentType.INDEX:
            if any(spec.is_tradable for spec in self.specifications):
                raise ValueError("INDEX instruments must have is_tradable=False in all specs.")
            if self.settlement_type != SettlementType.NONE:
                raise ValueError("INDEX instruments must use settlement_type=NONE.")
            if self.expiry_date is not None or self.strike_price is not None or self.option_type:
                raise ValueError("INDEX instruments cannot carry derivative expiry/strike fields.")
        elif self.instrument_type == InstrumentType.EQUITY:
            if self.expiry_date is not None or self.strike_price is not None or self.option_type:
                raise ValueError("EQUITY instruments cannot carry derivative expiry/strike fields.")
        elif self.instrument_type == InstrumentType.FUTURE:
            if self.expiry_date is None or self.underlying_id is None:
                raise ValueError("FUTURE instruments require expiry_date and underlying_id.")
            if self.strike_price is not None or self.option_type is not None:
                raise ValueError("FUTURE instruments cannot carry strike_price or option_type.")
        elif self.instrument_type == InstrumentType.OPTION and (
            self.expiry_date is None
            or self.underlying_id is None
            or self.strike_price is None
            or self.option_type is None
        ):
            raise ValueError(
                "OPTION instruments require expiry_date, underlying_id, strike_price, option_type."
            )

        # Ensure specifications are sorted chronologically and non-overlapping.
        ordered = tuple(sorted(self.specifications, key=lambda s: s.spec_effective_from))
        for prev, curr in itertools.pairwise(ordered):
            if prev.spec_effective_to is None or prev.spec_effective_to >= curr.spec_effective_from:
                raise ValueError(
                    "Instrument specifications must not overlap across effective date ranges."
                )
        object.__setattr__(self, "specifications", ordered)
        return self

    def is_active_on(self, as_of: date) -> bool:
        """Return True if instrument is within known listing/delisting bounds on `as_of`."""
        if self.listing_date is not None and as_of < self.listing_date:
            return False
        return not (self.delisting_date is not None and as_of > self.delisting_date)

    def specification_on(self, as_of: date) -> InstrumentSpecification:
        """Return the effective InstrumentSpecification on `as_of` or raise."""
        if not self.is_active_on(as_of):
            raise InstrumentNotFoundError(
                f"Instrument {self.instrument_id} is not active on {as_of.isoformat()}."
            )
        for spec in self.specifications:
            if spec.covers(as_of):
                return spec
        raise InstrumentNotFoundError(
            f"No specification found for {self.instrument_id} on {as_of.isoformat()}."
        )

    def symbol_on(self, as_of: date) -> str:
        """Return the effective exchange trading symbol on `as_of`."""
        spec = self.specification_on(as_of)
        return spec.symbol if spec.symbol is not None else self.symbol

    def effective_symbol_windows(self) -> tuple[tuple[str, date, date | None], ...]:
        """Return `(symbol, effective_from, effective_to)` clipped to listing/delisting dates."""
        windows: list[tuple[str, date, date | None]] = []
        for spec in self.specifications:
            start = (
                max(spec.spec_effective_from, self.listing_date)
                if self.listing_date is not None
                else spec.spec_effective_from
            )
            if spec.spec_effective_to is not None and self.delisting_date is not None:
                end: date | None = min(spec.spec_effective_to, self.delisting_date)
            else:
                end = spec.spec_effective_to or self.delisting_date
            if end is not None and end < start:
                continue
            windows.append((spec.symbol if spec.symbol is not None else self.symbol, start, end))
        return tuple(windows)
