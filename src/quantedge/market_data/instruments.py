"""Canonical versioned instrument domain contracts (equities, indices, and F&O extension points)."""

from __future__ import annotations

import itertools
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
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

SUPPORTED_INSTRUMENT_SCHEMA_VERSIONS = frozenset({"1.0.0", "1.1.0"})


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


class InstrumentTradingStatus(StrEnum):
    """Point-in-time listing/trading state separating temporary halt vs permanent exit."""

    ACTIVE = "ACTIVE"
    PRE_LISTING = "PRE_LISTING"
    TEMPORARILY_SUSPENDED = "TEMPORARILY_SUSPENDED"
    DELISTED = "DELISTED"
    MERGED_TERMINATED = "MERGED_TERMINATED"


class InstrumentLifecycleEventType(StrEnum):
    """Authoritative exchange lifecycle transitions for an instrument."""

    LISTING = "LISTING"
    SYMBOL_CHANGE = "SYMBOL_CHANGE"
    TEMPORARY_SUSPENSION = "TEMPORARY_SUSPENSION"
    RESUMPTION = "RESUMPTION"
    DELISTING = "DELISTING"
    MERGER_SUCCESSOR = "MERGER_SUCCESSOR"


def _lifecycle_trading_status(
    day: date,
    *,
    listing_date: date | None,
    delisting_date: date | None,
    events: Iterable[tuple[InstrumentLifecycleEventType, date | None]],
) -> InstrumentTradingStatus:
    if listing_date is not None and day < listing_date:
        return InstrumentTradingStatus.PRE_LISTING
    status = InstrumentTradingStatus.ACTIVE
    for event_type, end_date in events:
        if event_type == InstrumentLifecycleEventType.DELISTING:
            return InstrumentTradingStatus.DELISTED
        if event_type == InstrumentLifecycleEventType.MERGER_SUCCESSOR:
            return InstrumentTradingStatus.MERGED_TERMINATED
        if event_type == InstrumentLifecycleEventType.TEMPORARY_SUSPENSION:
            if end_date is None or day <= end_date:
                status = InstrumentTradingStatus.TEMPORARILY_SUSPENDED
        elif event_type == InstrumentLifecycleEventType.RESUMPTION:
            status = InstrumentTradingStatus.ACTIVE
    if delisting_date is not None and day > delisting_date:
        return InstrumentTradingStatus.DELISTED
    return status


class InstrumentLifecycleEvent(BaseModel):
    """Immutable point-in-time lifecycle event attached to an instrument identity."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    event_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    event_type: InstrumentLifecycleEventType
    effective_date: date
    end_date: date | None = Field(default=None)
    announcement_time_utc: datetime | None = Field(default=None)
    availability_time_utc: datetime | None = Field(default=None)
    availability_source: str = Field(default="UNKNOWN", min_length=1)
    ingestion_time_utc: datetime
    source_id: str = Field(default="synthetic_fixture", min_length=1)
    source_document: str | None = Field(default=None)
    previous_symbol: str | None = Field(default=None)
    new_symbol: str | None = Field(default=None)
    predecessor_instrument_id: str | None = Field(default=None)
    successor_instrument_id: str | None = Field(default=None)
    notes: str = Field(default="")

    @field_validator("schema_version")
    @classmethod
    def _validate_event_schema(cls, value: str) -> str:
        if value != "1.0.0":
            raise ValueError(f"Unsupported InstrumentLifecycleEvent schema_version: {value!r}")
        return value

    @field_validator("event_id", "instrument_id", "source_id")
    @classmethod
    def _strip_required_token(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Lifecycle event identifier fields must not be blank.")
        return stripped

    @field_validator("availability_source")
    @classmethod
    def _validate_avail_source(cls, value: str) -> str:
        normalized = value.strip().upper()
        if normalized not in {"OBSERVED", "ESTIMATED_RULE", "UNKNOWN"}:
            raise ValueError(f"Unsupported availability_source: {value!r}")
        return normalized

    @field_validator("announcement_time_utc", "availability_time_utc", "ingestion_time_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Lifecycle timestamps must be timezone-aware UTC.")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _validate_event_rules(self) -> InstrumentLifecycleEvent:
        if self.end_date is not None and self.end_date < self.effective_date:
            raise ValueError("end_date must be >= effective_date.")
        if self.availability_source == "UNKNOWN" and self.availability_time_utc is not None:
            raise ValueError("availability_time_utc must be None when availability_source=UNKNOWN.")
        if self.event_type == InstrumentLifecycleEventType.SYMBOL_CHANGE and (
            not self.previous_symbol
            or not self.new_symbol
            or self.previous_symbol == self.new_symbol
        ):
            raise ValueError(
                "SYMBOL_CHANGE requires distinct non-empty previous_symbol and new_symbol."
            )
        if self.event_type == InstrumentLifecycleEventType.MERGER_SUCCESSOR and (
            not self.successor_instrument_id or self.successor_instrument_id == self.instrument_id
        ):
            raise ValueError(
                "MERGER_SUCCESSOR requires a distinct successor_instrument_id; "
                "predecessor and successor histories remain separate."
            )
        return self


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
    lifecycle_events: tuple[InstrumentLifecycleEvent, ...] = Field(default=())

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

        ordered_events = tuple(
            sorted(self.lifecycle_events, key=lambda ev: (ev.effective_date, ev.event_id))
        )
        seen_event_ids: set[str] = set()
        for ev in ordered_events:
            if ev.instrument_id != self.instrument_id:
                raise ValueError(
                    f"Lifecycle event {ev.event_id!r} references {ev.instrument_id!r}, "
                    f"expected {self.instrument_id!r}."
                )
            if ev.event_id in seen_event_ids:
                raise ValueError(f"Duplicate lifecycle event_id: {ev.event_id!r}")
            seen_event_ids.add(ev.event_id)
            if (
                ev.event_type == InstrumentLifecycleEventType.LISTING
                and self.listing_date is not None
                and ev.effective_date != self.listing_date
            ):
                raise ValueError(
                    "LISTING lifecycle event effective_date must match Instrument.listing_date."
                )
            if (
                ev.event_type == InstrumentLifecycleEventType.DELISTING
                and self.delisting_date is not None
                and ev.effective_date != self.delisting_date
            ):
                raise ValueError(
                    "DELISTING lifecycle event effective_date must match Instrument.delisting_date."
                )
        object.__setattr__(self, "lifecycle_events", ordered_events)
        return self

    def trading_status_on(
        self,
        as_of: date,
        *,
        known_as_of_utc: datetime | None = None,
    ) -> InstrumentTradingStatus:
        """Return point-in-time listing/trading status distinguishing halt vs permanent exit."""
        if known_as_of_utc is not None:
            if known_as_of_utc.tzinfo is None or known_as_of_utc.utcoffset() is None:
                raise ValueError("known_as_of_utc must be timezone-aware UTC.")
            cutoff_utc = known_as_of_utc.astimezone(UTC)
            applicable_events = [
                ev
                for ev in self.lifecycle_events
                if ev.effective_date <= as_of
                and ev.availability_time_utc is not None
                and ev.availability_time_utc <= cutoff_utc
            ]
        else:
            applicable_events = [ev for ev in self.lifecycle_events if ev.effective_date <= as_of]

        return _lifecycle_trading_status(
            as_of,
            listing_date=self.listing_date,
            delisting_date=self.delisting_date,
            events=((ev.event_type, ev.end_date) for ev in applicable_events),
        )

    def is_active_on(self, as_of: date, *, known_as_of_utc: datetime | None = None) -> bool:
        """Return True if instrument is listed and not permanently delisted/merged on `as_of`."""
        status = self.trading_status_on(as_of, known_as_of_utc=known_as_of_utc)
        return status not in {
            InstrumentTradingStatus.PRE_LISTING,
            InstrumentTradingStatus.DELISTED,
            InstrumentTradingStatus.MERGED_TERMINATED,
        }

    def is_tradable_on(self, as_of: date) -> bool:
        """Return True if instrument is active, not suspended, and spec.is_tradable=True."""
        if self.trading_status_on(as_of) != InstrumentTradingStatus.ACTIVE:
            return False
        try:
            spec = self.specification_on(as_of)
        except InstrumentNotFoundError:
            return False
        return spec.is_tradable

    def specification_on(
        self, as_of: date, *, known_as_of_utc: datetime | None = None
    ) -> InstrumentSpecification:
        """Return the effective InstrumentSpecification on `as_of` or raise."""
        if not self.is_active_on(as_of, known_as_of_utc=known_as_of_utc):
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
