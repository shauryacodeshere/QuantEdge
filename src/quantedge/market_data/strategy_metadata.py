"""Point-in-time instrument evidence available to historical strategy callbacks."""

from datetime import date, datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict

from quantedge.market_data.exceptions import InstrumentNotFoundError
from quantedge.market_data.instruments import (
    Exchange,
    Instrument,
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
    InstrumentSpecification,
    InstrumentTradingStatus,
    InstrumentType,
    MarketSegment,
    SettlementType,
    _lifecycle_trading_status,
)
from quantedge.market_data.sessions import IST


class StrategyLifecycleObservation(BaseModel):
    """Observed lifecycle evidence without storage timestamps or source revisions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    instrument_id: str
    event_type: InstrumentLifecycleEventType
    effective_date: date
    end_date: date | None
    announcement_time_utc: AwareDatetime | None
    availability_time_utc: AwareDatetime
    previous_symbol: str | None
    new_symbol: str | None
    predecessor_instrument_id: str | None
    successor_instrument_id: str | None


class StrategyInstrumentMetadata(BaseModel):
    """A decision-scoped projection, with one effective, sanitized specification."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: AwareDatetime
    instrument_id: str
    instrument_type: InstrumentType
    exchange: Exchange
    segment: MarketSegment
    currency: str
    settlement_type: SettlementType
    symbol: str
    listing_date: date | None
    delisting_date: date | None
    specifications: tuple[InstrumentSpecification]
    lifecycle_events: tuple[StrategyLifecycleObservation, ...]

    def trading_status_on(
        self, as_of: date, *, known_as_of_utc: datetime | None = None
    ) -> InstrumentTradingStatus:
        if known_as_of_utc is not None and known_as_of_utc != self.as_of_utc:
            raise ValueError("Metadata status requires the projection's decision cutoff.")
        return _lifecycle_trading_status(
            as_of,
            listing_date=self.listing_date,
            delisting_date=self.delisting_date,
            events=(
                (event.event_type, event.end_date)
                for event in self.lifecycle_events
                if event.effective_date <= as_of
            ),
        )

    def is_tradable_on(self, as_of: date) -> bool:
        return (
            as_of <= self.as_of_utc.astimezone(IST).date()
            and self.trading_status_on(as_of) == InstrumentTradingStatus.ACTIVE
            and any(spec.covers(as_of) and spec.is_tradable for spec in self.specifications)
        )

    def specification_on(
        self, as_of: date, *, known_as_of_utc: datetime | None = None
    ) -> InstrumentSpecification:
        status = self.trading_status_on(as_of, known_as_of_utc=known_as_of_utc)
        if status not in {
            InstrumentTradingStatus.PRE_LISTING,
            InstrumentTradingStatus.DELISTED,
            InstrumentTradingStatus.MERGED_TERMINATED,
        }:
            for spec in self.specifications:
                if spec.covers(as_of) and as_of <= self.as_of_utc.astimezone(IST).date():
                    return spec
        raise InstrumentNotFoundError(f"No visible specification for {self.instrument_id}.")

    def symbol_on(self, as_of: date) -> str:
        return self.specification_on(as_of).symbol or self.symbol


def _latest_dated_event(
    events: tuple[StrategyLifecycleObservation, ...], kind: InstrumentLifecycleEventType
) -> StrategyLifecycleObservation | None:
    revisions = tuple(event for event in events if event.event_type == kind)
    if not revisions:
        return None
    latest_at = max(event.availability_time_utc for event in revisions)
    latest = tuple(event for event in revisions if event.availability_time_utc == latest_at)
    return latest[0] if len({event.effective_date for event in latest}) == 1 else None


def _known_symbol(events: tuple[StrategyLifecycleObservation, ...], day: date) -> str | None:
    changes = tuple(
        event for event in events if event.event_type == InstrumentLifecycleEventType.SYMBOL_CHANGE
    )
    past = tuple(event for event in changes if event.effective_date <= day)
    if past:
        effective = max(event.effective_date for event in past)
        selected = tuple(event for event in past if event.effective_date == effective)
    elif changes:
        effective = min(event.effective_date for event in changes)
        selected = tuple(event for event in changes if event.effective_date == effective)
    else:
        return None
    latest = max(event.availability_time_utc for event in selected)
    names = {
        event.new_symbol if past else event.previous_symbol
        for event in selected
        if event.availability_time_utc == latest
    }
    return names.pop() if len(names) == 1 else None


def project_strategy_instrument(
    instrument: Instrument, at: datetime
) -> StrategyInstrumentMetadata | None:
    """Expose observed events and the effective specification at the decision cutoff."""
    if at.utcoffset() is None:
        raise ValueError("Instrument metadata requires an aware decision cutoff.")
    day = at.astimezone(IST).date()
    spec = next((row for row in instrument.specifications if row.covers(day)), None)
    if spec is None:
        return None
    events = tuple(
        StrategyLifecycleObservation(
            **event.model_dump(
                exclude={
                    "schema_version",
                    "availability_source",
                    "ingestion_time_utc",
                    "source_id",
                    "source_document",
                    "notes",
                }
            )
        )
        for event in instrument.lifecycle_events
        if _is_observed(event, at)
    )
    listing = _latest_dated_event(events, InstrumentLifecycleEventType.LISTING)
    delisting = _latest_dated_event(events, InstrumentLifecycleEventType.DELISTING)
    visible = tuple(
        event
        for event in events
        if event.event_type
        not in (InstrumentLifecycleEventType.LISTING, InstrumentLifecycleEventType.DELISTING)
        or event in (listing, delisting)
    )
    symbol = _known_symbol(visible, day)
    # Specification dates have no publication timestamps. Only the currently effective
    # record is compatible with this view. Its sunset and provider aliases are withheld.
    current = InstrumentSpecification.model_validate(
        spec.model_dump(exclude={"spec_effective_to", "symbol", "provider_symbols"})
        | {"symbol": symbol}
    )
    return StrategyInstrumentMetadata(
        as_of_utc=at,
        instrument_id=instrument.instrument_id,
        instrument_type=instrument.instrument_type,
        exchange=instrument.exchange,
        segment=instrument.segment,
        currency=instrument.currency,
        settlement_type=instrument.settlement_type,
        symbol=symbol or instrument.instrument_id,
        listing_date=None if listing is None else listing.effective_date,
        delisting_date=None if delisting is None else delisting.effective_date,
        specifications=(current,),
        lifecycle_events=visible,
    )


def _is_observed(event: InstrumentLifecycleEvent, at: datetime) -> bool:
    available = event.availability_time_utc
    return (
        event.availability_source == "OBSERVED"
        and available is not None
        and available <= at
        and (event.announcement_time_utc is None or event.announcement_time_utc <= available)
    )
