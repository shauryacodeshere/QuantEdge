"""FYERS historical candle adapter normalizing responses into canonical QuantEdge schemas."""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import StrEnum
from zoneinfo import ZoneInfo

import polars as pl

from quantedge.core.config import FyersPlan
from quantedge.ingestion.contracts import (
    AdvertisedHistoryCoverage,
    AuthenticationState,
    HistoricalCandleRequest,
    HistoricalCandleResponse,
    HistoricalDataProvider,
    ProviderCapabilities,
    ProviderSymbolResolver,
    RegistrySymbolResolver,
    RequestProvenance,
    ResponseStatus,
)
from quantedge.ingestion.exceptions import (
    InvalidHistoryRequestError,
    ProviderResponseError,
)
from quantedge.ingestion.fyers_auth import FyersAuthService
from quantedge.ingestion.fyers_client import FyersRestClient
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    AdjustmentStatus,
    AvailabilitySource,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    InstrumentRegistry,
    InstrumentType,
    PriceOverflowError,
    PricePrecisionError,
    SessionClassification,
    SessionSchedule,
    Timeframe,
    decimal_to_scaled_int64,
    empty_candles_df,
    validate_candles,
)
from quantedge.market_data.candles import PROVIDER_ADJUSTED_CANDLE_SCHEMA_VERSION
from quantedge.reference_data.governance import FYERS_WRITTEN_REFERENCE

_IST = ZoneInfo("Asia/Kolkata")


class FyersTimestampConvention(StrEnum):
    """Configurable interpretation of FYERS candle epoch timestamps pending Phase 1B.2 probe."""

    BAR_OPEN_EPOCH_UTC = "fyers_epoch_bar_open_utc"
    BAR_CLOSE_EPOCH_UTC = "fyers_epoch_bar_close_utc"


_RESOLUTION_MAP: dict[Timeframe, str] = {
    Timeframe.M1: "1",
    Timeframe.D1: "1D",
}


def fyers_advertised_history(plan: FyersPlan) -> tuple[AdvertisedHistoryCoverage, ...]:
    evidence = {"evidence_reference": FYERS_WRITTEN_REFERENCE}
    if plan == FyersPlan.STANDARD:
        return (
            AdvertisedHistoryCoverage(timeframe=Timeframe.M1, rolling_years=1, **evidence),
            AdvertisedHistoryCoverage(timeframe=Timeframe.D1, rolling_years=5, **evidence),
        )
    return tuple(
        AdvertisedHistoryCoverage(exchange=exchange, timeframe=tf, earliest_date=first, **evidence)
        for exchange, tf, first in (
            (Exchange.NSE, Timeframe.M1, date(2017, 12, 4)),
            (Exchange.NSE, Timeframe.D1, date(1998, 1, 1)),
            (Exchange.BSE, Timeframe.M1, date(2019, 5, 28)),
            (Exchange.BSE, Timeframe.D1, date(2019, 5, 28)),
        )
    )


class FyersHistoricalDataProvider(HistoricalDataProvider):
    """Provider-independent `HistoricalDataProvider` implementation for FYERS v3."""

    def __init__(
        self,
        *,
        client: FyersRestClient,
        auth_service: FyersAuthService,
        registry: InstrumentRegistry,
        plan: FyersPlan = FyersPlan.STANDARD,
        symbol_resolver: ProviderSymbolResolver | None = None,
        calendar: ExchangeCalendar | None = None,
        max_intraday_days: int = 100,
        max_daily_days: int = 366,
        timestamp_convention: FyersTimestampConvention = (
            FyersTimestampConvention.BAR_OPEN_EPOCH_UTC
        ),
        assume_estimated_availability: bool = True,
        allow_unverified_daily_fallback: bool = False,
    ) -> None:
        self._client = client
        self._auth = auth_service
        self._registry = registry
        self._plan = plan
        self._resolver = symbol_resolver or RegistrySymbolResolver(registry, provider_name="fyers")
        self._calendar = calendar
        self._max_intraday_days = max_intraday_days
        self._max_daily_days = max_daily_days
        self._timestamp_convention = timestamp_convention
        self._assume_estimated_availability = assume_estimated_availability
        self._allow_unverified_daily_fallback = allow_unverified_daily_fallback

    @property
    def client_max_retries(self) -> int:
        """Return underlying REST client `max_retries` for retry-budget enforcement."""
        return self._client.max_retries

    @property
    def uses_real_network_transport(self) -> bool:
        """Return True when underlying client uses real network HTTP transport."""
        return self._client.uses_real_network_transport

    @property
    def capabilities(self) -> ProviderCapabilities:
        """Return FYERS historical capabilities for the configured plan."""
        return ProviderCapabilities(
            provider_name="fyers",
            supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
            supported_instrument_types=frozenset({InstrumentType.EQUITY, InstrumentType.INDEX}),
            max_intraday_days_per_request=self._max_intraday_days,
            max_daily_days_per_request=self._max_daily_days,
            supports_index_volume=False,
            requires_daily_auth=True,
            advertised_history=fyers_advertised_history(self._plan),
        )

    def auth_state(self) -> AuthenticationState:
        """Return current non-secret FYERS authentication state."""
        return self._auth.auth_state()

    def _validate_request(self, request: HistoricalCandleRequest) -> tuple[InstrumentType, str]:
        if request.timeframe not in self.capabilities.supported_timeframes:
            raise InvalidHistoryRequestError(
                f"FYERS adapter Phase 1B.1 supports 1m and 1d only, got {request.timeframe.value}."
            )

        instrument = self._registry.get(request.instrument_id)
        if instrument.instrument_type not in self.capabilities.supported_instrument_types:
            raise InvalidHistoryRequestError(
                f"FYERS adapter Phase 1B.1 supports EQUITY and INDEX only, "
                f"got {instrument.instrument_type.value}."
            )

        span_days = (request.end_time_utc - request.start_time_utc).total_seconds() / 86_400.0
        max_days = (
            self._max_intraday_days if request.timeframe == Timeframe.M1 else self._max_daily_days
        )
        if span_days > max_days:
            raise InvalidHistoryRequestError(
                f"Requested span ({span_days:.2f} days) exceeds FYERS {request.timeframe.value} "
                f"limit of {max_days} days per request."
            )

        provider_symbol = self._resolver.resolve_provider_symbol_for_range(
            request.instrument_id,
            start_date=request.start_time_utc.date(),
            end_date=request.end_time_utc.date(),
        )
        return instrument.instrument_type, provider_symbol

    def _convert_bar_times(
        self, epoch_val: Decimal, timeframe: Timeframe, instrument_id: str, *, equity: bool
    ) -> tuple[datetime, datetime, str, list[str]]:
        if epoch_val != epoch_val.to_integral_value() or epoch_val < 0:
            raise ProviderResponseError(f"Invalid FYERS epoch timestamp: {epoch_val}")
        ts_utc = datetime.fromtimestamp(int(epoch_val), tz=UTC)
        extra_flags: list[str] = []
        if timeframe == Timeframe.D1:
            # Empirically verified (Phase 1B.2): FYERS 1D epochs represent 00:00:00 UTC on
            # the trading date. Authoritative ExchangeCalendar coverage is required by default.
            trading_date = ts_utc.astimezone(_IST).date()
            if self._calendar is not None and self._calendar.is_verified_date(trading_date):
                entry = self._calendar.get_entry(trading_date)
                if not entry.is_trading_day or entry.session is None:
                    raise ProviderResponseError(
                        "FYERS returned 1d candle for verified closed date "
                        f"{trading_date.isoformat()}."
                    )
                open_utc, close_utc = entry.session.bounds_utc(trading_date)
                if entry.session.session_type.value != "regular":
                    extra_flags.append(DataQualityFlag.SPECIAL_SESSION_BAR.value)
                return (
                    open_utc,
                    close_utc,
                    "fyers:1d:midnight_utc_to_calendar_session",
                    extra_flags,
                )

            if not self._allow_unverified_daily_fallback:
                raise InvalidHistoryRequestError(
                    "Authoritative ExchangeCalendar coverage missing for "
                    f"{trading_date.isoformat()}; daily session fallback is blocked unless "
                    "allow_unverified_daily_fallback=True."
                )
            open_utc, close_utc = SessionSchedule().bounds_utc(trading_date)
            extra_flags.append(DataQualityFlag.UNVERIFIED_CALENDAR_DATE.value)
            return open_utc, close_utc, "fyers:1d:unverified_default_nse_fallback", extra_flags

        bar_span = timedelta(minutes=1)
        provenance = f"fyers:{timeframe.value}:{self._timestamp_convention.value}"
        if self._timestamp_convention == FyersTimestampConvention.BAR_OPEN_EPOCH_UTC:
            bar_open_utc, bar_close_utc = ts_utc, ts_utc + bar_span
        else:
            bar_open_utc, bar_close_utc = ts_utc - bar_span, ts_utc

        local_open = bar_open_utc.astimezone(_IST).time()
        auction_candidate = equity and time(15, 30) <= local_open < time(15, 40)
        cls_tag = SessionClassification.UNKNOWN_SESSION
        if self._calendar is not None:
            cls_tag = self._calendar.classify_interval_utc(
                bar_open_utc, bar_close_utc, instrument_id=instrument_id
            )
            if cls_tag == SessionClassification.POST_CLOSE:
                extra_flags.append(DataQualityFlag.POST_CLOSE_SESSION.value)
            elif cls_tag == SessionClassification.SPECIAL_SESSION:
                extra_flags.append(DataQualityFlag.SPECIAL_SESSION_BAR.value)
            elif cls_tag == SessionClassification.UNKNOWN_SESSION:
                extra_flags.append(DataQualityFlag.UNKNOWN_SESSION_BAR.value)
        if cls_tag == SessionClassification.CLOSING_AUCTION and equity:
            extra_flags.extend(
                (
                    DataQualityFlag.POST_CLOSE_SESSION.value,
                    DataQualityFlag.CLOSING_AUCTION_SESSION.value,
                )
            )
        elif auction_candidate and cls_tag != SessionClassification.REGULAR_SESSION:
            extra_flags.append(DataQualityFlag.UNRESOLVED_CLOSING_AUCTION.value)
        return bar_open_utc, bar_close_utc, provenance, extra_flags

    def fetch_historical_candles(
        self, request: HistoricalCandleRequest
    ) -> HistoricalCandleResponse:
        """Fetch, normalize, and validate historical candles for `request`."""
        inst_type, provider_symbol = self._validate_request(request)
        resolution = _RESOLUTION_MAP[request.timeframe]

        raw_resp = self._client.fetch_history(
            symbol=provider_symbol,
            resolution=resolution,
            range_from_epoch=int(request.start_time_utc.timestamp()),
            range_to_epoch=int(request.end_time_utc.timestamp()),
        )

        adjustment = (
            AdjustmentStatus.PROVIDER_ADJUSTED
            if inst_type == InstrumentType.EQUITY
            else AdjustmentStatus.UNVERIFIED
        )
        notes: list[str] = [
            f"timestamp_convention={self._timestamp_convention.value}",
            f"adjustment_status={adjustment.value}",
        ]

        if raw_resp.status == ResponseStatus.NO_DATA or not raw_resp.candles:
            empty_df = empty_candles_df()
            report = validate_candles(empty_df, registry=self._registry, calendar=self._calendar)
            provenance = RequestProvenance(
                provider="fyers",
                plan=self._plan.value,
                request_id=raw_resp.request_id,
                requested_at_utc=raw_resp.requested_at_utc,
                received_at_utc=raw_resp.received_at_utc,
                range_from_utc=request.start_time_utc,
                range_to_utc=request.end_time_utc,
                provider_symbol=provider_symbol,
                raw_record_count=0,
                http_status=raw_resp.http_status,
                http_attempts=raw_resp.attempts_used,
                timestamp_convention=self._timestamp_convention.value,
                notes=(*notes, "provider_returned_no_data"),
            )
            return HistoricalCandleResponse(
                candles=empty_df,
                status=ResponseStatus.NO_DATA,
                provenance=provenance,
                validation_report=report,
                sanitized_raw_payload=raw_resp.sanitized_payload,
            )

        is_index = inst_type == InstrumentType.INDEX
        normalized_rows: list[dict[str, object]] = []

        for row in raw_resp.candles:
            epoch_dec, open_dec, high_dec, low_dec, close_dec, vol_dec = row[:6]
            bar_open_utc, bar_close_utc, provenance_tag, session_flags = self._convert_bar_times(
                epoch_dec, request.timeframe, request.instrument_id, equity=not is_index
            )

            try:
                open_scaled = decimal_to_scaled_int64(open_dec)
                high_scaled = decimal_to_scaled_int64(high_dec)
                low_scaled = decimal_to_scaled_int64(low_dec)
                close_scaled = decimal_to_scaled_int64(close_dec)
            except (PricePrecisionError, PriceOverflowError) as exc:
                raise ProviderResponseError(
                    f"FYERS candle price encoding error for {provider_symbol}: {exc}"
                ) from exc

            flags: list[str] = list(session_flags)
            if is_index:
                # Indices do not have meaningful traded share volume; never invent volume.
                volume_val: int | None = None
                flags.append(DataQualityFlag.NULL_VOLUME.value)
            else:
                if vol_dec != vol_dec.to_integral_value():
                    raise ProviderResponseError("Non-integer volume in FYERS equity candle.")
                volume_val = int(vol_dec)

            if self._assume_estimated_availability:
                avail_time: datetime | None = bar_close_utc
                avail_source = AvailabilitySource.ESTIMATED_RULE.value
            else:
                avail_time = None
                avail_source = AvailabilitySource.UNKNOWN.value
                flags.append(DataQualityFlag.MISSING_AVAILABILITY_TIME.value)

            normalized_rows.append(
                {
                    "instrument_id": request.instrument_id,
                    "timeframe": request.timeframe.value,
                    "bar_open_time": bar_open_utc,
                    "bar_close_time": bar_close_utc,
                    "event_time": bar_close_utc,
                    "availability_time": avail_time,
                    "availability_source": avail_source,
                    "ingestion_time": raw_resp.received_at_utc,
                    "timestamp_provenance": provenance_tag,
                    "open": open_scaled,
                    "high": high_scaled,
                    "low": low_scaled,
                    "close": close_scaled,
                    "volume": volume_val,
                    "source": "fyers",
                    "adjustment_status": adjustment.value,
                    "is_complete": True,
                    "schema_version": PROVIDER_ADJUSTED_CANDLE_SCHEMA_VERSION
                    if not is_index
                    else CANDLE_SCHEMA_VERSION,
                    "quality_flags": sorted(flags),
                }
            )

        df = pl.DataFrame(normalized_rows, schema=CANDLE_POLARS_SCHEMA)
        report = validate_candles(df, registry=self._registry, calendar=self._calendar)
        provenance = RequestProvenance(
            provider="fyers",
            plan=self._plan.value,
            request_id=raw_resp.request_id,
            requested_at_utc=raw_resp.requested_at_utc,
            received_at_utc=raw_resp.received_at_utc,
            range_from_utc=request.start_time_utc,
            range_to_utc=request.end_time_utc,
            provider_symbol=provider_symbol,
            raw_record_count=len(raw_resp.candles),
            http_status=raw_resp.http_status,
            http_attempts=raw_resp.attempts_used,
            timestamp_convention=self._timestamp_convention.value,
            notes=tuple(notes),
        )
        return HistoricalCandleResponse(
            candles=df,
            status=ResponseStatus.OK,
            provenance=provenance,
            validation_report=report,
            sanitized_raw_payload=raw_resp.sanitized_payload,
        )
