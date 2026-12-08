"""Session-aware exchange calendar and timeframe utilities (`Asia/Kolkata` -> UTC)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.market_data.exceptions import SessionError

IST = ZoneInfo("Asia/Kolkata")


class Timeframe(StrEnum):
    """Canonical candle resolutions."""

    M1 = "1m"
    M5 = "5m"
    M15 = "15m"
    M30 = "30m"
    M60 = "60m"
    D1 = "1d"

    @property
    def minutes(self) -> int | None:
        """Return bar duration in minutes for intraday timeframes, or None for daily."""
        mapping = {
            Timeframe.M1: 1,
            Timeframe.M5: 5,
            Timeframe.M15: 15,
            Timeframe.M30: 30,
            Timeframe.M60: 60,
            Timeframe.D1: None,
        }
        return mapping[self]

    @classmethod
    def parse(cls, raw: str) -> Timeframe:
        """Parse canonical timeframe string or accepted alias (`1h` -> `60m`)."""
        normalized = raw.strip().lower()
        if normalized == "1h":
            return cls.M60
        return cls(normalized)


class SessionType(StrEnum):
    """Exchange trading session classification."""

    REGULAR = "regular"
    SPECIAL = "special"
    HOLIDAY = "holiday"


class SessionSchedule(BaseModel):
    """Configurable exchange-local trading session definition."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    session_name: str = Field(default="NSE_REGULAR", min_length=1)
    local_open: time = Field(default=time(9, 15))
    local_close: time = Field(default=time(15, 30))
    timezone: str = Field(default="Asia/Kolkata")
    session_type: SessionType = Field(default=SessionType.REGULAR)

    @model_validator(mode="after")
    def _validate_bounds(self) -> SessionSchedule:
        if self.local_close <= self.local_open:
            raise ValueError("local_close must be strictly after local_open.")
        ZoneInfo(self.timezone)
        return self

    def bounds_utc(self, trading_date: date) -> tuple[datetime, datetime]:
        """Return `(session_open_utc, session_close_utc)` for `trading_date`."""
        tz = ZoneInfo(self.timezone)
        open_local = datetime.combine(trading_date, self.local_open, tzinfo=tz)
        close_local = datetime.combine(trading_date, self.local_close, tzinfo=tz)
        return open_local.astimezone(UTC), close_local.astimezone(UTC)

    def duration_minutes(self, trading_date: date) -> int:
        """Return exact session duration in integer minutes."""
        open_utc, close_utc = self.bounds_utc(trading_date)
        return int((close_utc - open_utc).total_seconds() // 60)


class TradingDayEntry(BaseModel):
    """Explicit exchange calendar record for one calendar date."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trading_date: date
    is_trading_day: bool
    session: SessionSchedule | None = Field(default=None)
    note: str = Field(default="")

    @model_validator(mode="after")
    def _validate_session_presence(self) -> TradingDayEntry:
        if self.is_trading_day and self.session is None:
            raise ValueError("A trading day must specify an explicit SessionSchedule.")
        if not self.is_trading_day and self.session is not None:
            raise ValueError("A non-trading day cannot attach an active SessionSchedule.")
        return self


@dataclass(frozen=True)
class SessionBucket:
    """Single session-aligned aggregation bucket in canonical UTC."""

    trading_date: date
    bucket_index: int
    bar_open_utc: datetime
    bar_close_utc: datetime
    expected_1m_count: int
    is_partial_tail: bool


class ExchangeCalendar:
    """Explicit exchange calendar separating verified trading days from assumptions.

    Never assumes weekdays are trading days; every queried date must be present in
    verified calendar records.
    """

    def __init__(self, entries: Iterable[TradingDayEntry]) -> None:
        self._entries: dict[date, TradingDayEntry] = {}
        for entry in entries:
            if entry.trading_date in self._entries:
                raise SessionError(
                    f"Duplicate calendar entry for date {entry.trading_date.isoformat()}."
                )
            self._entries[entry.trading_date] = entry

    @classmethod
    def from_entries(cls, entries: Iterable[TradingDayEntry]) -> ExchangeCalendar:
        """Build an ExchangeCalendar from explicit TradingDayEntry fixtures."""
        return cls(entries=entries)

    def is_verified_date(self, trading_date: date) -> bool:
        """Return True if `trading_date` has an explicit calendar record."""
        return trading_date in self._entries

    def get_entry(self, trading_date: date) -> TradingDayEntry:
        """Return TradingDayEntry or raise SessionError for unverified dates."""
        entry = self._entries.get(trading_date)
        if entry is None:
            raise SessionError(
                f"Unverified exchange calendar date: {trading_date.isoformat()}. "
                "Weekdays are never assumed to be trading days."
            )
        return entry

    def is_trading_day(self, trading_date: date) -> bool:
        """Return True if `trading_date` is a verified trading day."""
        return self.get_entry(trading_date).is_trading_day

    def get_session(self, trading_date: date) -> SessionSchedule:
        """Return the active SessionSchedule for a verified trading day."""
        entry = self.get_entry(trading_date)
        if not entry.is_trading_day or entry.session is None:
            raise SessionError(f"{trading_date.isoformat()} is not an active trading day.")
        return entry.session

    def session_bounds_utc(self, trading_date: date) -> tuple[datetime, datetime]:
        """Return `(session_open_utc, session_close_utc)` for a verified trading day."""
        return self.get_session(trading_date).bounds_utc(trading_date)

    def expected_1m_bars(self, trading_date: date) -> int:
        """Return expected 1-minute candle count for `trading_date`."""
        return self.get_session(trading_date).duration_minutes(trading_date)

    def expected_buckets(
        self, trading_date: date, timeframe: Timeframe
    ) -> tuple[SessionBucket, ...]:
        """Partition `trading_date` into session-aligned canonical buckets for `timeframe`.

        If session length is not evenly divisible by the target timeframe (e.g. `60m` in
        `09:15-15:30 IST`, where the final window is `15:15-15:30 IST`), the final bucket is
        explicitly marked `is_partial_tail=True` rather than merging across sessions.
        """
        open_utc, close_utc = self.session_bounds_utc(trading_date)
        total_minutes = int((close_utc - open_utc).total_seconds() // 60)

        if timeframe == Timeframe.D1:
            return (
                SessionBucket(
                    trading_date=trading_date,
                    bucket_index=0,
                    bar_open_utc=open_utc,
                    bar_close_utc=close_utc,
                    expected_1m_count=total_minutes,
                    is_partial_tail=False,
                ),
            )

        tf_minutes = timeframe.minutes
        if tf_minutes is None:
            raise SessionError(f"Expected intraday timeframe, got {timeframe.value}")
        buckets: list[SessionBucket] = []
        cursor = open_utc
        idx = 0
        while cursor < close_utc:
            step_end = min(cursor + timedelta(minutes=tf_minutes), close_utc)
            actual_minutes = int((step_end - cursor).total_seconds() // 60)
            buckets.append(
                SessionBucket(
                    trading_date=trading_date,
                    bucket_index=idx,
                    bar_open_utc=cursor,
                    bar_close_utc=step_end,
                    expected_1m_count=actual_minutes,
                    is_partial_tail=actual_minutes < tf_minutes,
                )
            )
            cursor = step_end
            idx += 1
        return tuple(buckets)

    def verified_trading_dates(self) -> tuple[date, ...]:
        """Return sorted tuple of all verified active trading dates."""
        return tuple(sorted(d for d, entry in self._entries.items() if entry.is_trading_day))
