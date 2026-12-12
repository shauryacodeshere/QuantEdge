"""Session-aware exchange calendar and timeframe utilities (`Asia/Kolkata` -> UTC)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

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
    EXCEPTIONAL_CLOSURE = "exceptional_closure"


class CalendarDayStatus(StrEnum):
    """Explicit distinction between verified closed/trading dates and missing coverage."""

    VERIFIED_TRADING = "VERIFIED_TRADING"
    KNOWN_CLOSED_WEEKEND = "KNOWN_CLOSED_WEEKEND"
    KNOWN_CLOSED_HOLIDAY = "KNOWN_CLOSED_HOLIDAY"
    KNOWN_CLOSED_EXCEPTIONAL = "KNOWN_CLOSED_EXCEPTIONAL"
    MISSING_CALENDAR_COVERAGE = "MISSING_CALENDAR_COVERAGE"


class SessionClassification(StrEnum):
    """Session-aware candle classification preserving empirical post-close findings."""

    REGULAR_SESSION = "REGULAR_SESSION"
    SPECIAL_SESSION = "SPECIAL_SESSION"
    CLOSING_AUCTION = "CLOSING_AUCTION"
    POST_CLOSE = "POST_CLOSE"
    UNKNOWN_SESSION = "UNKNOWN_SESSION"


_ALLOWED_AVAILABILITY_SOURCES = frozenset({"OBSERVED", "ESTIMATED_RULE", "UNKNOWN"})


def _ensure_utc_optional(value: datetime | None, field_name: str) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware (UTC).")
    return value.astimezone(UTC)


class ExchangeSessionSegment(BaseModel):
    """One contiguous continuous-trading segment inside an exchange trading day."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    segment_id: str = Field(default="primary", min_length=1)
    open_ist: time
    close_ist: time
    segment_type: str = Field(default="CONTINUOUS", min_length=1)

    @model_validator(mode="after")
    def _validate_order(self) -> ExchangeSessionSegment:
        if self.close_ist <= self.open_ist:
            raise ValueError("ExchangeSessionSegment.close_ist must be strictly after open_ist.")
        return self

    def bounds_utc(
        self, trading_date: date, timezone: str = "Asia/Kolkata"
    ) -> tuple[datetime, datetime]:
        """Return UTC bounds for this segment on `trading_date`."""
        tz = ZoneInfo(timezone)
        open_local = datetime.combine(trading_date, self.open_ist, tzinfo=tz)
        close_local = datetime.combine(trading_date, self.close_ist, tzinfo=tz)
        return open_local.astimezone(UTC), close_local.astimezone(UTC)


class SessionSchedule(BaseModel):
    """Configurable exchange-local trading session definition (single or multi-segment)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    session_name: str = Field(default="NSE_REGULAR", min_length=1)
    local_open: time = Field(default=time(9, 15))
    local_close: time = Field(default=time(15, 30))
    timezone: str = Field(default="Asia/Kolkata")
    session_type: SessionType = Field(default=SessionType.REGULAR)
    segments: tuple[ExchangeSessionSegment, ...] = Field(default=())

    @model_validator(mode="before")
    @classmethod
    def _sync_bounds_from_segments(cls, data: Any) -> Any:
        if isinstance(data, dict):
            segs = data.get("segments")
            if segs:
                parsed = [
                    s
                    if isinstance(s, ExchangeSessionSegment)
                    else ExchangeSessionSegment.model_validate(s)
                    for s in segs
                ]
                ordered = sorted(parsed, key=lambda item: (item.open_ist, item.close_ist))
                updated = dict(data)
                updated.setdefault("local_open", ordered[0].open_ist)
                updated.setdefault("local_close", ordered[-1].close_ist)
                updated["segments"] = tuple(ordered)
                return updated
        return data

    @model_validator(mode="after")
    def _validate_bounds(self) -> SessionSchedule:
        if self.local_close <= self.local_open:
            raise ValueError("local_close must be strictly after local_open.")
        ZoneInfo(self.timezone)
        if self.segments:
            ordered = tuple(sorted(self.segments, key=lambda seg: (seg.open_ist, seg.close_ist)))
            for idx in range(len(ordered) - 1):
                if ordered[idx].close_ist > ordered[idx + 1].open_ist:
                    raise ValueError("Session segments must not overlap.")
            if ordered[0].open_ist < self.local_open or ordered[-1].close_ist > self.local_close:
                raise ValueError("All session segments must fall within [local_open, local_close].")
            object.__setattr__(self, "segments", ordered)
        return self

    def resolved_segments(self) -> tuple[ExchangeSessionSegment, ...]:
        """Return ordered segments or single primary segment from `[local_open, local_close]`."""
        if self.segments:
            return self.segments
        return (
            ExchangeSessionSegment(
                segment_id="primary",
                open_ist=self.local_open,
                close_ist=self.local_close,
            ),
        )

    def bounds_utc(self, trading_date: date) -> tuple[datetime, datetime]:
        """Return outer `(session_open_utc, session_close_utc)` for `trading_date`."""
        tz = ZoneInfo(self.timezone)
        open_local = datetime.combine(trading_date, self.local_open, tzinfo=tz)
        close_local = datetime.combine(trading_date, self.local_close, tzinfo=tz)
        return open_local.astimezone(UTC), close_local.astimezone(UTC)

    def segment_bounds_utc(self, trading_date: date) -> tuple[tuple[datetime, datetime], ...]:
        """Return UTC bounds for every active continuous segment on `trading_date`."""
        return tuple(
            seg.bounds_utc(trading_date, self.timezone) for seg in self.resolved_segments()
        )

    def duration_minutes(self, trading_date: date) -> int:
        """Return exact active trading duration across all segments in integer minutes."""
        total = 0
        for open_utc, close_utc in self.segment_bounds_utc(trading_date):
            total += int((close_utc - open_utc).total_seconds() // 60)
        return total


class TradingDayEntry(BaseModel):
    """Explicit exchange calendar record for one calendar date with provenance and revision."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trading_date: date
    is_trading_day: bool
    session: SessionSchedule | None = Field(default=None)
    closing_auction: ExchangeSessionSegment | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    closing_auction_eligible_instruments: tuple[str, ...] = Field(
        default=(), exclude_if=lambda v: not v
    )
    note: str = Field(default="")
    day_status: CalendarDayStatus | None = Field(default=None)
    source_id: str = Field(default="synthetic_fixture", min_length=1)
    source_document: str | None = Field(default=None)
    revision: int = Field(default=1, ge=1)
    effective_time_utc: datetime | None = Field(default=None)
    announcement_time_utc: datetime | None = Field(default=None)
    availability_time_utc: datetime | None = Field(default=None)
    availability_source: str = Field(default="UNKNOWN", min_length=1)
    ingestion_time_utc: datetime | None = Field(default=None)

    @field_validator(
        "effective_time_utc",
        "announcement_time_utc",
        "availability_time_utc",
        "ingestion_time_utc",
    )
    @classmethod
    def _validate_utc_dt(cls, value: datetime | None, info: object) -> datetime | None:
        return _ensure_utc_optional(value, str(getattr(info, "field_name", "timestamp")))

    @field_validator("availability_source")
    @classmethod
    def _validate_avail_source(cls, value: str) -> str:
        normalized = value.strip().upper()
        if normalized not in _ALLOWED_AVAILABILITY_SOURCES:
            raise ValueError(f"Unsupported availability_source: {value!r}")
        return normalized

    @model_validator(mode="after")
    def _validate_session_presence(self) -> TradingDayEntry:
        if self.is_trading_day and self.session is None:
            raise ValueError("A trading day must specify an explicit SessionSchedule.")
        if not self.is_trading_day and self.session is not None:
            raise ValueError("A non-trading day cannot attach an active SessionSchedule.")
        if self.availability_source == "UNKNOWN" and self.availability_time_utc is not None:
            raise ValueError(
                "availability_time_utc must be None when availability_source is UNKNOWN."
            )

        if self.closing_auction is not None and (
            self.session is None
            or self.closing_auction.open_ist < self.session.local_close
            or not self.source_document
            or self.availability_source != "OBSERVED"
            or self.availability_time_utc is None
        ):
            raise ValueError("Closing auction requires observed, documented post-session evidence.")
        if self.closing_auction is None and self.closing_auction_eligible_instruments:
            raise ValueError("Closing auction eligibility requires a session window.")

        inferred_status = self.day_status
        if inferred_status is None:
            if self.is_trading_day:
                inferred_status = CalendarDayStatus.VERIFIED_TRADING
            elif self.trading_date.weekday() >= 5 or "weekend" in self.note.lower():
                inferred_status = CalendarDayStatus.KNOWN_CLOSED_WEEKEND
            else:
                inferred_status = CalendarDayStatus.KNOWN_CLOSED_HOLIDAY
        else:
            if self.is_trading_day and inferred_status != CalendarDayStatus.VERIFIED_TRADING:
                raise ValueError("Trading day must use day_status=VERIFIED_TRADING.")
            if not self.is_trading_day and inferred_status in {
                CalendarDayStatus.VERIFIED_TRADING,
                CalendarDayStatus.MISSING_CALENDAR_COVERAGE,
            }:
                raise ValueError("Closed calendar entry must use a KNOWN_CLOSED_* status.")
        object.__setattr__(self, "day_status", inferred_status)
        return self


class CalendarCoverageStatus(BaseModel):
    """Explicit lookup result distinguishing verified closed dates from missing coverage."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trading_date: date
    status: CalendarDayStatus
    is_verified: bool
    is_trading_day: bool
    entry: TradingDayEntry | None = None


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
        self._revisions: dict[date, list[TradingDayEntry]] = {}
        for entry in entries:
            if entry.trading_date in self._entries:
                raise SessionError(
                    f"Duplicate calendar entry for date {entry.trading_date.isoformat()}."
                )
            self._entries[entry.trading_date] = entry
            self._revisions[entry.trading_date] = [entry]

    @classmethod
    def from_entries(cls, entries: Iterable[TradingDayEntry]) -> ExchangeCalendar:
        """Build an ExchangeCalendar from explicit TradingDayEntry fixtures."""
        return cls(entries=entries)

    @classmethod
    def from_revision_log(cls, entries: Iterable[TradingDayEntry]) -> ExchangeCalendar:
        """Build a calendar retaining revision history; rejects duplicate `(date, revision)`."""
        cal = cls(entries=())
        seen_revs: set[tuple[date, int]] = set()
        for entry in sorted(entries, key=lambda item: (item.trading_date, item.revision)):
            key = (entry.trading_date, entry.revision)
            if key in seen_revs:
                raise SessionError(
                    f"Duplicate calendar revision {entry.revision} for "
                    f"{entry.trading_date.isoformat()}."
                )
            seen_revs.add(key)
            cal._revisions.setdefault(entry.trading_date, []).append(entry)
            cal._entries[entry.trading_date] = entry
        return cal

    def revisions_for(self, trading_date: date) -> tuple[TradingDayEntry, ...]:
        """Return ordered historical calendar revisions recorded for `trading_date`."""
        return tuple(self._revisions.get(trading_date, ()))

    def describe_date_as_of(
        self,
        trading_date: date,
        *,
        known_as_of_utc: datetime | None = None,
    ) -> CalendarCoverageStatus:
        """Resolve calendar status for `trading_date` without future revision leakage."""
        if known_as_of_utc is None:
            return self.describe_date(trading_date)
        if known_as_of_utc.tzinfo is None or known_as_of_utc.utcoffset() is None:
            raise SessionError("known_as_of_utc must be timezone-aware UTC.")
        cutoff_utc = known_as_of_utc.astimezone(UTC)
        eligible = [
            rev
            for rev in self._revisions.get(trading_date, [])
            if rev.availability_time_utc is not None and rev.availability_time_utc <= cutoff_utc
        ]
        if not eligible:
            return CalendarCoverageStatus(
                trading_date=trading_date,
                status=CalendarDayStatus.MISSING_CALENDAR_COVERAGE,
                is_verified=False,
                is_trading_day=False,
                entry=None,
            )
        chosen = sorted(eligible, key=lambda item: item.revision)[-1]
        if chosen.day_status is None:  # pragma: no cover - ensured by validator
            raise SessionError(f"Calendar entry for {trading_date.isoformat()} lacks day_status.")
        return CalendarCoverageStatus(
            trading_date=trading_date,
            status=chosen.day_status,
            is_verified=True,
            is_trading_day=chosen.is_trading_day,
            entry=chosen,
        )

    def calendar_as_of(self, known_as_of_utc: datetime) -> ExchangeCalendar:
        """Build a point-in-time `ExchangeCalendar` containing revisions <= `known_as_of_utc`."""
        if known_as_of_utc.tzinfo is None or known_as_of_utc.utcoffset() is None:
            raise SessionError("known_as_of_utc must be timezone-aware UTC.")
        entries: list[TradingDayEntry] = []
        for trading_date in sorted(self._revisions):
            status = self.describe_date_as_of(trading_date, known_as_of_utc=known_as_of_utc)
            if status.entry is not None:
                entries.append(status.entry)
        return ExchangeCalendar.from_entries(entries)

    def describe_date(self, trading_date: date) -> CalendarCoverageStatus:
        """Distinguish verified trading/closed dates from missing calendar coverage."""
        entry = self._entries.get(trading_date)
        if entry is None:
            return CalendarCoverageStatus(
                trading_date=trading_date,
                status=CalendarDayStatus.MISSING_CALENDAR_COVERAGE,
                is_verified=False,
                is_trading_day=False,
                entry=None,
            )
        if entry.day_status is None:  # pragma: no cover - ensured by TradingDayEntry validator
            raise SessionError(f"Calendar entry for {trading_date.isoformat()} lacks day_status.")
        return CalendarCoverageStatus(
            trading_date=trading_date,
            status=entry.day_status,
            is_verified=True,
            is_trading_day=entry.is_trading_day,
            entry=entry,
        )

    def has_full_coverage(self, start_date: date, end_date: date) -> tuple[bool, tuple[date, ...]]:
        """Check whether every calendar date in inclusive `[start_date, end_date]` is verified."""
        if end_date < start_date:
            raise SessionError("end_date must be >= start_date.")
        missing: list[date] = []
        cursor = start_date
        while cursor <= end_date:
            if cursor not in self._entries:
                missing.append(cursor)
            cursor += timedelta(days=1)
        return (len(missing) == 0, tuple(missing))

    def classify_interval_utc(
        self,
        bar_open_utc: datetime,
        bar_close_utc: datetime,
        *,
        post_close_grace_minutes: int = 15,
        instrument_id: str | None = None,
    ) -> SessionClassification:
        """Classify a UTC bar interval against verified exchange session rules."""
        if bar_open_utc.tzinfo is None or bar_close_utc.tzinfo is None:
            raise SessionError("bar_open_utc and bar_close_utc must be timezone-aware UTC.")
        open_utc = bar_open_utc.astimezone(UTC)
        close_utc = bar_close_utc.astimezone(UTC)
        trading_date = open_utc.astimezone(IST).date()
        entry = self._entries.get(trading_date)
        if entry is None or not entry.is_trading_day or entry.session is None:
            return SessionClassification.UNKNOWN_SESSION

        for seg_open, seg_close in entry.session.segment_bounds_utc(trading_date):
            if open_utc >= seg_open and close_utc <= seg_close:
                if entry.session.session_type == SessionType.REGULAR:
                    return SessionClassification.REGULAR_SESSION
                return SessionClassification.SPECIAL_SESSION

        if entry.closing_auction and instrument_id in entry.closing_auction_eligible_instruments:
            auction_open, auction_close = entry.closing_auction.bounds_utc(
                trading_date, entry.session.timezone
            )
            if auction_open <= open_utc < close_utc <= auction_close:
                return SessionClassification.CLOSING_AUCTION

        _, outer_close_utc = entry.session.bounds_utc(trading_date)
        post_close_limit = outer_close_utc + timedelta(minutes=post_close_grace_minutes)
        if open_utc >= outer_close_utc and close_utc <= post_close_limit:
            return SessionClassification.POST_CLOSE
        return SessionClassification.UNKNOWN_SESSION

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
        idx = 0
        for seg_open, seg_close in self.get_session(trading_date).segment_bounds_utc(trading_date):
            cursor = seg_open
            while cursor < seg_close:
                step_end = min(cursor + timedelta(minutes=tf_minutes), seg_close)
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
