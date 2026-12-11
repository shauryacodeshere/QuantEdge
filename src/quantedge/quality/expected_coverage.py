"""Deterministic session- and lifecycle-aware expected market-data coverage calculator."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from quantedge.market_data.instruments import Instrument, InstrumentTradingStatus
from quantedge.market_data.registry import InstrumentRegistry
from quantedge.market_data.sessions import (
    CalendarDayStatus,
    ExchangeCalendar,
    Timeframe,
)
from quantedge.quality.contracts import (
    ExpectedCoverageSummary,
    ExpectedSessionExpectation,
    IntervalClassification,
)
from quantedge.quality.exceptions import QualityConfigurationError


def _expected_bars_for_trading_day(
    *,
    calendar: ExchangeCalendar,
    trading_date: date,
    timeframe: Timeframe,
    as_of_utc: datetime,
    calendar_as_of_utc: datetime | None,
) -> tuple[int, bool, int, bool, datetime | None, datetime | None]:
    """Compute completed expected bucket count for a verified trading day clipped at `as_of_utc`."""
    status = calendar.describe_date_as_of(trading_date, known_as_of_utc=calendar_as_of_utc)
    entry = status.entry
    if entry is None or not entry.is_trading_day or entry.session is None:
        return 0, False, 0, False, None, None

    open_utc, close_utc = entry.session.bounds_utc(trading_date)
    # Use verified entry segments directly rather than unversioned latest lookup.
    segment_bounds = entry.session.segment_bounds_utc(trading_date)
    segment_count = len(segment_bounds)
    regular_minutes = 375
    is_shortened = (
        entry.session.duration_minutes(trading_date) < regular_minutes
        or entry.session.session_type.value != "regular"
    )

    if timeframe == Timeframe.D1:
        if close_utc <= as_of_utc:
            return 1, is_shortened, segment_count, False, open_utc, close_utc
        return 0, is_shortened, segment_count, open_utc < as_of_utc, open_utc, close_utc

    tf_minutes = timeframe.minutes
    if tf_minutes is None:  # pragma: no cover - D1 handled above
        raise QualityConfigurationError(f"Unsupported timeframe: {timeframe!r}")

    expected_count = 0
    for seg_open, seg_close in segment_bounds:
        cursor = seg_open
        while cursor < seg_close:
            step_end = min(cursor + timedelta(minutes=tf_minutes), seg_close)
            if step_end <= as_of_utc:
                expected_count += 1
            cursor = step_end

    clipped = open_utc < as_of_utc < close_utc
    return expected_count, is_shortened, segment_count, clipped, open_utc, close_utc


def compute_expected_coverage(
    *,
    instrument: Instrument,
    calendar: ExchangeCalendar,
    timeframe: Timeframe,
    start_date: date,
    end_date: date,
    as_of_utc: datetime | None = None,
    calendar_as_of_utc: datetime | None = None,
    lifecycle_as_of_utc: datetime | None = None,
    reference_snapshot_id: str | None = None,
) -> ExpectedCoverageSummary:
    """Compute exact expected candle counts without assuming unverified weekdays trade."""
    if end_date < start_date:
        raise QualityConfigurationError("end_date must be >= start_date.")
    eff_as_of = (as_of_utc or datetime.now(UTC)).astimezone(UTC)

    expectations: list[ExpectedSessionExpectation] = []
    verified_active_days = 0
    closed_days = 0
    unavailable_days = 0
    unknown_days = 0
    verified_expected_bars = 0

    cur = start_date
    while cur <= end_date:
        inst_status = instrument.trading_status_on(cur, known_as_of_utc=lifecycle_as_of_utc)
        cal_status = calendar.describe_date_as_of(cur, known_as_of_utc=calendar_as_of_utc)

        if inst_status in {
            InstrumentTradingStatus.PRE_LISTING,
            InstrumentTradingStatus.DELISTED,
            InstrumentTradingStatus.MERGED_TERMINATED,
            InstrumentTradingStatus.TEMPORARILY_SUSPENDED,
        }:
            unavailable_days += 1
            expectations.append(
                ExpectedSessionExpectation(
                    instrument_id=instrument.instrument_id,
                    trading_date=cur,
                    timeframe=timeframe,
                    calendar_status=cal_status.status,
                    instrument_status=inst_status,
                    expected_bars=0,
                    classification_hint=IntervalClassification.KNOWN_INSTRUMENT_SUSPENSION,
                )
            )
            cur += timedelta(days=1)
            continue

        if cal_status.status == CalendarDayStatus.MISSING_CALENDAR_COVERAGE:
            unknown_days += 1
            expectations.append(
                ExpectedSessionExpectation(
                    instrument_id=instrument.instrument_id,
                    trading_date=cur,
                    timeframe=timeframe,
                    calendar_status=cal_status.status,
                    instrument_status=inst_status,
                    expected_bars=None,
                    classification_hint=IntervalClassification.UNKNOWN_OR_UNRESOLVED,
                )
            )
            cur += timedelta(days=1)
            continue

        if cal_status.status in {
            CalendarDayStatus.KNOWN_CLOSED_WEEKEND,
            CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
            CalendarDayStatus.KNOWN_CLOSED_EXCEPTIONAL,
        }:
            closed_days += 1
            expectations.append(
                ExpectedSessionExpectation(
                    instrument_id=instrument.instrument_id,
                    trading_date=cur,
                    timeframe=timeframe,
                    calendar_status=cal_status.status,
                    instrument_status=inst_status,
                    expected_bars=0,
                    classification_hint=IntervalClassification.KNOWN_MARKET_CLOSURE,
                )
            )
            cur += timedelta(days=1)
            continue

        # Verified active trading day + active instrument lifecycle
        exp_count, is_short, seg_count, clipped, open_utc, close_utc = (
            _expected_bars_for_trading_day(
                calendar=calendar,
                trading_date=cur,
                timeframe=timeframe,
                as_of_utc=eff_as_of,
                calendar_as_of_utc=calendar_as_of_utc,
            )
        )
        verified_active_days += 1
        verified_expected_bars += exp_count
        expectations.append(
            ExpectedSessionExpectation(
                instrument_id=instrument.instrument_id,
                trading_date=cur,
                timeframe=timeframe,
                calendar_status=cal_status.status,
                instrument_status=inst_status,
                expected_bars=exp_count,
                is_shortened_session=is_short,
                segment_count=seg_count,
                incomplete_tail_clipped=clipped,
                session_open_utc=open_utc,
                session_close_utc=close_utc,
                classification_hint=IntervalClassification.EXPECTED_AND_PRESENT,
            )
        )
        cur += timedelta(days=1)

    total_days = (end_date - start_date).days + 1
    total_expected: int | None = verified_expected_bars if unknown_days == 0 else None
    return ExpectedCoverageSummary(
        instrument_id=instrument.instrument_id,
        timeframe=timeframe,
        start_date=start_date,
        end_date=end_date,
        as_of_utc=eff_as_of,
        reference_snapshot_id=reference_snapshot_id,
        total_calendar_days=total_days,
        verified_active_trading_days=verified_active_days,
        known_closed_days=closed_days,
        known_unavailable_days=unavailable_days,
        unknown_calendar_days=unknown_days,
        verified_expected_bars=verified_expected_bars,
        total_expected_bars=total_expected,
        expectations=tuple(expectations),
    )


def compute_universe_expected_coverage(
    *,
    registry: InstrumentRegistry,
    instrument_ids: tuple[str, ...],
    calendar: ExchangeCalendar,
    timeframe: Timeframe,
    start_date: date,
    end_date: date,
    as_of_utc: datetime | None = None,
    calendar_as_of_utc: datetime | None = None,
    lifecycle_as_of_utc: datetime | None = None,
    reference_snapshot_id: str | None = None,
) -> dict[str, ExpectedCoverageSummary]:
    """Compute per-instrument expected coverage deterministically."""
    return {
        inst_id: compute_expected_coverage(
            instrument=registry.get(inst_id),
            calendar=calendar,
            timeframe=timeframe,
            start_date=start_date,
            end_date=end_date,
            as_of_utc=as_of_utc,
            calendar_as_of_utc=calendar_as_of_utc,
            lifecycle_as_of_utc=lifecycle_as_of_utc,
            reference_snapshot_id=reference_snapshot_id,
        )
        for inst_id in sorted(instrument_ids)
    }
