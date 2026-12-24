"""Causal portfolio loss state and a durable research kill switch."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from contextlib import closing
from datetime import date, datetime, timedelta
from decimal import Decimal, localcontext
from pathlib import Path
from typing import Literal

from pydantic import Field

from quantedge.market_data import IST, AvailabilitySource, ExchangeCalendar, TradingDayEntry
from quantedge.portfolio.contracts import PortfolioEquitySnapshot
from quantedge.risk.contracts import (
    Cash,
    Identity,
    LossAdmission,
    LossLimits,
    LossStatus,
    Price,
    Reason,
    RiskContract,
    RiskPolicy,
    Sha256,
    UtcTime,
    fingerprint,
)


class LossControlError(ValueError):
    """Loss monitoring state or operator action could not be verified."""


class ClosingMark(RiskContract):
    instrument_id: Identity
    price: Price
    available_at_utc: UtcTime


class ClosingValuation(RiskContract):
    """Final regular or special session marks attested by the valuation caller."""

    session_date: date
    economic_at_utc: UtcTime
    calendar_sha256: Sha256
    marks: tuple[ClosingMark, ...]
    conflicts: tuple[Identity, ...] = Field(default=(), exclude_if=lambda value: not value)


class EquityPoint(RiskContract):
    marked_at_utc: UtcTime
    equity: Cash = Field(gt=0)
    valuation_sha256: Sha256
    session_date: date
    session_close_utc: UtcTime
    calendar_sha256: Sha256
    closing: ClosingValuation | None = Field(default=None, exclude_if=lambda value: value is None)


class LossState(RiskContract):
    schema_version: Literal["1.0.0", "1.1.0"] = "1.0.0"
    portfolio_id: Identity
    policy_sha256: Sha256
    sequence: int = Field(ge=0)
    previous_sha256: Sha256 | None = None
    evaluated_at_utc: UtcTime
    status: LossStatus
    reason: Reason
    event: Literal["initialize", "valuation", "manual_halt", "system_halt", "reset"]
    actor: Identity | None = None
    detail: Identity | None = None
    valuation_sha256: Sha256 | None = None
    valuation_valid: bool
    valuation_issue: Reason = Reason.OK
    opening_book_equity: Decimal
    last_good: EquityPoint
    day_baseline: EquityPoint
    week_baseline: EquityPoint
    peak: EquityPoint
    daily_loss: Decimal = Decimal(0)
    weekly_loss: Decimal = Decimal(0)
    drawdown: Decimal = Decimal(0)
    daily_latched: bool = False
    weekly_latched: bool = False
    emergency: Reason | None = None
    pending_close: ClosingValuation | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @property
    def admission(self) -> LossAdmission:
        return LossAdmission(
            portfolio_id=self.portfolio_id,
            policy_sha256=self.policy_sha256,
            state_sha256=fingerprint(self),
            evaluated_at_utc=self.evaluated_at_utc,
            status=self.status,
            reason=self.reason,
        )


def valuation_fingerprint(snapshot: PortfolioEquitySnapshot) -> str:
    """Identify the valuation while permitting cash reservations at the same cutoff."""
    return fingerprint(
        snapshot.model_copy(
            update={
                "reserved_cash": Decimal(0),
                "available_cash": snapshot.cash_balance - snapshot.unsettled_cash,
            }
        )
    )


def _aware(at: datetime) -> None:
    if at.utcoffset() is None:
        raise LossControlError("Loss monitoring requires an aware decision timestamp.")


def _observed_day(calendar: ExchangeCalendar, day: date, at: datetime) -> TradingDayEntry | None:
    entry = calendar.describe_date_as_of(day, known_as_of_utc=at).entry
    if entry is None or entry.availability_source != AvailabilitySource.OBSERVED:
        return None
    return entry


def _verify_closed_days(
    calendar: ExchangeCalendar,
    first: date,
    stop: date,
    at: datetime,
) -> Reason | None:
    while first < stop:
        entry = _observed_day(calendar, first, at)
        if entry is None:
            return Reason.LOSS_CALENDAR_UNVERIFIED
        if entry.is_trading_day:
            return Reason.LOSS_SESSION_GAP
        first += timedelta(days=1)
    return None


def _check_snapshot(
    portfolio_id: str,
    limits: LossLimits,
    snapshot: PortfolioEquitySnapshot | None,
    at: datetime,
    calendar: ExchangeCalendar,
    closing: ClosingValuation | None = None,
    *,
    provisional: bool = False,
) -> tuple[Reason, TradingDayEntry | None]:
    if snapshot is None:
        return Reason.LOSS_EVIDENCE_MISSING, None
    if snapshot.snapshot_time_utc > at:
        return Reason.LOSS_EVIDENCE_INVALID, None
    if (
        at - snapshot.snapshot_time_utc > timedelta(seconds=limits.max_valuation_age_seconds)
        or snapshot.stale_instrument_ids
    ):
        return Reason.LOSS_EVIDENCE_STALE, None
    equity, market_value, unrealized = (
        snapshot.total_equity,
        snapshot.positions_market_value,
        snapshot.net_unrealized_pnl,
    )
    if (
        snapshot.portfolio_id != portfolio_id
        or snapshot.currency != "INR"
        or not snapshot.valuation_complete
        or snapshot.unvalued_instrument_ids
        or equity is None
        or market_value is None
        or unrealized is None
        or not all(
            value.is_finite()
            for value in (
                equity,
                market_value,
                unrealized,
                snapshot.net_realized_pnl,
                snapshot.cash_balance,
                snapshot.unsettled_cash,
                snapshot.cumulative_transaction_costs,
            )
        )
        or market_value < 0
        or snapshot.cash_balance + market_value != equity
    ):
        return Reason.LOSS_EVIDENCE_INVALID, None

    day = at.astimezone(IST).date()
    entry = _observed_day(calendar, day, at)
    if entry is None or entry.session is None:
        return Reason.LOSS_CALENDAR_UNVERIFIED, None
    opened, closed = entry.session.bounds_utc(day)
    if closing is not None:
        grace = limits.closing_grace_seconds
        if (
            grace is None
            or closing.session_date != day
            or closing.economic_at_utc != closed
            or closing.calendar_sha256 != fingerprint(entry)
            or closing.conflicts
            or not closed <= at <= closed + timedelta(seconds=grace)
            or at - closed > timedelta(seconds=limits.max_valuation_age_seconds)
            or snapshot.snapshot_time_utc != at
            or snapshot.open_positions_count != len(closing.marks)
            or len({mark.instrument_id for mark in closing.marks}) != len(closing.marks)
            or any(not closed <= mark.available_at_utc <= at for mark in closing.marks)
        ):
            return Reason.LOSS_EVIDENCE_INVALID, None
    elif not opened <= snapshot.snapshot_time_utc <= closed:
        return Reason.LOSS_EVIDENCE_INVALID, None
    elif limits.closing_grace_seconds is not None and at >= closed and not provisional:
        return Reason.LOSS_EVIDENCE_MISSING, None
    return Reason.OK, entry


def _point(
    snapshot: PortfolioEquitySnapshot,
    entry: TradingDayEntry,
    closing: ClosingValuation | None = None,
) -> EquityPoint:
    if entry.session is None or snapshot.total_equity is None:
        raise LossControlError("Equity point requires an active session and complete equity.")
    return EquityPoint(
        marked_at_utc=snapshot.snapshot_time_utc,
        equity=snapshot.total_equity,
        valuation_sha256=valuation_fingerprint(snapshot),
        session_date=entry.trading_date,
        session_close_utc=entry.session.bounds_utc(entry.trading_date)[1],
        calendar_sha256=fingerprint(entry),
        closing=closing,
    )


def _mark_inputs(
    state: LossState,
    limits: LossLimits,
    snapshot: PortfolioEquitySnapshot | None,
    at: datetime,
    calendar: ExchangeCalendar,
    closing: ClosingValuation | None,
    *,
    provisional: bool,
) -> tuple[Reason, EquityPoint | None]:
    reason, entry = _check_snapshot(
        state.portfolio_id, limits, snapshot, at, calendar, closing, provisional=provisional
    )
    if reason != Reason.OK:
        return reason, None
    if (
        snapshot is None
        or entry is None
        or entry.session is None
        or snapshot.total_equity is None
        or snapshot.net_unrealized_pnl is None
    ):
        return Reason.LOSS_EVIDENCE_INVALID, None
    if (
        snapshot.total_equity - snapshot.net_realized_pnl - snapshot.net_unrealized_pnl
        != state.opening_book_equity
    ):
        return Reason.LOSS_EVIDENCE_INVALID, None
    if snapshot.total_equity <= 0:
        return Reason.LOSS_NONPOSITIVE_EQUITY, None
    last = state.last_good
    if snapshot.snapshot_time_utc < last.marked_at_utc:
        return Reason.LOSS_EVIDENCE_INVALID, None
    if entry.trading_date != last.session_date:
        previous = _observed_day(calendar, last.session_date, at)
        if previous is None or previous.session is None:
            return Reason.LOSS_CALENDAR_UNVERIFIED, None
        if previous.session.bounds_utc(last.session_date)[1] != last.session_close_utc or (
            last.marked_at_utc != last.session_close_utc
            if limits.closing_grace_seconds is None
            else last.closing is None or fingerprint(previous) != last.closing.calendar_sha256
        ):
            return Reason.LOSS_SESSION_GAP, None
        closure_issue = _verify_closed_days(
            calendar, last.session_date + timedelta(days=1), entry.trading_date, at
        )
        if closure_issue is not None:
            return closure_issue, None
    elif entry.session.bounds_utc(entry.trading_date)[1] != last.session_close_utc:
        return Reason.LOSS_CALENDAR_UNVERIFIED, None
    point = _point(snapshot, entry, closing)
    if point != last and (
        point.marked_at_utc == last.marked_at_utc
        or (point.session_date == last.session_date and last.closing is not None)
    ):
        return Reason.LOSS_EVIDENCE_INVALID, None
    return Reason.OK, point


def _fraction(baseline: Decimal, current: Decimal) -> Decimal:
    with localcontext() as context:
        context.prec = 50
        return max(Decimal(0), (baseline - current) / baseline)


def _status(
    limits: LossLimits,
    emergency: Reason | None,
    issue: Reason,
    daily: bool,
    weekly: bool,
    drawdown: Decimal,
) -> tuple[LossStatus, Reason]:
    if emergency is not None:
        return LossStatus.EMERGENCY_HALT, emergency
    if weekly:
        return LossStatus.EXPOSURE_HALT, Reason.LOSS_WEEKLY_HALT
    if daily:
        return LossStatus.EXPOSURE_HALT, Reason.LOSS_DAILY_HALT
    if issue != Reason.OK:
        return LossStatus.EXPOSURE_HALT, issue
    if drawdown >= limits.drawdown_review_fraction:
        return LossStatus.REVIEW, Reason.LOSS_DRAWDOWN_REVIEW
    if drawdown >= limits.drawdown_warning_fraction:
        return LossStatus.WARNING, Reason.LOSS_DRAWDOWN_WARNING
    return LossStatus.NORMAL, Reason.OK


def _transition(state: LossState, at: datetime, **updates: object) -> LossState:
    _aware(at)
    if at < state.evaluated_at_utc:
        raise LossControlError("Loss controls cannot change state retroactively.")
    result = LossState.model_validate(
        state.model_dump()
        | {
            "sequence": state.sequence + 1,
            "previous_sha256": fingerprint(state),
            "evaluated_at_utc": at,
            "actor": None,
            "detail": None,
        }
        | updates
    )
    return result


def _observe(
    state: LossState,
    limits: LossLimits,
    snapshot: PortfolioEquitySnapshot | None,
    at: datetime,
    calendar: ExchangeCalendar,
    closing: ClosingValuation | None = None,
    *,
    provisional: bool = False,
    pending_close: ClosingValuation | None = None,
) -> LossState:
    issue, point = _mark_inputs(
        state, limits, snapshot, at, calendar, closing, provisional=provisional
    )
    if pending_close is not None:
        date_at = at.astimezone(IST).date()
        entry = _observed_day(calendar, date_at, at)
        grace = limits.closing_grace_seconds
        if (
            snapshot is not None
            or closing is not None
            or grace is None
            or entry is None
            or entry.session is None
            or pending_close.session_date != date_at
            or pending_close.calendar_sha256 != fingerprint(entry)
            or pending_close.economic_at_utc != entry.session.bounds_utc(date_at)[1]
            or not pending_close.economic_at_utc
            <= at
            <= pending_close.economic_at_utc + timedelta(seconds=grace)
            or any(
                not pending_close.economic_at_utc <= mark.available_at_utc <= at
                for mark in pending_close.marks
            )
        ):
            raise LossControlError("Invalid pending closing evidence.")
    emergency = state.emergency
    daily, weekly = state.daily_latched, state.weekly_latched
    daily_loss, weekly_loss, drawdown = state.daily_loss, state.weekly_loss, state.drawdown
    day, week, peak = state.day_baseline, state.week_baseline, state.peak
    if issue == Reason.LOSS_NONPOSITIVE_EQUITY and emergency is None:
        emergency = issue
    if point is not None:
        last = state.last_good
        if point.session_date != last.session_date:
            day, daily = last, False
            if point.session_date.isocalendar()[:2] != last.session_date.isocalendar()[:2]:
                week, weekly = last, False
        if point.equity > peak.equity:
            peak = point
        daily_loss = _fraction(day.equity, point.equity)
        weekly_loss = _fraction(week.equity, point.equity)
        drawdown = _fraction(peak.equity, point.equity)
        daily |= daily_loss >= limits.daily_halt_fraction
        weekly |= weekly_loss >= limits.weekly_halt_fraction
        if drawdown >= limits.drawdown_halt_fraction and emergency is None:
            emergency = Reason.LOSS_DRAWDOWN_HALT
    status, reason = _status(limits, emergency, issue, daily, weekly, drawdown)
    # Observations outside the causal cutoff carry no input fingerprint.
    observed = (
        valuation_fingerprint(snapshot)
        if snapshot is not None
        and snapshot.snapshot_time_utc <= at
        and issue != Reason.LOSS_EVIDENCE_INVALID
        else None
    )
    if (
        state.event == "valuation"
        and state.evaluated_at_utc == at
        and state.valuation_sha256 == observed
        and state.valuation_valid == (point is not None)
        and state.valuation_issue == issue
        and state.pending_close == pending_close
        and (state.status, state.reason, state.last_good)
        == (status, reason, point or state.last_good)
    ):
        return state
    return _transition(
        state,
        at,
        event="valuation",
        status=status,
        reason=reason,
        emergency=emergency,
        last_good=point or state.last_good,
        pending_close=pending_close,
        valuation_sha256=observed,
        valuation_valid=point is not None,
        valuation_issue=issue,
        day_baseline=day,
        week_baseline=week,
        peak=peak,
        daily_loss=daily_loss,
        weekly_loss=weekly_loss,
        drawdown=drawdown,
        daily_latched=daily,
        weekly_latched=weekly,
    )


class LossMonitor:
    """Transactional local state. Open an existing journal explicitly after restart."""

    def __init__(self, path: Path, policy: RiskPolicy, portfolio_id: str) -> None:
        if policy.loss is None:
            raise LossControlError("A loss monitor requires an explicit loss policy.")
        self._path = path.resolve()
        self.limits = policy.loss
        self.policy_sha256 = fingerprint(policy)
        self.portfolio_id = portfolio_id

    @classmethod
    def initialize(
        cls,
        path: Path,
        policy: RiskPolicy,
        snapshot: PortfolioEquitySnapshot,
        *,
        at: datetime,
        calendar: ExchangeCalendar,
    ) -> LossMonitor:
        _aware(at)
        monitor = cls(path, policy, snapshot.portfolio_id)
        reason, entry = _check_snapshot(
            snapshot.portfolio_id, monitor.limits, snapshot, at, calendar
        )
        if reason != Reason.OK or entry is None or entry.session is None:
            raise LossControlError(f"Cannot establish opening loss evidence: {reason}.")
        opened = entry.session.bounds_utc(entry.trading_date)[0]
        monday = entry.trading_date - timedelta(days=entry.trading_date.weekday())
        if (
            snapshot.snapshot_time_utc != opened
            or snapshot.total_equity is None
            or snapshot.total_equity <= 0
            or _verify_closed_days(calendar, monday, entry.trading_date, at)
        ):
            raise LossControlError(
                "Initialize at the verified opening of the first session of the week."
            )
        if snapshot.net_unrealized_pnl is None:
            raise LossControlError("Opening evidence requires net unrealized P&L.")
        point = _point(snapshot, entry)
        state = LossState(
            schema_version="1.0.0" if monitor.limits.closing_grace_seconds is None else "1.1.0",
            portfolio_id=monitor.portfolio_id,
            policy_sha256=monitor.policy_sha256,
            sequence=0,
            evaluated_at_utc=at,
            status=LossStatus.NORMAL,
            reason=Reason.OK,
            event="initialize",
            valuation_sha256=point.valuation_sha256,
            valuation_valid=True,
            opening_book_equity=point.equity
            - snapshot.net_realized_pnl
            - snapshot.net_unrealized_pnl,
            last_good=point,
            day_baseline=point,
            week_baseline=point,
            peak=point,
        )
        # Exclusive creation prevents resetting an existing journal.
        try:
            with monitor._path.open("xb"):
                pass
        except FileExistsError as exc:
            raise LossControlError(
                "Loss journal already exists. Restore the existing state."
            ) from exc
        with closing(monitor._connect()) as conn, conn:
            conn.execute(
                "CREATE TABLE loss_states (seq INTEGER PRIMARY KEY, "
                "sha TEXT NOT NULL, state TEXT NOT NULL)"
            )
            monitor._insert(conn, state)
        return monitor

    @classmethod
    def restore(cls, path: Path, policy: RiskPolicy, portfolio_id: str) -> LossMonitor:
        monitor = cls(path, policy, portfolio_id)
        monitor.state()
        return monitor

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(f"{self._path.as_uri()}?mode=rw", uri=True)
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    @staticmethod
    def _insert(conn: sqlite3.Connection, state: LossState) -> None:
        conn.execute(
            "INSERT INTO loss_states VALUES (?, ?, ?)",
            (state.sequence, fingerprint(state), state.model_dump_json()),
        )

    def _read(self, conn: sqlite3.Connection) -> LossState:
        row = conn.execute(
            "SELECT seq, sha, state FROM loss_states ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        if row is None:
            raise LossControlError("Loss journal has no checkpoint.")
        state = LossState.model_validate_json(row[2])
        if (
            state.sequence != row[0]
            or fingerprint(state) != row[1]
            or state.portfolio_id != self.portfolio_id
            or state.policy_sha256 != self.policy_sha256
        ):
            raise LossControlError("Loss journal identity or checksum mismatch.")
        prior = conn.execute(
            "SELECT sha FROM loss_states WHERE seq = ?", (state.sequence - 1,)
        ).fetchone()
        if (state.sequence > 0 and prior is None) or state.previous_sha256 != (
            prior[0] if prior is not None else None
        ):
            raise LossControlError("Loss journal chain mismatch.")
        return state

    def state(self) -> LossState:
        try:
            with closing(self._connect()) as conn:
                return self._read(conn)
        except (sqlite3.Error, ValueError) as exc:
            raise LossControlError("Cannot verify the persisted loss state.") from exc

    def checkpoint_tail(self) -> tuple[LossState, ...]:
        """Read the verified tip and predecessor needed by a disposable projection."""
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN")
            head = self._read(conn)
            rows = conn.execute(
                "SELECT state FROM loss_states WHERE seq >= ? ORDER BY seq",
                (max(0, head.sequence - 1),),
            )
            return tuple(LossState.model_validate_json(row[0]) for row in rows)

    def restore_checkpoint_tail(self, tail: tuple[LossState, ...]) -> None:
        """Seed a fresh projection from a previously verified execution checkpoint."""
        if (
            not tail
            or len(tail) != (1 if tail[-1].sequence == 0 else 2)
            or any(
                state.portfolio_id != self.portfolio_id or state.policy_sha256 != self.policy_sha256
                for state in tail
            )
            or (
                len(tail) == 2
                and (
                    tail[0].sequence != tail[1].sequence - 1
                    or fingerprint(tail[0]) != tail[1].previous_sha256
                )
            )
        ):
            raise LossControlError("Checkpoint loss chain is inconsistent.")
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            initial = self._read(conn)
            if initial.sequence != 0 or (tail[0].sequence == 0 and tail[0] != initial):
                raise LossControlError("Checkpoint restoration requires a fresh loss projection.")
            conn.execute("DELETE FROM loss_states")
            for state in tail:
                self._insert(conn, state)
            self._read(conn)

    def _apply(self, transform: Callable[[LossState], LossState]) -> LossState:
        try:
            with closing(self._connect()) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                previous = self._read(conn)
                updated = transform(previous)
                if updated is not previous:
                    self._insert(conn, updated)
                return updated
        except sqlite3.Error as exc:
            raise LossControlError("Cannot persist the loss transition.") from exc

    def preview(
        self,
        state: LossState,
        snapshot: PortfolioEquitySnapshot | None,
        *,
        at: datetime,
        calendar: ExchangeCalendar,
    ) -> LossState:
        """Evaluate a recognition-time valuation against the same durable loss rules."""
        return _observe(state, self.limits, snapshot, at, calendar, provisional=True)

    def latch_projection(self, projected: LossState) -> LossState:
        """Persist a same-session breach without using a provisional mark as a closing anchor."""

        def latch(current: LossState) -> LossState:
            if (
                projected.previous_sha256 != fingerprint(current)
                or not projected.admission.blocks_entries
                or not projected.valuation_valid
                or projected.last_good.session_date != current.last_good.session_date
            ):
                raise LossControlError("Loss projection no longer matches the checkpoint.")
            return _transition(
                current,
                projected.evaluated_at_utc,
                event="valuation",
                detail="Co-batch loss projection",
                status=projected.status,
                reason=projected.reason,
                emergency=projected.emergency,
                daily_latched=projected.daily_latched,
                weekly_latched=projected.weekly_latched,
                daily_loss=projected.daily_loss,
                weekly_loss=projected.weekly_loss,
                drawdown=projected.drawdown,
                valuation_valid=False,
                valuation_sha256=projected.valuation_sha256,
            )

        return self._apply(latch)

    def observe(
        self,
        snapshot: PortfolioEquitySnapshot | None,
        *,
        at: datetime,
        calendar: ExchangeCalendar,
        closing: ClosingValuation | None = None,
        pending_close: ClosingValuation | None = None,
    ) -> LossState:
        _aware(at)
        return self._apply(
            lambda state: _observe(
                state, self.limits, snapshot, at, calendar, closing, pending_close=pending_close
            )
        )

    def emergency_halt(
        self,
        *,
        at: datetime,
        detail: str,
        operator_id: str | None = None,
    ) -> LossState:
        """An operator triggers a manual halt. A trusted caller can report a system halt."""
        manual = operator_id is not None
        if manual and operator_id not in self.limits.operator_ids:
            raise LossControlError("Operator is unauthorized to set the manual halt.")
        reason = Reason.LOSS_MANUAL_HALT if manual else Reason.LOSS_SYSTEM_HALT
        return self._apply(
            lambda state: _transition(
                state,
                at,
                event="manual_halt" if manual else "system_halt",
                status=LossStatus.EMERGENCY_HALT,
                reason=reason,
                emergency=reason,
                actor=operator_id,
                detail=detail,
                valuation_sha256=None,
                valuation_valid=False,
            )
        )

    def reset(
        self,
        *,
        at: datetime,
        operator_id: str,
        detail: str,
        pending_buy_ids: tuple[str, ...],
    ) -> LossState:
        _aware(at)
        if operator_id not in self.limits.operator_ids:
            raise LossControlError("Operator is unauthorized to reset loss controls.")

        def recover(state: LossState) -> LossState:
            if (
                state.emergency is None
                or state.event != "valuation"
                or not state.valuation_valid
                or pending_buy_ids
                or state.evaluated_at_utc != at
                or state.last_good.marked_at_utc != at
                or state.valuation_sha256 != state.last_good.valuation_sha256
                or state.drawdown >= self.limits.drawdown_halt_fraction
                or state.daily_latched
                or state.weekly_latched
            ):
                raise LossControlError(
                    "Reset requires a fresh recovered valuation and no working buys."
                )
            status, reason = _status(self.limits, None, Reason.OK, False, False, state.drawdown)
            return _transition(
                state,
                at,
                event="reset",
                actor=operator_id,
                detail=detail,
                status=status,
                reason=reason,
                emergency=None,
            )

        return self._apply(recover)
