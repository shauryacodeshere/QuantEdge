"""Causal close finalization and protection timing regressions."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting.execution_sim import SimulationExecutionPolicy
from quantedge.backtesting.orders import OrderExecutionError
from quantedge.market_data import CalendarDayStatus, ExchangeCalendar, Timeframe
from quantedge.portfolio import OrderSide
from quantedge.risk import DecisionStatus, LossMonitor, LossStatus, Reason, fingerprint
from quantedge.risk.loss import ClosingValuation, LossControlError
from tests.unit.test_governed_replay import (
    CLOSE,
    NOW,
    OPEN,
    PEER,
    SYMBOL,
    _submit_siblings,
    admit,
    batch,
    complete_policy,
    concentration,
    governed_fixture,
    mark,
    order,
)
from tests.unit.test_portfolio_loss_controls import PORTFOLIO, calendar_entries, valuation


def causal_fixture(path, *, grace=5, activation=0, **kwargs):
    base = complete_policy()
    policy = base.model_validate(
        base.model_dump()
        | {
            "max_market_age_seconds": 120,
            "loss": base.loss.model_dump() | {"closing_grace_seconds": grace},
        }
    )
    return governed_fixture(
        path,
        policy=policy,
        execution_policy=SimulationExecutionPolicy(protection_activation_delay_seconds=activation),
        **kwargs,
    )


def bar(at, *symbols, low=99, closing=100, volume=100):
    return batch(at, *((symbol, 100, low, closing, volume) for symbol in symbols))


def delay(bars, seconds=0, *, process=0):
    skew = timedelta(seconds=seconds)
    at = bars.decision_time_utc + skew + timedelta(seconds=process)
    return replace(
        bars,
        decision_time_utc=at,
        earliest_executable_time_utc=at,
        observations=tuple(
            replace(
                row,
                availability_time_utc=row.availability_time_utc + skew,
                effective_availability_time_utc=row.effective_availability_time_utc + skew,
            )
            for row in bars.observations
        ),
    )


def hold_one(fixture, *, volume=50, process=0):
    mark(fixture, bar(NOW, SYMBOL))
    decision, _ = admit(fixture, order())
    assert decision.status != DecisionStatus.REJECTED
    (fill,) = mark(
        fixture, delay(bar(NOW + timedelta(minutes=1), SYMBOL, volume=volume), process=process)
    )
    return fill


@pytest.mark.parametrize(
    ("lag", "process", "accepted"),
    [(0, 0, True), (1, 0, True), (5, 0, True), (4, 1, True), (6, 0, False), (5, 1, False)],
)
def test_close_grace_is_inclusive_and_uses_actual_processing(tmp_path, lag, process, accepted):
    fixture = causal_fixture(tmp_path / "close.sqlite")
    sim, book, monitor, *_ = fixture
    try:
        hold_one(fixture)
        close_batch = delay(bar(CLOSE, SYMBOL, closing=101), lag, process=process)
        assert not mark(fixture, close_batch)
        state = monitor.state()
        if accepted:
            receipt = state.last_good.closing
            assert receipt.economic_at_utc == CLOSE
            assert receipt.marks[0].available_at_utc == CLOSE + timedelta(seconds=lag)
            assert (
                state.evaluated_at_utc
                == state.last_good.marked_at_utc
                == close_batch.decision_time_utc
            )
            assert state.valuation_valid
        else:
            assert state.reason == Reason.LOSS_EVIDENCE_MISSING
            assert state.last_good.closing is None
        assert admit(
            fixture,
            order(PEER, "other", key="postclose", at=close_batch.decision_time_utc, quantity=5),
        )[0].status == (DecisionStatus.REJECTED)
        mark(fixture, bar(OPEN + timedelta(days=1, minutes=1), SYMBOL))
        assert monitor.state().valuation_valid == accepted
        if accepted:
            assert monitor.state().day_baseline == state.last_good
        else:
            assert monitor.state().reason == Reason.LOSS_SESSION_GAP
        assert book.position_for(SYMBOL) == sim.reserved_sell_for(SYMBOL) == 5
    finally:
        book.close()


@pytest.mark.parametrize("kind", ["missing", "incomplete", "higher_timeframe"])
def test_missing_or_incomplete_close_cannot_anchor_but_stops_can_fill(tmp_path, kind):
    fixture = causal_fixture(tmp_path / "missing.sqlite")
    sim, book, monitor, *_ = fixture
    try:
        hold_one(fixture)
        close_batch = bar(CLOSE, SYMBOL)
        if kind == "incomplete":
            close_batch = replace(
                close_batch, observations=(replace(close_batch.observations[0], is_complete=False),)
            )
        if kind == "higher_timeframe":
            close_batch = replace(
                close_batch,
                observations=(replace(close_batch.observations[0], timeframe=Timeframe.D1),),
            )
        if kind != "missing":
            assert not mark(fixture, close_batch)
        next_session = OPEN + timedelta(days=1, minutes=1)
        (stop_fill,) = mark(fixture, bar(next_session, SYMBOL, low=94, closing=94))
        assert stop_fill.side == OrderSide.SELL and book.position_for(SYMBOL) == 0
        assert sim.reserved_sell_for(SYMBOL) == 0
        assert monitor.state().reason == Reason.LOSS_SESSION_GAP
        late_old = delay(bar(CLOSE, SYMBOL), int((next_session - CLOSE).total_seconds()) + 1)
        assert not mark(fixture, late_old)
        assert monitor.state().last_good.closing is None
    finally:
        book.close()


@pytest.mark.parametrize("conflict", [False, True])
def test_staggered_close_journal_restore_and_conflicting_revisions(tmp_path, conflict):
    path = tmp_path / "stagger.sqlite"
    fixture = causal_fixture(path)
    sim, book, monitor, registry, instruments, calendar = fixture
    try:
        _submit_siblings(fixture, (SYMBOL, PEER))
        assert len(mark(fixture, bar(NOW + timedelta(minutes=1), SYMBOL, PEER))) == 2
        mark(fixture, bar(CLOSE, SYMBOL))
        pending = monitor.state()
        assert pending.reason == Reason.LOSS_EVIDENCE_MISSING
        assert [row.instrument_id for row in pending.pending_close.marks] == [SYMBOL]
        restored = LossMonitor.restore(path, sim.governed_policy, PORTFOLIO)
        assert restored.state() == pending
        # Resume the journal against the same accounted inventory and working stops.
        sim._loss_monitor = restored
        fixture = sim, book, restored, registry, instruments, calendar
        mark(fixture, delay(bar(CLOSE, SYMBOL, closing=101 if conflict else 100), 1))
        mark(fixture, delay(bar(CLOSE, PEER), 2))
        state = restored.state()
        if conflict:
            assert state.pending_close.conflicts == (SYMBOL,)
            assert not state.valuation_valid
        else:
            assert state.pending_close is None
            assert {row.instrument_id for row in state.last_good.closing.marks} == {SYMBOL, PEER}
        mark(fixture, delay(bar(CLOSE, SYMBOL, closing=101), 3))
        if not conflict:
            assert restored.state() == state
        with pytest.raises(OrderExecutionError, match="fresh common"):
            mark(fixture, delay(bar(CLOSE, SYMBOL), 2))
    finally:
        book.close()


@pytest.mark.parametrize("kind", ["holiday", "weekend"])
def test_verified_closed_dates_and_week_rollover(tmp_path, kind):
    fixture = causal_fixture(tmp_path / "closed-days.sqlite")
    _, book, monitor, _, _, calendar = fixture
    try:
        rows = calendar_entries()
        if kind == "holiday":
            rows = (
                rows[0],
                rows[1].model_copy(
                    update={
                        "is_trading_day": False,
                        "session": None,
                        "day_status": CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
                    }
                ),
                *rows[2:],
            )
            calendar = ExchangeCalendar.from_entries(rows)
        week = monitor.state().week_baseline
        previous = None
        for offset in range(5) if kind == "weekend" else range(1):
            close = CLOSE + timedelta(days=offset)
            at = close + timedelta(seconds=1)
            entry = calendar.describe_date_as_of(close.date(), known_as_of_utc=at).entry
            previous = monitor.observe(
                valuation(at).model_copy(update={"open_positions_count": 0}),
                at=at,
                calendar=calendar,
                closing=ClosingValuation(
                    session_date=close.date(),
                    economic_at_utc=close,
                    calendar_sha256=fingerprint(entry),
                    marks=(),
                ),
            )
            assert previous.valuation_valid
        at = OPEN + timedelta(days=7 if kind == "weekend" else 2)
        resumed = monitor.observe(valuation(at), at=at, calendar=calendar)
        assert resumed.day_baseline == previous.last_good
        assert resumed.week_baseline == (previous.last_good if kind == "weekend" else week)
        with pytest.raises(LossControlError, match="retroactively"):
            monitor.observe(None, at=CLOSE, calendar=calendar)
    finally:
        book.close()


def test_emergency_halt_survives_delayed_close_and_new_session(tmp_path):
    fixture = causal_fixture(tmp_path / "halt.sqlite")
    _, book, monitor, *_ = fixture
    try:
        hold_one(fixture)
        monitor.emergency_halt(at=CLOSE, detail="synthetic emergency")
        mark(fixture, delay(bar(CLOSE, SYMBOL), 1))
        state = monitor.state()
        assert state.last_good.closing is not None and state.status == LossStatus.EMERGENCY_HALT
        mark(fixture, bar(OPEN + timedelta(days=1, minutes=1), SYMBOL))
        assert monitor.state().reason == Reason.LOSS_SYSTEM_HALT
    finally:
        book.close()


@pytest.mark.parametrize(
    ("processing", "activation", "skip"), [(0, 0, False), (1, 0, True), (0, 1, True)]
)
def test_full_bar_timing_prevents_retroactive_protection_and_records_excursions(
    tmp_path, processing, activation, skip
):
    fixture = causal_fixture(tmp_path / "latency.sqlite", activation=activation)
    sim, book, *_ = fixture
    try:
        entry = hold_one(fixture, process=processing)
        assert entry.quantity == 5 and entry.is_partial
        assert book.cash_ledger.reserved_cash == 0
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        assert (
            stop.created_at_utc
            == entry.recognized_at_utc
            == NOW + timedelta(minutes=1, seconds=processing)
        )
        assert stop.earliest_executable_time_utc == stop.created_at_utc + timedelta(
            seconds=activation
        )
        assert sim.reserved_sell_for(SYMBOL) == 5
        cutoff = NOW + timedelta(minutes=2)
        fills = mark(fixture, bar(cutoff, SYMBOL, low=92, closing=98))
        if skip:
            assert not fills
            assert not sim.build_report(observed_through_utc=cutoff).protection_failures
            cutoff += timedelta(minutes=1)
            fills = mark(fixture, bar(cutoff, SYMBOL, low=92, closing=98))
        (sell,) = fills
        assert sell.bar_open_time_utc >= stop.earliest_executable_time_utc
        assert sell.recognized_at_utc == cutoff and book.position_for(SYMBOL) == 0
        report = sim.build_report(observed_through_utc=cutoff)
        (interval,) = report.protection.recent_initial_intervals
        assert (
            interval.opportunity_available_at_utc == interval.opportunity_processed_at_utc == cutoff
        )
        assert interval.ended_at_utc == sell.bar_open_time_utc
        assert report.protection.max_confirmed_adverse_excursion_inr_per_share == Decimal(
            8 if skip else 0
        )
        assert report.protection.max_possible_adverse_excursion_inr_per_share == Decimal(
            8 if skip else 1
        )
    finally:
        book.close()


def test_pending_stop_cannot_support_new_risk_and_sparse_opportunity_is_distinct(tmp_path):
    from quantedge.risk import PositionRiskEvidence
    from tests.unit.test_protection_failure_recovery import market_evidence

    fixture = causal_fixture(tmp_path / "pending-stop.sqlite", activation=30)
    sim, book, _, registry, refs, _ = fixture
    try:
        mark(fixture, bar(NOW, SYMBOL, PEER))
        admit(fixture, order())
        (entry,) = mark(fixture, bar(NOW + timedelta(minutes=1), SYMBOL, PEER, volume=50))
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        when = entry.recognized_at_utc
        decision, orders = sim.submit_pretrade_checked(
            order(PEER, "other", key="pending-uncovered", at=when, quantity=5),
            policy=sim.governed_policy,
            registry=registry,
            as_of_utc=when,
            instrument_evidence=refs[PEER],
            market=market_evidence(PEER, when),
            position_risk=(
                PositionRiskEvidence(
                    market=market_evidence(SYMBOL, when),
                    quantity=5,
                    protective_stop=stop.stop_price,
                    stop_available_at_utc=stop.accepted_at_utc,
                ),
            ),
            concentration=concentration(when),
        )
        assert decision.status == DecisionStatus.REJECTED and not orders
        assert decision.checks[-1].reason == Reason.UNVERIFIED_PROTECTION
        assert book.position_for(SYMBOL) == 5 and sim.reserved_sell_for(SYMBOL) == 5
        assert not mark(fixture, bar(CLOSE, SYMBOL))
        report = sim.build_report(observed_through_utc=CLOSE)
        (interval,) = report.protection.recent_initial_intervals
        assert interval.ended_at_utc == CLOSE - timedelta(minutes=1)
        assert interval.opportunity_available_at_utc == CLOSE
        assert interval.ended_at_utc > stop.earliest_executable_time_utc
        assert not report.protection_failures
    finally:
        book.close()


def test_delayed_final_bar_values_portfolio_without_retroactive_stop(tmp_path):
    fixture = causal_fixture(tmp_path / "late-stop.sqlite")
    sim, book, monitor, *_ = fixture
    try:
        hold_one(fixture)
        final = delay(bar(CLOSE, SYMBOL, low=94, closing=94), 1)
        assert not mark(fixture, final)
        assert monitor.state().last_good.closing.marks[0].price == Decimal(94)
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        assert not stop.stop_triggered and book.position_for(SYMBOL) == 5
        next_open = OPEN + timedelta(days=1, minutes=1)
        (fill,) = mark(fixture, bar(next_open, SYMBOL, low=94, closing=94))
        assert fill.order_id == stop.order_id and fill.recognized_at_utc == next_open
    finally:
        book.close()


def test_future_close_in_higher_timeframe_cannot_reach_the_strategy_clock(tmp_path):
    fixture = causal_fixture(tmp_path / "future-close.sqlite")
    _, book, monitor, *_ = fixture
    try:
        at = NOW + timedelta(minutes=1)
        row = bar(at, SYMBOL)
        future = replace(
            row.observations[0],
            timeframe=Timeframe.D1,
            bar_close_time_utc=CLOSE,
            event_time_utc=CLOSE,
        )
        with pytest.raises(OrderExecutionError, match="fresh common"):
            mark(fixture, replace(row, observations=(future,)))
        assert monitor.state().evaluated_at_utc == OPEN
        mark(fixture, row)
        assert monitor.state().evaluated_at_utc == at
    finally:
        book.close()


def test_closing_marks_preserve_canonical_four_decimal_price(tmp_path):
    fixture = causal_fixture(tmp_path / "decimal-close.sqlite")
    _, book, monitor, *_ = fixture
    try:
        hold_one(fixture)
        final = bar(CLOSE, SYMBOL)
        row = replace(final.observations[0], close_scaled=1000001, high_scaled=1000001)
        mark(fixture, replace(final, observations=(row,)))
        state = monitor.state()
        assert state.last_good.closing.marks[0].price == Decimal("100.0001")
        assert state.valuation_valid
    finally:
        book.close()
