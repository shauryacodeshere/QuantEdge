"""Adversarial tests for owner-scoped synthetic intraday execution."""

from datetime import time, timedelta

import pytest

from quantedge.backtesting.execution_sim import GovernedIntradayPolicy, SimulationExecutionPolicy
from quantedge.backtesting.governed_replay import run_governed_replay
from quantedge.backtesting.orders import LiquidationScope, OrderExecutionError, OrderStatus
from quantedge.market_data import ExchangeCalendar
from quantedge.portfolio import IntradayEodPolicy, OrderSide, OrderType, ProductType, TimeInForce
from quantedge.risk import DecisionStatus, LossMonitor, LossStatus, Reason
from quantedge.strategies.contracts import ObservationBatch
from tests.unit.test_causal_session_governance import bar, delay
from tests.unit.test_governed_replay import (
    CLOSE,
    NOW,
    OPEN,
    PEER,
    SYMBOL,
    complete_policy,
    concentration,
    governed_fixture,
    mark,
    order,
)
from tests.unit.test_owner_selective_lots import carried_sell
from tests.unit.test_portfolio_loss_controls import calendar_entries
from tests.unit.test_pretrade_risk import strategy_budget

MINUTE = timedelta(minutes=1)
INTRADAY = ProductType.INTRADAY
DELIVERY = ProductType.DELIVERY


def intraday_fixture(path, *, hook=None, calendar=None, activation=0):
    base = complete_policy()
    policy = base.model_validate(
        base.model_dump()
        | {
            "max_market_age_seconds": 120,
            "loss": base.loss.model_dump() | {"closing_grace_seconds": 5},
            "allocation": base.allocation.model_dump()
            | {
                "strategies": (
                    strategy_budget("fixture", product="INTRADAY"),
                    strategy_budget("other", product="INTRADAY"),
                    strategy_budget("delivery"),
                ),
            },
        }
    )
    return governed_fixture(
        path,
        hook=hook,
        calendar=calendar,
        policy=policy,
        owner_selective_lots=True,
        accounting_options={
            "schema_version": "1.2.0",
            "owner_selective_products": True,
            "intraday_eod_policy": IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR,
            "intraday_square_off_lead_minutes": 3,
        },
        execution_policy=SimulationExecutionPolicy(
            schema_version="1.1.0",
            governed_intraday=GovernedIntradayPolicy(
                entry_cutoff_minutes=4, square_off_lead_minutes=3
            ),
            protection_activation_delay_seconds=activation,
        ),
    )


def entry(owner, *, at=NOW, name=SYMBOL, key=None, quantity=5, stop="95"):
    return order(
        name,
        owner,
        at=at,
        key=owner if key is None else key,
        quantity=quantity,
        stop=stop,
        product=DELIVERY if owner == "delivery" else INTRADAY,
    )


def clock(at):
    return ObservationBatch(
        decision_time_utc=at, earliest_executable_time_utc=at, is_warmup=False, observations=()
    )


def replay(fixture, tape, owners=("fixture", "other"), callback=None):
    sim, _, monitor, registry, refs, calendar = fixture

    def propose(batch):
        if callback is not None:
            callback(batch)
        return (
            tuple(entry(owner, at=batch.decision_time_utc) for owner in owners)
            if batch is tape[0]
            else ()
        )

    return run_governed_replay(
        sim,
        calendar=calendar,
        registry=registry,
        instruments=refs,
        loss_monitor=monitor,
        batches=tape,
        propose=propose,
        concentration=concentration,
    )


def near_close(close=CLOSE):
    return close - 6 * MINUTE


def scenario_bars(close=CLOSE, *, low=99):
    start = near_close(close)
    return (
        bar(start, SYMBOL),
        bar(start + MINUTE, SYMBOL, volume=200),
        bar(close - 3 * MINUTE, SYMBOL, low=low),
    )


def test_guarded_admission_requires_complete_policy_and_product_ownership(tmp_path):
    fixture = intraday_fixture(tmp_path / "product.sqlite")
    sim, book, _, registry, *_ = fixture
    try:
        with pytest.raises(OrderExecutionError, match="complete risk admission"):
            sim.submit_intent(entry("fixture").intent, registry=registry)
        result = replay(fixture, scenario_bars(), owners=("fixture", "delivery"))
        assert all(decision.status == DecisionStatus.APPROVED for decision in result.decisions)
        assert book.position_ledger.get_position(SYMBOL).product_type is None
        assert {
            lot.product_type for lot in book.position_ledger.get_position(SYMBOL).open_lots
        } == {INTRADAY, DELIVERY}
        with pytest.raises(OrderExecutionError, match="verified ownership"):
            sim.submit_intent(carried_sell("fixture", 5, at=CLOSE - 3 * MINUTE), registry=registry)
    finally:
        book.close()


@pytest.mark.parametrize("offset", [4, 3, 0])
def test_intraday_entry_cutoff_is_inclusive_for_denial(tmp_path, offset):
    fixture = intraday_fixture(tmp_path / "cutoff.sqlite")
    _, book, *_ = fixture
    try:
        at = CLOSE - offset * MINUTE
        result = replay(fixture, (bar(at, SYMBOL),), owners=("fixture",))
        (decision,) = result.decisions
        assert decision.status == DecisionStatus.REJECTED
        if offset:
            assert decision.checks[-1].reason == Reason.INTRADAY_ENTRY_WINDOW_CLOSED
        assert not result.execution.final_orders
    finally:
        book.close()


def test_pending_buy_cannot_fill_at_entry_cutoff(tmp_path):
    fixture = intraday_fixture(tmp_path / "cutoff-fill.sqlite")
    _, book, *_ = fixture
    try:
        at = CLOSE - 5 * MINUTE
        result = replay(fixture, (bar(at, SYMBOL), bar(at + MINUTE, SYMBOL)), owners=("fixture",))
        assert result.decisions[0].status == DecisionStatus.APPROVED
        assert not result.execution.fills
        assert result.execution.final_orders[0].status == OrderStatus.CANCELLED
        assert book.cash_ledger.reserved_cash == 0
    finally:
        book.close()


@pytest.mark.parametrize("mixed", [False, True])
def test_multi_owner_square_off_preserves_products_and_reconciles(tmp_path, mixed):
    fixture = intraday_fixture(tmp_path / "square.sqlite")
    sim, book, *_ = fixture
    try:
        owners = ("fixture", "other", "delivery") if mixed else ("fixture", "other")
        tape = (
            *scenario_bars(),
            bar(CLOSE - 2 * MINUTE, SYMBOL, closing=102, volume=200),
            bar(CLOSE - MINUTE, SYMBOL, closing=102),
            bar(CLOSE, SYMBOL, closing=102),
        )
        result = replay(fixture, tape, owners=owners)
        report = book.build_report(final_as_of_utc=CLOSE)
        assert len(result.execution.fills) == len(owners) + 2
        sells = {
            order.strategy_id: order
            for order in result.execution.final_orders
            if order.side == OrderSide.SELL and order.order_type == OrderType.MARKET
        }
        assert set(sells) == {"fixture", "other"}
        assert all(
            order.product_type == INTRADAY
            and order.time_in_force == TimeInForce.DAY
            and order.created_at_utc == CLOSE - 3 * MINUTE
            for order in sells.values()
        )
        assert all(order.status == OrderStatus.FILLED for order in sells.values())
        assert book.position_for(SYMBOL) == (5 if mixed else 0)
        assert sim.reserved_sell_for(SYMBOL) == (5 if mixed else 0)
        assert sum(row.quantity for row in report.owner_positions) == book.position_for(SYMBOL)
        equity = result.final_equity
        assert (
            sum(row.net_realized_pnl for row in report.owner_positions) == equity.net_realized_pnl
        )
        assert sum(row.cumulative_fees for row in report.owner_positions) == (
            equity.cumulative_transaction_costs
        )
        assert equity.total_equity == equity.cash_balance + equity.positions_market_value
        assert {event.status for event in result.execution.liquidation_events} == {"exit_pending"}
    finally:
        book.close()


def test_partial_square_off_and_subsequent_completion(tmp_path):
    fixture = intraday_fixture(tmp_path / "partial.sqlite")
    sim, book, *_ = fixture
    try:
        partial_at = CLOSE - 2 * MINUTE
        final_at = CLOSE - MINUTE
        one = entry("fixture", at=near_close(), quantity=10)
        observed = []
        tape = (*scenario_bars(), bar(partial_at, SYMBOL, volume=50), bar(final_at, SYMBOL))

        def propose(batch):
            if batch is tape[0]:
                return (one,)
            if batch.decision_time_utc == partial_at:
                observed.append((book.position_for(SYMBOL), sim.reserved_sell_for(SYMBOL)))
            return ()

        _, _, monitor, registry, refs, calendar = fixture
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=refs,
            loss_monitor=monitor,
            batches=tape,
            propose=propose,
            concentration=concentration,
        )
        assert observed == [(5, 5)]
        assert [fill.quantity for fill in result.execution.fills] == [10, 5, 5]
        assert book.position_for(SYMBOL) == sim.reserved_sell_for(SYMBOL) == 0
    finally:
        book.close()


@pytest.mark.parametrize("closing_case", ["zero", "missing", "delayed"])
def test_unresolved_close_has_no_fictional_fills_or_rollover(tmp_path, closing_case):
    fixture = intraday_fixture(tmp_path / f"{closing_case}.sqlite")
    sim, book, monitor, *_ = fixture
    try:
        final = {
            "zero": bar(CLOSE, SYMBOL, volume=0),
            "missing": clock(CLOSE),
            "delayed": delay(bar(CLOSE, SYMBOL, low=90), 1),
        }[closing_case]
        next_day = bar(OPEN + timedelta(days=1) + MINUTE, SYMBOL, low=80)
        result = replay(fixture, (*scenario_bars(), final, next_day), owners=("fixture",))
        assert len(result.execution.fills) == 1
        assert sim.intraday_rollover_failed and result.intraday_rollover_blocked
        assert book.position_for(SYMBOL) == 5
        assert sim.reserved_sell_for(SYMBOL) == 0
        assert result.final_loss.status == LossStatus.EMERGENCY_HALT
        assert monitor.state().status == LossStatus.EMERGENCY_HALT
        terminal = result.execution.liquidation_events[-1]
        assert terminal.status == "unresolved_exposure" and terminal.quantity == 5
        assert terminal.reserved_quantity == 0 and terminal.unprotected_quantity == 5
        if closing_case == "delayed":
            assert result.final_loss.last_good.closing.economic_at_utc == CLOSE
    finally:
        book.close()


@pytest.mark.parametrize("scoped", [False, True])
def test_authorized_emergency_coordinates_owner_orders_and_keeps_halt(tmp_path, scoped):
    fixture = intraday_fixture(tmp_path / "emergency.sqlite")
    sim, book, monitor, registry, *_ = fixture
    selected = (
        LiquidationScope(strategy_id="fixture", instrument_id=SYMBOL, product_type=INTRADAY),
    )
    try:
        tape = (
            bar(NOW, SYMBOL),
            bar(NOW + MINUTE, SYMBOL, volume=200),
            bar(NOW + 2 * MINUTE, SYMBOL, volume=200),
        )

        def command(batch):
            if batch is tape[1]:
                assert sim.reserved_sell_for(SYMBOL) == 15
                with pytest.raises(OrderExecutionError, match="authorized"):
                    sim.coordinate_emergency_liquidation(
                        at=batch.decision_time_utc,
                        operator_id="unauthorized",
                        detail="risk reduction",
                        registry=registry,
                    )
                sim.coordinate_emergency_liquidation(
                    at=batch.decision_time_utc,
                    operator_id="research-owner",
                    detail="risk reduction",
                    registry=registry,
                    scope=selected if scoped else None,
                )
                assert sim.reserved_sell_for(SYMBOL) == 15

        result = replay(fixture, tape, owners=("fixture", "other", "delivery"), callback=command)
        assert result.final_loss.status == LossStatus.EMERGENCY_HALT
        assert monitor.state().status == LossStatus.EMERGENCY_HALT
        restarted = LossMonitor(
            tmp_path / "emergency.sqlite", sim.governed_policy, monitor.portfolio_id
        )
        assert restarted.state() == result.final_loss
        assert any(state.event == "manual_halt" for state in result.loss_transitions)
        assert book.position_for(SYMBOL) == (10 if scoped else 0)
        assert sim.reserved_sell_for(SYMBOL) == (10 if scoped else 0)
        assert len(result.execution.fills) == (4 if scoped else 6)
        assert {o.strategy_id for o in sim.active_orders_snapshot(SYMBOL)} == (
            {"delivery", "other"} if scoped else set()
        )
    finally:
        book.close()


@pytest.mark.parametrize(
    "fault_stage", ["after_governed_cancellation", "after_governed_liquidation_reservation"]
)
def test_square_off_failure_rolls_back_to_owner_stop_and_blocks_exposure(tmp_path, fault_stage):
    armed = False

    def fault(stage):
        nonlocal armed
        if armed and stage == fault_stage:
            armed = False
            raise RuntimeError("injected handoff failure")

    fixture = intraday_fixture(tmp_path / "failure.sqlite", hook=fault)
    sim, book, _, _, *_ = fixture
    try:
        tape = scenario_bars()

        def arm(batch):
            nonlocal armed
            if batch is tape[1]:
                armed = True

        result = replay(fixture, tape, owners=("fixture",), callback=arm)
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        assert stop.status == OrderStatus.TRIGGER_PENDING
        assert stop.remaining_quantity == book.position_for(SYMBOL) == sim.reserved_sell_for(SYMBOL)
        assert result.final_loss.status == LossStatus.EMERGENCY_HALT
        assert result.execution.entry_controls_faulted
        assert [e.status for e in result.execution.liquidation_events] == [
            "cancellation_failed"
            if fault_stage == "after_governed_cancellation"
            else "replacement_failed",
            "unresolved_exposure",
        ]
    finally:
        book.close()


def test_shortened_session_calendar_and_holiday(tmp_path):
    days = calendar_entries()
    first = days[0]
    early_close = CLOSE - timedelta(hours=2)
    calendar = ExchangeCalendar.from_entries(
        (
            first.model_copy(
                update={"session": first.session.model_copy(update={"local_close": time(13, 30)})}
            ),
            *days[1:],
        )
    )
    fixture = intraday_fixture(tmp_path / "short.sqlite", calendar=calendar)
    _, book, *_ = fixture
    try:
        tape = (
            *scenario_bars(early_close),
            bar(early_close - 2 * MINUTE, SYMBOL),
            bar(early_close - MINUTE, SYMBOL),
            bar(early_close, SYMBOL),
        )
        result = replay(fixture, tape, owners=("fixture",))
        assert result.execution.liquidation_events[0].scheduled_close_utc == early_close
        assert len(result.execution.fills) == 2 and not book.position_for(SYMBOL)
        holiday = OPEN + timedelta(days=5) + MINUTE
        assert not mark(fixture, bar(holiday, PEER))
    finally:
        book.close()


def test_delayed_protection_and_competing_owner_exit_cannot_oversell(tmp_path):
    fixture = intraday_fixture(tmp_path / "competing.sqlite", activation=30)
    sim, book, _, registry, *_ = fixture
    try:
        tape = (*scenario_bars(), bar(CLOSE - 2 * MINUTE, SYMBOL), bar(CLOSE - MINUTE, SYMBOL))

        def compete(batch):
            if batch is tape[1]:
                sell = carried_sell("fixture", 5, at=batch.decision_time_utc)
                sell = sell.model_copy(
                    update={
                        "product_type": INTRADAY,
                        "legs": (
                            sell.legs[0].model_copy(update={"time_in_force": TimeInForce.DAY}),
                        ),
                    }
                )
                (rejected,) = sim.submit_intent(sell, registry=registry)
                assert rejected.status == OrderStatus.REJECTED

        result = replay(fixture, tape, owners=("fixture",), callback=compete)
        assert len(result.execution.fills) == 2 and not book.position_for(SYMBOL)
        (stop,) = [
            o for o in result.execution.final_orders if o.order_type == OrderType.STOP_MARKET
        ]
        assert stop.earliest_executable_time_utc - stop.created_at_utc == timedelta(seconds=30)
        assert stop.status == OrderStatus.CANCELLED
    finally:
        book.close()


def test_same_owner_scale_in_stays_blocked_under_mixed_product_policy(tmp_path):
    fixture = intraday_fixture(tmp_path / "scale-in.sqlite")
    sim, book, monitor, registry, refs, calendar = fixture
    try:
        tape = (bar(NOW, SYMBOL), bar(NOW + MINUTE, SYMBOL), bar(NOW + 2 * MINUTE, SYMBOL))
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=refs,
            loss_monitor=monitor,
            batches=tape,
            concentration=concentration,
            propose=lambda batch: (
                (entry("fixture", at=batch.decision_time_utc, key=f"attempt-{index}"),)
                if (index := tape.index(batch)) < 2
                else ()
            ),
        )
        assert [decision.status for decision in result.decisions] == [
            DecisionStatus.APPROVED,
            DecisionStatus.REJECTED,
        ]
        assert result.decisions[1].checks[-1].reason == Reason.STRATEGY_OWNERSHIP_CONFLICT
        assert len(result.execution.fills) == 1 and book.position_for(SYMBOL) == 5
    finally:
        book.close()


def test_square_off_never_reuses_bar_that_opened_before_handoff(tmp_path):
    fixture = intraday_fixture(tmp_path / "late-handoff.sqlite")
    _, book, *_ = fixture
    try:
        tape = (
            *scenario_bars()[:2],
            delay(scenario_bars()[2], 1),
            bar(CLOSE - 2 * MINUTE, SYMBOL),
            bar(CLOSE - MINUTE, SYMBOL),
        )
        result = replay(fixture, tape, owners=("fixture",))
        buy, sell = result.execution.fills
        assert buy.side == OrderSide.BUY and sell.side == OrderSide.SELL
        assert sell.bar_open_time_utc == CLOSE - 2 * MINUTE
        assert book.position_for(SYMBOL) == 0
    finally:
        book.close()


def test_missing_close_and_timer_ticks_stop_before_next_session(tmp_path):
    fixture = intraday_fixture(tmp_path / "missing-timer.sqlite")
    _, book, *_ = fixture
    try:
        result = replay(
            fixture,
            (*scenario_bars()[:2], bar(OPEN + timedelta(days=1) + MINUTE, SYMBOL)),
            owners=("fixture",),
        )
        assert result.intraday_rollover_blocked
        assert result.execution.liquidation_events[-1].scheduled_close_utc == CLOSE
        assert result.execution.liquidation_events[-1].at_utc == OPEN + timedelta(days=1) + MINUTE
        assert result.final_loss.status == LossStatus.EMERGENCY_HALT
        assert book.position_for(SYMBOL) == 5
    finally:
        book.close()


def test_emergency_cancels_pending_buy_before_submitting_owner_exit(tmp_path):
    from tests.unit.test_governed_replay import admit

    fixture = intraday_fixture(tmp_path / "pending-halt.sqlite")
    sim, book, _, registry, *_ = fixture
    try:
        mark(fixture, bar(NOW, SYMBOL))
        assert admit(fixture, entry("fixture"))[0].status == DecisionStatus.APPROVED
        assert book.cash_ledger.reserved_cash > 0
        sim.coordinate_emergency_liquidation(
            at=NOW,
            operator_id="research-owner",
            detail="cancel pending",
            registry=registry,
        )
        assert not mark(fixture, bar(NOW + MINUTE, SYMBOL))
        assert book.cash_ledger.reserved_cash == 0
        assert sim.build_report().final_orders[0].status == OrderStatus.CANCELLED
    finally:
        book.close()


def test_owner_can_replace_stop_with_causal_day_exit_and_reconcile_net_pnl(tmp_path):
    fixture = intraday_fixture(tmp_path / "voluntary.sqlite")
    sim, book, _, registry, *_ = fixture
    try:
        tape = (
            bar(NOW, SYMBOL),
            bar(NOW + MINUTE, SYMBOL),
            bar(NOW + 2 * MINUTE, SYMBOL, closing=101),
        )

        def voluntary_exit(batch):
            if batch is tape[1]:
                sell = carried_sell("fixture", 5, at=batch.decision_time_utc)
                sell = sell.model_copy(
                    update={
                        "product_type": INTRADAY,
                        "legs": (
                            sell.legs[0].model_copy(update={"time_in_force": TimeInForce.DAY}),
                        ),
                    }
                )
                order = sim.replace_governed_stop(
                    sell, registry=registry, at=batch.decision_time_utc
                )
                assert order.earliest_executable_time_utc == batch.decision_time_utc

        result = replay(fixture, tape, owners=("fixture",), callback=voluntary_exit)
        assert [f.side for f in result.execution.fills] == [OrderSide.BUY, OrderSide.SELL]
        equity = result.final_equity
        assert equity.positions_market_value == equity.unsettled_cash == equity.reserved_cash == 0
        assert equity.net_realized_pnl == -equity.cumulative_transaction_costs
        assert equity.cash_balance == equity.total_equity == 10000 + equity.net_realized_pnl
    finally:
        book.close()
