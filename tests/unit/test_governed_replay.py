"""Offline execution controls under the complete research policy."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from enum import StrEnum

import pytest

from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.governed_replay import run_governed_replay
from quantedge.backtesting.orders import OrderExecutionError, OrderStatus
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    ExchangeCalendar,
    InstrumentRegistry,
    Timeframe,
)
from quantedge.portfolio import OrderSide
from quantedge.risk import ConcentrationEvidence, DecisionStatus, LossMonitor, LossStatus, Reason
from quantedge.strategies.contracts import CandleObservation, ObservationBatch
from tests.unit.test_portfolio_loss_controls import (
    CLOSE,
    OPEN,
    PORTFOLIO,
    calendar_entries,
    loss_policy,
)
from tests.unit.test_pretrade_risk import (
    NOW,
    SYMBOL,
    allocated_proposal,
    allocation_policy,
    concentration_policy,
    context,
    history,
    instrument,
    sector,
)

PEER = "NSE_EQ_PEER"


def complete_policy():
    base = allocation_policy(base=concentration_policy(sector_cap="0.55", correlated_cap="0.27"))
    return base.model_validate(
        base.model_dump()
        | {
            "schema_version": "1.4.0",
            "loss": loss_policy(
                drawdown_warning_fraction="0.005",
                drawdown_review_fraction="0.01",
                drawdown_halt_fraction="0.02",
                max_valuation_age_seconds=120,
            ).loss,
        }
    )


def governed_fixture(
    path,
    hook=None,
    *,
    names=(SYMBOL, PEER),
    policy=None,
    capital=Decimal(10000),
    slippage_reserve=Decimal(25),
    execution_policy=None,
    owner_selective_lots=False,
    accounting_options=None,
    calendar=None,
):
    from quantedge.portfolio import (
        AccountingPolicy,
        FeeScheduleRegistry,
        PortfolioAccountant,
        PositionSizingPolicy,
        TransactionCostEngine,
        build_synthetic_nse_equity_fee_schedule,
    )

    book = PortfolioAccountant(
        policy=AccountingPolicy(
            initial_capital=capital,
            portfolio_id=PORTFOLIO,
            slippage_reserve_bps=slippage_reserve,
            owner_selective_lots=owner_selective_lots,
            **(accounting_options or {}),
        ),
        sizing_policy=PositionSizingPolicy(max_single_position_pct=Decimal(1))
        if capital != 10000
        else None,
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=OPEN,
    )
    calendar = calendar or ExchangeCalendar.from_entries(calendar_entries())
    policy = policy or complete_policy()
    monitor = LossMonitor.initialize(
        path,
        policy,
        book.latest_equity_snapshot,
        at=OPEN,
        calendar=calendar,
    )
    sim = OhlcExecutionSimulator(
        policy=execution_policy,
        accountant=book,
        loss_monitor=monitor,
        governed_policy=policy,
        _commit_fault_hook=hook,
    )
    names = tuple(
        instrument().model_copy(update={"instrument_id": name, "symbol": name}) for name in names
    )
    reference = context(allocated_proposal()).instrument
    instruments = {
        row.instrument_id: reference.model_copy(update={"instrument": row}) for row in names
    }
    registry = InstrumentRegistry.from_instruments(names)
    return sim, book, monitor, registry, instruments, calendar


def order(name=SYMBOL, strategy="fixture", *, key="entry", at=NOW, quantity=15, **kwargs):
    candidate = allocated_proposal(
        strategy, key=key, quantity=quantity, time_in_force="IOC", **kwargs
    )
    entry = candidate.intent
    leg = entry.legs[0].model_copy(update={"instrument_id": name})
    return candidate.model_copy(
        update={
            "intent": entry.model_copy(
                update={
                    "legs": (leg,),
                    "event_time_utc": at,
                    "processing_time_utc": at,
                    "earliest_executable_time_utc": at,
                }
            )
        }
    )


def batch(at, *specs, delayed=False):
    observations = []
    close = at - timedelta(minutes=int(delayed))
    for name, opening, low, closing, volume in specs:
        observations.append(
            CandleObservation(
                instrument_id=name,
                timeframe=Timeframe.M1,
                bar_open_time_utc=close - timedelta(minutes=1),
                bar_close_time_utc=close,
                event_time_utc=close,
                availability_time_utc=at,
                effective_availability_time_utc=at,
                availability_source=AvailabilitySource.OBSERVED,
                source="synthetic",
                adjustment_status=AdjustmentStatus.RAW,
                open_scaled=opening * 10000,
                high_scaled=max(opening, closing) * 10000,
                low_scaled=low * 10000,
                close_scaled=closing * 10000,
                volume=volume,
                is_complete=True,
                quality_flags=(),
                sequence_number=len(observations),
            )
        )
    return ObservationBatch(
        decision_time_utc=at,
        earliest_executable_time_utc=at,
        is_warmup=False,
        observations=tuple(observations),
    )


def concentration(at):
    values = (0.01, -0.01, 0.02, -0.02)
    return ConcentrationEvidence(
        classifications=(sector(SYMBOL), sector(PEER)),
        histories=(history(SYMBOL, values, cutoff=at), history(PEER, values, cutoff=at)),
    )


def admit(fixture, candidate):
    sim, _, _, registry, instruments, _ = fixture
    at = candidate.intent.processing_time_utc
    name = candidate.intent.legs[0].instrument_id
    price = context(candidate).market.model_copy(
        update={
            "instrument_id": name,
            "event_at_utc": at,
            "available_at_utc": at,
        }
    )
    return sim.submit_pretrade_checked(
        candidate,
        policy=sim.governed_policy,
        registry=registry,
        as_of_utc=at,
        instrument_evidence=instruments[name],
        market=price,
        concentration=concentration(at),
    )


def mark(fixture, observations):
    sim, _, _, registry, _, calendar = fixture
    return sim.process_observation_batch(observations, registry=registry, calendar=calendar)


def test_raw_route_and_incomplete_policy_cannot_admit_governed_entry(tmp_path):
    fixture = governed_fixture(tmp_path / "scope.sqlite")
    sim, book, monitor, registry, _, _ = fixture
    try:
        with pytest.raises(OrderExecutionError, match="complete risk admission"):
            sim.submit_intent(order().intent, registry=registry, as_of_utc=NOW)
        with pytest.raises(OrderExecutionError, match="full policy"):
            OhlcExecutionSimulator(
                accountant=book, loss_monitor=monitor, governed_policy=loss_policy()
            )
        with pytest.raises(OrderExecutionError, match="single reserved stop"):
            sim.submit_protective_exit_pair(
                stop_intent=order().intent, target_intent=order().intent, registry=registry
            )
        assert book.cash_ledger.reserved_cash == 0
    finally:
        book.close()


def test_atomic_admission_rolls_back_then_competing_threads_reserve_once(tmp_path):
    pending_error = ["after_governed_reservation"]

    def fault(stage):
        if pending_error and stage == pending_error[0]:
            pending_error.clear()
            raise RuntimeError("injected reservation failure")

    fixture = governed_fixture(tmp_path / "atomic.sqlite", fault)
    sim, book, _, _, _, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 100, 100, 100)))
        with pytest.raises(RuntimeError, match="injected"):
            admit(fixture, order())
        assert book.cash_ledger.reserved_cash == 0
        assert not sim.active_orders_snapshot(SYMBOL)
        with ThreadPoolExecutor(max_workers=2) as pool:
            attempts = tuple(pool.map(lambda key: admit(fixture, order(key=key)), ("one", "two")))
        assert sum(bool(orders) for _, orders in attempts) == 1
        assert sum(row.status == DecisionStatus.REJECTED for row, _ in attempts) == 1
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


def test_halt_invalidates_pending_orders_and_cancel_failure_preserves_reservation(tmp_path):
    faults = []

    def fault(stage):
        if stage in faults:
            raise RuntimeError("injected cancellation failure")

    fixture = governed_fixture(tmp_path / "halt.sqlite", fault)
    sim, book, monitor, _, _, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 100, 100, 100)))
        _, (pending,) = admit(fixture, order())
        reservation = book.cash_ledger.reserved_cash
        monitor.emergency_halt(at=NOW, detail="stress event")
        faults.append("after_governed_cancellation")
        with pytest.raises(RuntimeError, match="injected"):
            sim.cancel_loss_halt_buys(at=NOW)
        assert sim.active_orders_snapshot(SYMBOL) == (pending,)
        assert book.cash_ledger.reserved_cash == reservation
        faults.clear()
        assert not mark(fixture, batch(NOW + timedelta(minutes=1), (SYMBOL, 100, 100, 100, 100)))
        assert book.cash_ledger.reserved_cash == 0
        assert sim.cancel_loss_halt_buys(at=NOW + timedelta(minutes=1)) == ()
        restored = LossMonitor.restore(tmp_path / "halt.sqlite", sim.governed_policy, PORTFOLIO)
        assert restored.state().status == LossStatus.EMERGENCY_HALT
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


def test_delayed_partial_buy_protects_only_recognized_shares_and_ownership(tmp_path):
    fixture = governed_fixture(
        tmp_path / "partial.sqlite",
        policy=complete_policy().model_copy(
            update={"max_market_age_seconds": 120},
        ),
    )
    sim, book, _, registry, _, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 100, 100, 100)))
        _, (entry,) = admit(fixture, order())
        at = NOW + timedelta(minutes=2)
        (fill,) = mark(fixture, batch(at, (SYMBOL, 100, 92, 100, 50), delayed=True))
        assert fill.quantity == 5 and fill.recognized_at_utc == at
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        assert stop.side == OrderSide.SELL and stop.remaining_quantity == 5
        assert stop.earliest_executable_time_utc == at
        assert book.cash_ledger.reserved_cash == 0
        assert [
            o.status for o in sim.build_report().final_orders if o.order_id == entry.order_id
        ] == [
            OrderStatus.CANCELLED,
        ]
        trespass = order(strategy="other", side="SELL", stop=None, quantity=5, at=at).intent
        with pytest.raises(OrderExecutionError, match="ownership"):
            sim.submit_intent(trespass, registry=registry, as_of_utc=at)
        assert not mark(
            fixture, batch(at + timedelta(minutes=1), (SYMBOL, 93, 91, 100, 100), delayed=True)
        )
        (exit_fill,) = mark(
            fixture, batch(at + timedelta(minutes=2), (SYMBOL, 70, 67, 72, 100), delayed=True)
        )
        assert exit_fill.quantity == 5 and exit_fill.execution_price == 70
        assert book.position_for(SYMBOL) == 0
        assert (
            sim.build_report(
                observed_through_utc=at + timedelta(minutes=2)
            ).protection.max_initial_exposure_microseconds
            == 120_000_000
        )
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


class StressScenario(StrEnum):
    SPARSE = "sparse"
    INTERMEDIATE = "intermediate_zero_delay"
    DELAYED = "intermediate_60s_delay"

    @property
    def idle_batches(self) -> int:
        return 0 if self == self.SPARSE else 250

    @property
    def processing_delay_minutes(self) -> int:
        return int(self == self.DELAYED)


def stress_observations(scenario: StressScenario):
    delay = scenario.processing_delay_minutes
    return (
        batch(NOW, (SYMBOL, 100, 100, 100, 100), (PEER, 100, 100, 100, 100)),
        batch(
            NOW + timedelta(minutes=1 + delay),
            (SYMBOL, 100, 91, 100, 50),
            (PEER, 100, 99, 100, 100),
            delayed=bool(delay),
        ),
        *(
            batch(
                NOW + timedelta(minutes=2 + delay + i),
                (SYMBOL, 100, 99, 100, 100),
                (PEER, 100, 99, 100, 100),
                delayed=bool(delay),
            )
            for i in range(scenario.idle_batches)
        ),
        batch(CLOSE, (SYMBOL, 100, 99, 100, 100), (PEER, 100, 99, 100, 100)),
        batch(
            OPEN + timedelta(days=1, minutes=1),
            (SYMBOL, 40, 35, 50, 100),
            (PEER, 110, 100, 120, 100),
        ),
    )


def simulate_stress(path, *, scenario: StressScenario):
    policy = complete_policy()
    if scenario.processing_delay_minutes:
        policy = policy.model_copy(update={"max_market_age_seconds": 120})
    sim, book, monitor, registry, instruments, calendar = governed_fixture(path, policy=policy)
    try:
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=instruments,
            loss_monitor=monitor,
            batches=stress_observations(scenario),
            concentration=concentration,
            propose=lambda observed: (
                (
                    order(),
                    order(PEER, "other", key="peer", quantity=20),
                    order(PEER, "unconfigured", key="unconfigured"),
                )
                if observed.decision_time_utc == NOW
                else ()
            ),
        )
        return result, book.build_report(final_as_of_utc=OPEN + timedelta(days=1, minutes=1))
    finally:
        book.close()


def test_integrated_crash_has_repeatable_results_and_market_loss_above_stop_budget(tmp_path):
    one, _ = simulate_stress(tmp_path / "one.sqlite", scenario=StressScenario.SPARSE)
    two, _ = simulate_stress(tmp_path / "two.sqlite", scenario=StressScenario.SPARSE)
    assert one.replay_sha256 == two.replay_sha256
    assert one.final_loss.reason == Reason.LOSS_DRAWDOWN_REVIEW
    assert [result.status for result in one.decisions] == [
        DecisionStatus.APPROVED,
        DecisionStatus.REDUCED,
        DecisionStatus.REJECTED,
    ]
    buy, peer, sell = one.execution.fills
    assert peer.instrument_id == PEER and peer.quantity == 10
    assert buy.quantity == sell.quantity == 5 and sell.execution_price == 40
    assert (buy.execution_price - sell.execution_price) * sell.quantity > buy.quantity * 5
    assert one.final_equity.net_realized_pnl < -300
    assert one.execution.protection.max_possible_adverse_excursion_inr_per_share >= 9


@pytest.mark.parametrize(
    "trigger", ["quote_changed", "missing_interval", "price_overrun", "journal"]
)
def test_outstanding_buy_fails_closed_on_changed_or_missing_evidence(tmp_path, trigger):
    import sqlite3

    from quantedge.portfolio import MarketValuationQuote
    from quantedge.risk import LossControlError

    path = tmp_path / "stale.sqlite"
    fixture = governed_fixture(path)
    sim, book, _, _, _, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 100, 100, 100)))
        _, (pending,) = admit(fixture, order())
        at = NOW + timedelta(minutes=1)
        next_bar = batch(at, (SYMBOL, 100, 100, 100, 100))
        if trigger == "quote_changed":
            book.update_market_quotes(
                (
                    MarketValuationQuote(
                        instrument_id=SYMBOL, price=Decimal(101), observed_at_utc=NOW
                    ),
                )
            )
        elif trigger == "missing_interval":
            next_bar = batch(at, (PEER, 100, 100, 100, 100))
        elif trigger == "price_overrun":
            next_bar = batch(at, (SYMBOL, 105, 100, 101, 100))
        elif trigger == "journal":
            with sqlite3.connect(path) as conn:
                conn.execute("UPDATE loss_states SET sha = 'corrupt' WHERE seq = 1")
        if trigger == "journal":
            with pytest.raises(LossControlError):
                mark(fixture, next_bar)
        else:
            assert not mark(fixture, next_bar)
        result = sim.build_report()
        (cancelled,) = [row for row in result.final_orders if row.order_id == pending.order_id]
        assert cancelled.status == OrderStatus.CANCELLED
        assert not result.fills
        assert not book.cash_ledger.reserved_cash
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


def test_protection_cannot_be_cancelled_directly_and_replacement_is_owner_checked(tmp_path):
    fixture = governed_fixture(tmp_path / "protection.sqlite")
    sim, book, _, registry, _, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 100, 100, 100)))
        admit(fixture, order(quantity=5))
        at = NOW + timedelta(minutes=1)
        mark(fixture, batch(at, (SYMBOL, 100, 100, 100, 100)))
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        with pytest.raises(OrderExecutionError, match="replacement"):
            sim.cancel_order(stop.order_id, at_utc=at)
        outsider = order(strategy="other", key="manual", at=at, side="SELL", stop=None, quantity=5)
        with pytest.raises(OrderExecutionError, match="owner"):
            sim.replace_governed_stop(outsider.intent, registry=registry, at=at)
        own = order(key="owned_exit", at=at, side="SELL", stop=None, quantity=5).intent
        from quantedge.portfolio import TimeInForce

        own = own.model_copy(
            update={"legs": (own.legs[0].model_copy(update={"time_in_force": TimeInForce.GTC}),)}
        )
        replacement = sim.replace_governed_stop(own, registry=registry, at=at)
        assert sim.active_orders_snapshot(SYMBOL) == (replacement,)
        assert book.position_ledger.reserved_sell_for(SYMBOL) == 5
        (fill,) = mark(fixture, batch(at + timedelta(minutes=1), (SYMBOL, 98, 98, 100, 100)))
        assert fill.order_id == replacement.order_id and book.position_for(SYMBOL) == 0
    finally:
        book.close()


def test_crash_automatically_cancels_unmatched_peer_buy_and_preserves_held_stop(tmp_path):
    sim, book, monitor, registry, instruments, calendar = governed_fixture(
        tmp_path / "auto-halt.sqlite"
    )
    try:
        ticks = (
            batch(NOW, (SYMBOL, 100, 100, 100, 100), (PEER, 100, 100, 100, 100)),
            batch(
                NOW + timedelta(minutes=1), (SYMBOL, 100, 100, 100, 100), (PEER, 100, 100, 100, 100)
            ),
            batch(NOW + timedelta(minutes=2), (SYMBOL, 60, 55, 65, 0)),
        )

        def proposals(observed):
            if observed.decision_time_utc == NOW:
                return (order(quantity=10),)
            if observed.decision_time_utc == NOW + timedelta(minutes=1):
                return (
                    order(PEER, "other", key="second", at=observed.decision_time_utc, quantity=5),
                )
            return ()

        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=instruments,
            loss_monitor=monitor,
            batches=ticks,
            propose=proposals,
            concentration=concentration,
        )
        assert result.final_loss.reason == Reason.LOSS_DRAWDOWN_HALT
        (cancelled,) = [o for o in result.execution.final_orders if o.instrument_id == PEER]
        assert cancelled.status == OrderStatus.CANCELLED
        assert cancelled.rejection_reason == "PORTFOLIO_LOSS_HALT"
        (stop,) = sim.active_orders_snapshot(SYMBOL)
        assert stop.remaining_quantity == 10 and book.position_for(SYMBOL) == 10
        assert book.cash_ledger.reserved_cash == 0
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


def test_fill_transaction_fault_keeps_ledger_and_denies_later_execution(tmp_path):
    faults = []

    def fault(stage):
        if stage in faults:
            raise RuntimeError("injected fill commit failure")

    fixture = governed_fixture(tmp_path / "fill.sqlite", fault)
    sim, book, _, _, _, _ = fixture
    try:
        mark(fixture, batch(NOW, (SYMBOL, 100, 100, 100, 100)))
        _, (initial,) = admit(fixture, order())
        reserved = book.cash_ledger.reserved_cash
        faults.append("before_machine_fill")
        with pytest.raises(RuntimeError, match="injected fill"):
            mark(fixture, batch(NOW + timedelta(minutes=1), (SYMBOL, 100, 100, 100, 100)))
        assert book.position_for(SYMBOL) == 0
        assert sim.active_orders_snapshot(SYMBOL) == (initial,)
        assert book.cash_ledger.reserved_cash == reserved
        faults.clear()
        assert not mark(fixture, batch(NOW + timedelta(minutes=2), (SYMBOL, 100, 100, 100, 100)))
        assert book.cash_ledger.reserved_cash == 0
        assert not sim.build_report().fills
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


def _submit_siblings(fixture, names, *, strategy_ids=None, reverse=False, quantities=None):
    sim, _, _, registry, references, calendar = fixture
    bars = tuple((name, 100, 99, 100, 100) for name in names)
    mark(fixture, batch(NOW, *bars))
    marks = {
        name: context(order(name)).market.model_copy(update={"instrument_id": name})
        for name in names
    }
    evidence = ConcentrationEvidence(
        classifications=tuple(sector(name) for name in names),
        histories=tuple(history(name, (0.01, -0.01, 0.02, -0.02), cutoff=NOW) for name in names),
    )
    proposals = tuple(
        order(name, strategy, key=f"slot_{idx}", quantity=quantity)
        for idx, (name, strategy, quantity) in enumerate(
            zip(
                names,
                strategy_ids or ("fixture",) * len(names),
                quantities or (5,) * len(names),
                strict=True,
            )
        )
    )
    outcomes = sim.submit_pretrade_batch(
        proposals[::-1] if reverse else proposals,
        policy=sim.governed_policy,
        registry=registry,
        as_of_utc=NOW,
        instruments=references,
        markets=marks,
        concentration=evidence,
    )
    return outcomes, bars, calendar


def test_equal_time_priority_survives_symbol_renaming_and_input_permutations(tmp_path):
    projections = []
    for count in (2, 3):
        for reverse in (False, True):
            names = (
                tuple(("RENAMED_Z", "RENAMED_A", "RENAMED_M")[:count])
                if reverse
                else ("ORIGINAL_A", "ORIGINAL_Z", "ORIGINAL_M")[:count]
            )
            fixture = governed_fixture(tmp_path / f"priority-{count}-{reverse}.sqlite", names=names)
            _, book, _, _, _, _ = fixture
            try:
                outcomes, bars, _ = _submit_siblings(fixture, names, reverse=reverse)
                assert all(decision.status == DecisionStatus.APPROVED for decision, _ in outcomes)
                fills = mark(
                    fixture, batch(NOW + timedelta(minutes=1), *(bars[::-1] if reverse else bars))
                )
                assert [fill.instrument_id for fill in fills] == list(names)
                assert [fill.quantity for fill in fills] == [5] * count
                assert book.cash_ledger.reserved_cash == 0
                projections.append(
                    (book.cash_ledger.total_cash, book.cash_ledger.cumulative_transaction_costs)
                )
                book.cash_ledger.verify_reconciliation()
                book.position_ledger.verify_reconciliation()
            finally:
                book.close()
    assert projections[0] == projections[1] and projections[2] == projections[3]


@pytest.mark.parametrize("boundary", ["correlation", "allocation"])
def test_actual_fees_revalidate_binding_portfolio_headroom(tmp_path, boundary):
    policy = complete_policy()
    if boundary == "correlation":
        correlation = policy.concentration.correlation.model_copy(
            update={"max_exposure_fraction": Decimal(".10")}
        )
        policy = policy.model_copy(
            update={
                "concentration": policy.concentration.model_copy(
                    update={"correlation": correlation},
                )
            }
        )
        reason = "correlated_exposure_limit"
    else:
        budget = next(row for row in policy.allocation.strategies if row.strategy_id == "fixture")
        policy = policy.model_copy(
            update={
                "allocation": policy.allocation.model_copy(
                    update={
                        "strategies": (
                            budget.model_copy(update={"planned_risk_fraction": Decimal(".005")}),
                        )
                    },
                )
            }
        )
        reason = "strategy_planned_risk_limit"
    fixture = governed_fixture(
        tmp_path / f"{boundary}.sqlite",
        policy=policy,
        slippage_reserve=Decimal(0),
    )
    sim, book, _, _, _, _ = fixture
    try:
        decisions, bars, _ = _submit_siblings(fixture, (SYMBOL, PEER))
        assert all(row.status == DecisionStatus.APPROVED for row, _ in decisions)
        (fill,) = mark(fixture, batch(NOW + timedelta(minutes=1), *bars))
        assert fill.instrument_id == SYMBOL and book.cash_ledger.cumulative_transaction_costs > 0
        (peer,) = [row for row in sim.build_report().final_orders if row.instrument_id == PEER]
        assert peer.rejection_reason == f"GOVERNED_REVALIDATION:{reason}"
        assert book.cash_ledger.reserved_cash == 0
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


@pytest.mark.parametrize("action", ["halt", "failure", "mutation"])
def test_intervening_halt_or_transaction_fault_keeps_confirmed_sibling(tmp_path, action):
    at = NOW + timedelta(minutes=1)
    callbacks = []

    def hook(stage):
        if stage == "after_machine_fill":
            callbacks.append(stage)
            if action == "halt" and len(callbacks) == 1:
                monitor.emergency_halt(at=at, detail="synthetic halt between candidates")
            if len(callbacks) == 2:
                if action == "failure":
                    raise RuntimeError("second fill failed")
                if action == "mutation":
                    from quantedge.portfolio import MarketValuationQuote

                    book.update_market_quotes(
                        (
                            MarketValuationQuote(
                                instrument_id=PEER,
                                price=Decimal(99),
                                observed_at_utc=at,
                            ),
                        )
                    )

    fixture = governed_fixture(tmp_path / f"{action}.sqlite", hook)
    sim, book, monitor, _, _, _ = fixture
    try:
        outcomes, bars, _ = _submit_siblings(fixture, (SYMBOL, PEER))
        assert all(row.status == DecisionStatus.APPROVED for row, _ in outcomes)
        if action == "halt":
            mark(fixture, batch(at, *bars))
            assert monitor.state().reason == Reason.LOSS_SYSTEM_HALT
            assert book.cash_ledger.reserved_cash == 0
        else:
            with pytest.raises(
                (RuntimeError, OrderExecutionError),
                match=r"second fill failed|Unexpected account mutation",
            ):
                mark(fixture, batch(at, *bars))
            assert book.cash_ledger.reserved_cash > 0
            assert book.matches_valuation_quote(PEER, Decimal(100), NOW)
        (fill,) = sim.build_report().fills
        assert fill.instrument_id == SYMBOL
        assert book.position_for(PEER) == 0 and book.position_for(SYMBOL) == 5
        book.cash_ledger.verify_reconciliation()
        book.position_ledger.verify_reconciliation()
    finally:
        book.close()


def test_real_cash_exhaustion_keeps_priority_without_inventing_funds(tmp_path):
    names = ("CASH_Z", "CASH_Y", "CASH_A")
    policy = complete_policy()
    correlation = policy.concentration.correlation.model_copy(
        update={"max_exposure_fraction": Decimal(1)}
    )
    sector_limit = policy.concentration.sector.model_copy(
        update={"max_exposure_fraction": Decimal(1)}
    )
    budget = next(row for row in policy.allocation.strategies if row.strategy_id == "fixture")
    policy = policy.model_copy(
        update={
            "concentration": policy.concentration.model_copy(
                update={"correlation": correlation, "sector": sector_limit}
            ),
            "allocation": policy.allocation.model_copy(
                update={
                    "strategies": (
                        budget.model_copy(
                            update={
                                "capital_fraction": Decimal(1),
                                "planned_risk_fraction": Decimal(".2"),
                            }
                        ),
                    ),
                    "positional": policy.allocation.positional.model_copy(
                        update={"capital_fraction": Decimal(1)}
                    ),
                }
            ),
        }
    )
    fixture = governed_fixture(
        tmp_path / "cash.sqlite", names=names, capital=Decimal(1505), policy=policy
    )
    _, book, _, _, _, _ = fixture
    try:
        outcomes, bars, _ = _submit_siblings(fixture, names, reverse=True)
        assert [row.status for row, _ in outcomes] == [
            DecisionStatus.APPROVED,
            DecisionStatus.APPROVED,
            DecisionStatus.REJECTED,
        ]
        assert Reason.INSUFFICIENT_CASH in {check.reason for check in outcomes[-1][0].checks}
        assert [
            row.instrument_id for row in mark(fixture, batch(NOW + timedelta(minutes=1), *bars))
        ] == list(names[:2])
        assert book.cash_ledger.available_cash >= 0 and book.cash_ledger.reserved_cash == 0
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()


def test_opening_exit_precedes_same_time_buy_and_its_loss_blocks_entry(tmp_path):
    from quantedge.risk import PositionRiskEvidence

    fixture = governed_fixture(tmp_path / "exit-first.sqlite", names=("LATE_Z", "EARLY_A"))
    sim, book, monitor, registry, instruments, _ = fixture
    try:
        names = ("LATE_Z", "EARLY_A")
        at = NOW + timedelta(minutes=1)
        candles = tuple((name, 100, 99, 100, 100) for name in names)
        mark(fixture, batch(NOW, *candles))
        mk = {
            name: context(order(name)).market.model_copy(update={"instrument_id": name})
            for name in names
        }

        def evidence(cutoff):
            return ConcentrationEvidence(
                classifications=tuple(sector(name) for name in names),
                histories=tuple(
                    history(name, (0.01, -0.01, 0.02, -0.02), cutoff=cutoff) for name in names
                ),
            )

        sim.submit_pretrade_checked(
            order(names[0], quantity=5),
            policy=sim.governed_policy,
            registry=registry,
            as_of_utc=NOW,
            instrument_evidence=instruments[names[0]],
            market=mk[names[0]],
            concentration=evidence(NOW),
        )
        (entry,) = mark(fixture, batch(at, *candles))
        assert entry.side == OrderSide.BUY
        marks = {
            name: row.model_copy(update={"event_at_utc": at, "available_at_utc": at})
            for name, row in mk.items()
        }
        (stop,) = sim.active_orders_snapshot(names[0])
        decision, orders = sim.submit_pretrade_checked(
            order(names[1], "other", key="competing", at=at, quantity=5),
            policy=sim.governed_policy,
            registry=registry,
            as_of_utc=at,
            instrument_evidence=instruments[names[1]],
            market=marks[names[1]],
            concentration=evidence(at),
            position_risk=(
                PositionRiskEvidence(
                    market=marks[names[0]],
                    quantity=5,
                    protective_stop=stop.stop_price,
                    stop_available_at_utc=stop.accepted_at_utc,
                ),
            ),
        )
        assert orders and decision.status == DecisionStatus.APPROVED
        (exit_fill,) = mark(
            fixture,
            batch(
                at + timedelta(minutes=1),
                (names[1], 100, 100, 100, 100),
                (names[0], 40, 39, 41, 100),
            ),
        )
        assert exit_fill.side == OrderSide.SELL
        (denied,) = [
            row for row in sim.build_report().final_orders if row.instrument_id == names[1]
        ]
        assert denied.rejection_reason == "PORTFOLIO_LOSS:loss_drawdown_halt"
        assert monitor.state().reason == Reason.LOSS_DRAWDOWN_HALT
        assert book.cash_ledger.reserved_cash == 0
    finally:
        book.close()


def test_revalidation_reduces_to_one_lot_when_fee_moves_correlation_budget(tmp_path):
    policy = complete_policy()
    correlation = policy.concentration.correlation.model_copy(
        update={"max_exposure_fraction": Decimal(".15")}
    )
    policy = policy.model_copy(
        update={
            "concentration": policy.concentration.model_copy(update={"correlation": correlation}),
        }
    )
    fixture = governed_fixture(
        tmp_path / "reduce.sqlite",
        policy=policy,
        slippage_reserve=Decimal(0),
    )
    sim, book, _, _, _, _ = fixture
    try:
        admitted, bars, _ = _submit_siblings(fixture, (SYMBOL, PEER), quantities=(5, 10))
        assert [row.quantity for row, _ in admitted] == [5, 10]
        fills = mark(fixture, batch(NOW + timedelta(minutes=1), *bars))
        assert [fill.quantity for fill in fills] == [5, 5]
        assert "revalidation reduced" in fills[1].assumption_note
        (peer,) = [
            row
            for row in sim.build_report().final_orders
            if row.instrument_id == PEER and row.side == OrderSide.BUY
        ]
        assert peer.status == OrderStatus.CANCELLED and peer.remaining_quantity == 5
        assert book.cash_ledger.reserved_cash == 0
        book.cash_ledger.verify_reconciliation()
    finally:
        book.close()
