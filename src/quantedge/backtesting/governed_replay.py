"""Bounded-input synthetic replay using mandatory local execution risk."""

import hashlib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.orders import ExecutionReport, OrderExecutionError
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    ExchangeCalendar,
    InstrumentRegistry,
)
from quantedge.portfolio.contracts import OrderSide, OrderType, PortfolioEquitySnapshot
from quantedge.risk import (
    ConcentrationEvidence,
    InstrumentEvidence,
    LossMonitor,
    LossState,
    MarketEvidence,
    PositionRiskEvidence,
    RiskDecision,
    TradeProposal,
    fingerprint,
)
from quantedge.strategies.contracts import ObservationBatch


class GovernedReplayResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    schema_version: Literal["1.0.0", "1.1.0", "1.2.0", "1.3.0"] = "1.0.0"
    scope: Literal["synthetic_local_risk_governed"] = "synthetic_local_risk_governed"
    policy_sha256: str
    execution_policy_sha256: str
    observation_sha256: str
    batches: int
    intraday_rollover_blocked: bool = Field(default=False, exclude_if=lambda value: not value)
    decisions: tuple[RiskDecision, ...]
    final_loss: LossState
    loss_transitions: tuple[LossState, ...]
    execution: ExecutionReport
    final_equity: PortfolioEquitySnapshot
    peak_held_and_pending_inr: Decimal
    peak_planned_risk_inr: Decimal

    @property
    def replay_sha256(self) -> str:
        return fingerprint(self)


def run_governed_replay(
    simulator: OhlcExecutionSimulator,
    *,
    calendar: ExchangeCalendar,
    registry: InstrumentRegistry,
    instruments: Mapping[str, InstrumentEvidence],
    loss_monitor: LossMonitor,
    batches: Iterable[ObservationBatch],
    propose: Callable[[ObservationBatch], tuple[TradeProposal, ...]],
    concentration: Callable[[datetime], ConcentrationEvidence],
    observe_warmup: Callable[[ObservationBatch], None] | None = None,
    before_decision: Callable[[ObservationBatch], None] | None = None,
    on_decision: Callable[[tuple[RiskDecision, ...]], None] | None = None,
    before_finish: Callable[[datetime], None] | None = None,
    allow_entry_matching: Callable[[ObservationBatch], bool] | None = None,
    allow_entry_admission: Callable[[ObservationBatch], bool] | None = None,
) -> GovernedReplayResult:
    """Recognize and protect fills, value and halt, then evaluate competing proposals."""
    policy = simulator.governed_policy
    accountant = simulator.accountant
    if policy is None or accountant is None or not simulator.uses_loss_monitor(loss_monitor):
        raise OrderExecutionError("Replay requires its simulator's bound risk and loss journal.")
    marks: dict[str, MarketEvidence] = {}
    decisions: list[RiskDecision] = []
    loss_state = loss_monitor.state()
    transitions = [loss_state]
    peaks = [Decimal(0), Decimal(0)]
    count = 0
    input_hash = hashlib.sha256()
    observation_adapter = TypeAdapter(ObservationBatch)
    at = loss_state.evaluated_at_utc
    for batch in batches:
        if before_decision is not None:
            before_decision(batch)
        count += 1
        canonical = replace(
            batch,
            observations=tuple(
                sorted(
                    batch.observations,
                    key=lambda row: (
                        row.instrument_id,
                        row.timeframe,
                        row.bar_open_time_utc,
                        row.sequence_number,
                    ),
                )
            ),
        )
        input_hash.update(observation_adapter.dump_json(canonical) + b"\n")
        at = batch.decision_time_utc
        entry_matching = allow_entry_matching is None or allow_entry_matching(batch)
        if not entry_matching:
            simulator.cancel_operational_entries(at=at)
        simulator.process_observation_batch(
            batch, calendar=calendar, registry=registry, allow_buy_matching=entry_matching
        )
        current = loss_monitor.state()
        if (current.status, current.reason) != (loss_state.status, loss_state.reason) or (
            simulator.causal_session_handling
            and (
                current.pending_close != loss_state.pending_close
                or (
                    current.last_good.closing is not None
                    and current.last_good != loss_state.last_good
                )
            )
        ):
            transitions.append(current)
        loss_state = current
        if simulator.intraday_rollover_failed:
            if on_decision is not None:
                on_decision(())
            break
        for bar in batch.observations:
            previous = marks.get(bar.instrument_id)
            if (
                bar.instrument_id in instruments
                and simulator.accepts_governed_valuation_mark(bar, calendar, registry, at=at)
                and (previous is None or bar.bar_close_time_utc > previous.event_at_utc)
            ):
                marks[bar.instrument_id] = MarketEvidence(
                    instrument_id=bar.instrument_id,
                    price=bar.close_decimal(),
                    event_at_utc=bar.bar_close_time_utc,
                    available_at_utc=bar.effective_availability_time_utc,
                    availability_source=AvailabilitySource.OBSERVED,
                    adjustment_status=AdjustmentStatus.RAW,
                )
        position_risk = []
        held_gross = planned = Decimal(0)
        for position in accountant.position_ledger.open_positions():
            mark = marks.get(position.instrument_id)
            if mark is None:
                continue
            if simulator.owner_selective:
                protection = simulator.position_stop_evidence(position.instrument_id, at)
                position_risk.append(
                    PositionRiskEvidence(
                        quantity=position.quantity,
                        market=mark,
                        protective_stop=None if protection is None else protection[0],
                        stop_available_at_utc=None if protection is None else protection[1],
                    )
                )
                held_gross += position.quantity * mark.price
                if protection is not None:
                    planned += position.quantity * max(Decimal(0), mark.price - protection[0])
                continue
            stops = [
                order
                for order in simulator.active_orders_snapshot(position.instrument_id)
                if order.order_type == OrderType.STOP_MARKET
                and order.remaining_quantity == position.quantity
                and not order.stop_triggered
                and (
                    not simulator.causal_session_handling
                    or order.earliest_executable_time_utc <= at
                )
            ]
            stop = stops[0] if len(stops) == 1 else None
            position_risk.append(
                PositionRiskEvidence(
                    quantity=position.quantity,
                    market=mark,
                    protective_stop=None if stop is None else stop.stop_price,
                    stop_available_at_utc=None
                    if stop is None
                    else simulator.protection_risk_available_at(stop),
                )
            )
            held_gross += position.quantity * mark.price
            if stop is not None and stop.stop_price is not None:
                planned += position.quantity * max(Decimal(0), mark.price - stop.stop_price)
        peaks[0] = max(peaks[0], held_gross)
        peaks[1] = max(peaks[1], planned)

        if batch.is_warmup and observe_warmup is not None:
            observe_warmup(batch)
        proposals = () if batch.is_warmup else propose(batch)
        if simulator.governed_intraday:
            current = loss_monitor.state()
            if current != loss_state:
                transitions.append(current)
                loss_state = current
        if allow_entry_admission is not None and not allow_entry_admission(batch):
            proposals = tuple(
                proposal
                for proposal in proposals
                if all(leg.side != OrderSide.BUY for leg in proposal.intent.legs)
            )
        if not proposals:
            if on_decision is not None:
                on_decision(())
            continue
        if simulator.causal_session_handling and any(
            proposal.intent.earliest_executable_time_utc < batch.earliest_executable_time_utc
            for proposal in proposals
        ):
            raise OrderExecutionError("Governed intent precedes the batch execution cutoff.")
        outcomes = simulator.submit_pretrade_batch(
            proposals,
            policy=policy,
            registry=registry,
            as_of_utc=at,
            instruments=instruments,
            markets=marks,
            position_risk=tuple(position_risk),
            concentration=concentration(at),
        )
        for decision, orders in outcomes:
            decisions.append(decision)
            if not orders or decision.sizing is None:
                continue
            sizing = decision.sizing
            admitted = sum(
                order.requested_quantity for order in orders if order.rejection_reason is None
            )
            peaks[0] = max(
                peaks[0],
                sizing.held_gross
                + sizing.pending_gross
                + sizing.entry_exposure_per_share * admitted,
            )
            peaks[1] = max(
                peaks[1],
                sizing.open_planned_risk
                + sizing.pending_planned_risk
                + sizing.entry_risk_per_share * admitted,
            )
        if on_decision is not None:
            on_decision(tuple(decision for decision, _ in outcomes))

    if before_finish is not None:
        before_finish(at)
    simulator.finish_governed_entries(at=at)
    return GovernedReplayResult(
        schema_version="1.3.0"
        if simulator.governed_intraday
        else "1.2.0"
        if simulator.owner_selective
        else "1.1.0"
        if simulator.causal_session_handling
        else "1.0.0",
        policy_sha256=fingerprint(policy),
        execution_policy_sha256=simulator.policy.policy_digest(),
        observation_sha256=input_hash.hexdigest(),
        batches=count,
        intraday_rollover_blocked=simulator.intraday_rollover_failed,
        decisions=tuple(decisions),
        final_loss=loss_monitor.state(),
        loss_transitions=tuple(transitions),
        execution=simulator.build_report(observed_through_utc=at),
        final_equity=accountant.value_portfolio(as_of_utc=at, record=False),
        peak_held_and_pending_inr=peaks[0],
        peak_planned_risk_inr=peaks[1],
    )
