"""Typed inputs and deterministic projection for the synthetic execution journal."""

from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, TypeAdapter, model_validator

from quantedge.backtesting.broker_reconciliation import (
    BrokerBinding,
    BrokerComparison,
    BrokerSnapshot,
    BrokerTimeline,
    LocalBrokerEvidence,
    ReconciliationFinding,
    ReconciliationReport,
    ReconciliationStatus,
    compare_broker_snapshot,
)
from quantedge.backtesting.execution_sim import OhlcExecutionSimulator, SimulationExecutionPolicy
from quantedge.backtesting.fingerprints import digest
from quantedge.backtesting.orders import (
    TERMINAL_ORDER_STATUSES,
    ExecutionReport,
    FillRecord,
    LiquidationScope,
    OrderAuditEvent,
    OrderExecutionError,
    SimulatedOrder,
)
from quantedge.core import ExecutionMode
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    ExchangeCalendar,
    InstrumentRegistry,
    TradingDayEntry,
)
from quantedge.portfolio import (
    AccountingPolicy,
    EffectiveFeeSchedule,
    FeeScheduleRegistry,
    FeeSourceStatus,
    OrderSide,
    PortfolioAccountant,
    PortfolioEquitySnapshot,
    PositionSizingPolicy,
    SettlementCalendar,
    SettlementVerificationStatus,
    TransactionCostBreakdown,
    TransactionCostEngine,
)
from quantedge.portfolio.cash_ledger import CashLedgerEntry
from quantedge.portfolio.position_ledger import PositionLedgerEntry, PositionState
from quantedge.risk import (
    ConcentrationEvidence,
    InstrumentEvidence,
    LossMonitor,
    LossState,
    MarketEvidence,
    PositionRiskEvidence,
    RiskDecision,
    RiskPolicy,
    TradeProposal,
)
from quantedge.risk.contracts import Identity, RiskContract, UtcTime
from quantedge.strategies.contracts import ObservationBatch


class ExecutionJournalError(OrderExecutionError):
    """The local journal or its execution evidence cannot safely be used."""


class SyntheticSettlement(RiskContract):
    calendar_id: Identity
    covered_dates: tuple[date, ...]
    business_dates: tuple[date, ...]

    def build(self) -> SettlementCalendar:
        if not set(self.business_dates).issubset(self.covered_dates):
            raise ExecutionJournalError("Settlement business dates require explicit coverage.")
        return SettlementCalendar(
            calendar_id=self.calendar_id,
            verification_status=SettlementVerificationStatus.SYNTHETIC_TEST,
            settlement_business_dates=set(self.business_dates),
            covered_dates=set(self.covered_dates),
        )


class ExecutionJournalSettings(RiskContract):
    """Pin the inputs needed to rebuild a flat, explicitly synthetic account."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    scope: Literal["synthetic_local_risk_governed"] = "synthetic_local_risk_governed"
    opened_at_utc: UtcTime
    accounting: AccountingPolicy
    sizing: PositionSizingPolicy = Field(default_factory=PositionSizingPolicy)
    execution: SimulationExecutionPolicy = Field(default_factory=SimulationExecutionPolicy)
    risk: RiskPolicy
    fees: tuple[EffectiveFeeSchedule, ...] = Field(min_length=1)
    settlement: SyntheticSettlement | None = None
    calendar: tuple[TradingDayEntry, ...] = Field(min_length=1)
    instruments: tuple[InstrumentEvidence, ...] = Field(min_length=1, max_length=501)
    broker: BrokerBinding | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def _require_synthetic_inputs(self) -> "ExecutionJournalSettings":
        if (
            any(row.verification.status != FeeSourceStatus.SYNTHETIC_TEST for row in self.fees)
            or self.accounting.settlement_policy.verification_status
            != SettlementVerificationStatus.SYNTHETIC_TEST
            or self.risk.loss is None
            or self.risk.loss.closing_grace_seconds is None
            or len({row.instrument.instrument_id for row in self.instruments})
            != len(self.instruments)
        ):
            raise ValueError(
                "Require synthetic fees and settlement, causal risk, and unique instruments."
            )
        return self


class ObserveExecution(RiskContract):
    kind: Literal["observe"] = "observe"
    batch: ObservationBatch


class AdmitExecution(RiskContract):
    kind: Literal["admit"] = "admit"
    at_utc: UtcTime
    proposals: tuple[TradeProposal, ...] = Field(min_length=1, max_length=501)
    position_risk: tuple[PositionRiskEvidence, ...] = ()
    concentration: ConcentrationEvidence


class HaltExecution(RiskContract):
    kind: Literal["halt"] = "halt"
    at_utc: UtcTime
    operator_id: Identity
    detail: Identity
    liquidate: bool = False
    scope: tuple[LiquidationScope, ...] | None = None

    def canonicalized(self) -> "HaltExecution":
        if self.scope is None:
            return self
        return self.model_copy(
            update={
                "scope": tuple(
                    sorted(
                        self.scope,
                        key=lambda row: (
                            row.strategy_id,
                            row.instrument_id,
                            row.product_type.value,
                        ),
                    )
                )
            }
        )


class FinishExecution(RiskContract):
    kind: Literal["finish"] = "finish"
    at_utc: UtcTime


class ConfirmSyntheticFill(RiskContract):
    """An exact notification about a fill already recognized by the simulator."""

    kind: Literal["confirm_fill"] = "confirm_fill"
    fill: FillRecord


class UncertainSubmission(RiskContract):
    """Persist an unresolved submission identity without dispatching any order."""

    kind: Literal["uncertain_submission"] = "uncertain_submission"
    at_utc: UtcTime
    submission_id: Identity
    intent_id: Identity


class RecordBrokerSubmission(RiskContract):
    """Record one simulated dispatch identity. This command has no send operation."""

    kind: Literal["record_submission"] = "record_submission"
    at_utc: UtcTime
    client_order_id: Identity


class ReconcileBrokerSnapshot(RiskContract):
    kind: Literal["reconcile_broker"] = "reconcile_broker"
    checked_at_utc: UtcTime
    snapshot: BrokerSnapshot


class RecoverBrokerExecution(RiskContract):
    kind: Literal["recover_broker_execution"] = "recover_broker_execution"
    checked_at_utc: UtcTime
    snapshot: BrokerSnapshot
    batches: tuple[ObservationBatch, ...] = Field(min_length=1, max_length=512)


type ExecutionCommand = Annotated[
    ObserveExecution
    | AdmitExecution
    | HaltExecution
    | FinishExecution
    | ConfirmSyntheticFill
    | UncertainSubmission
    | RecordBrokerSubmission
    | ReconcileBrokerSnapshot
    | RecoverBrokerExecution,
    Field(discriminator="kind"),
]
COMMAND: TypeAdapter[ExecutionCommand] = TypeAdapter(ExecutionCommand.__value__)


def legacy_halt_id(command: HaltExecution) -> str:
    return digest([command.kind, command.at_utc.isoformat()])


def command_id(command: ExecutionCommand) -> str:
    """Idempotency domain depends on the economic identity, rather than result bytes."""
    if isinstance(command, ObserveExecution):
        key: object = command.batch.decision_time_utc.isoformat()
    elif isinstance(command, AdmitExecution):
        key = sorted(row.intent.intent_id for row in command.proposals)
    elif isinstance(command, HaltExecution):
        scope = command.canonicalized().scope
        key = (
            command.at_utc.isoformat(),
            command.liquidate,
            None if scope is None else [row.model_dump(mode="json") for row in scope],
        )
    elif isinstance(command, ConfirmSyntheticFill):
        key = command.fill.fill_id
    elif isinstance(command, UncertainSubmission):
        key = command.submission_id
    elif isinstance(command, RecordBrokerSubmission):
        key = command.client_order_id
    elif isinstance(command, ReconcileBrokerSnapshot):
        key = (
            command.snapshot.account_id,
            command.snapshot.stream_id,
            command.snapshot.snapshot_id,
            command.checked_at_utc.isoformat(),
        )
    elif isinstance(command, RecoverBrokerExecution):
        key = (
            command.snapshot.account_id,
            command.snapshot.stream_id,
            command.snapshot.snapshot_id,
        )
    else:
        key = command.at_utc.isoformat()
    return digest([command.kind, key])


class WorkingReservation(RiskContract):
    order_id: Identity
    reserved_cash: Decimal
    reserved_shares: int


class ExecutionJournalReceipt(RiskContract):
    sequence: int = Field(ge=1)
    event_id: str
    at_utc: UtcTime
    decisions: tuple[RiskDecision, ...]
    order_updates: tuple[SimulatedOrder, ...]
    transitions: tuple[OrderAuditEvent, ...]
    fills: tuple[FillRecord, ...]
    cash_entries: tuple[CashLedgerEntry, ...]
    position_entries: tuple[PositionLedgerEntry, ...]
    charges: tuple[TransactionCostBreakdown, ...]
    reservations: tuple[WorkingReservation, ...]
    equity: PortfolioEquitySnapshot
    loss: LossState
    unresolved_submissions: tuple[str, ...]
    reconciliation: ReconciliationReport | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


@dataclass(frozen=True, slots=True)
class RecoveredExecution:
    execution: ExecutionReport
    equity: PortfolioEquitySnapshot
    positions: tuple[PositionState, ...]
    reservations: tuple[WorkingReservation, ...]
    charges: tuple[TransactionCostBreakdown, ...]
    loss: LossState
    unresolved_submissions: tuple[str, ...]
    reconciliation: ReconciliationReport | None = None
    exposure_reconciled: bool | None = None


class ExecutionProjection:
    """Private in-memory execution state with a disposable loss-monitor database."""

    def __init__(self, settings: ExecutionJournalSettings, loss_path: Path) -> None:
        self.registry = InstrumentRegistry.from_instruments(
            row.instrument for row in settings.instruments
        )
        self.instruments = {row.instrument.instrument_id: row for row in settings.instruments}
        self.calendar = ExchangeCalendar.from_revision_log(settings.calendar)
        self.policy = settings.risk
        self.at = settings.opened_at_utc
        self._opened_at = self.at
        self._broker = settings.broker
        self._broker_report: ReconciliationReport | None = None
        self._broker_ready = False
        self._broker_timeline = BrokerTimeline()
        self._broker_sequence = 0
        self._broker_snapshot_sha: str | None = None
        self._broker_usable_snapshot_sha: str | None = None
        self._broker_checked_through = self.at
        self._submitted: dict[str, datetime] = {}
        self._broker_orders: dict[str, str] = {}
        self._broker_fills: dict[str, str] = {}
        self.book = PortfolioAccountant(
            policy=settings.accounting,
            cost_engine=TransactionCostEngine(registry=FeeScheduleRegistry(settings.fees)),
            sizing_policy=settings.sizing,
            opened_at_utc=self.at,
            settlement_calendar=None
            if settings.settlement is None
            else settings.settlement.build(),
        )
        try:
            self.monitor = LossMonitor.initialize(
                loss_path,
                self.policy,
                self.book.latest_equity_snapshot,
                at=self.at,
                calendar=self.calendar,
            )
            self.simulator = OhlcExecutionSimulator(
                policy=settings.execution,
                accountant=self.book,
                loss_monitor=self.monitor,
                governed_policy=self.policy,
                record_entry_revalidation=True,
            )
        except BaseException:
            self.book.close()
            raise
        self._has_observation = False
        self._earliest = self.at
        self._warmup = True
        self._markets: dict[str, MarketEvidence] = {}
        self._finished = False
        self._intents: set[str] = set()
        self._intent_keys: set[str] = set()
        self._unresolved: dict[str, str] = {}
        self._evidence = ExecutionEvidence(self.simulator, self.book, self.monitor)

    def close(self) -> None:
        self.book.close()

    def _observe(
        self, batch: ObservationBatch, *, recover_broker: bool = False
    ) -> tuple[FillRecord, ...]:
        at = batch.decision_time_utc
        if (
            at.utcoffset() != timedelta(0)
            or (at < self.at if not self._has_observation else at <= self.at)
            or batch.earliest_executable_time_utc.utcoffset() != timedelta(0)
            or batch.earliest_executable_time_utc < at
            or any(
                row.source != "synthetic"
                or row.adjustment_status != AdjustmentStatus.RAW
                or row.availability_source != AvailabilitySource.OBSERVED
                or row.availability_time_utc != row.effective_availability_time_utc
                or row.instrument_id not in self.instruments
                for row in batch.observations
            )
        ):
            raise ExecutionJournalError(
                "Observation must advance the clock with observed synthetic RAW evidence."
            )
        fills = self.simulator.process_observation_batch(
            batch,
            calendar=self.calendar,
            registry=self.registry,
            allow_buy_matching=self._broker is None or recover_broker,
        )
        for bar in batch.observations:
            prior = self._markets.get(bar.instrument_id)
            if (
                prior is None or bar.bar_close_time_utc > prior.event_at_utc
            ) and self.simulator.accepts_governed_valuation_mark(
                bar, self.calendar, self.registry, at=at
            ):
                self._markets[bar.instrument_id] = MarketEvidence(
                    instrument_id=bar.instrument_id,
                    price=bar.close_decimal(),
                    event_at_utc=bar.bar_close_time_utc,
                    available_at_utc=bar.effective_availability_time_utc,
                    availability_source=AvailabilitySource.OBSERVED,
                    adjustment_status=AdjustmentStatus.RAW,
                )
        self.at = at
        self._has_observation = True
        self._earliest = batch.earliest_executable_time_utc
        self._warmup = batch.is_warmup
        self._broker_ready = False
        return fills

    def _admit(self, command: AdmitExecution) -> tuple[RiskDecision, ...]:
        if not self._has_observation or self._warmup or self._unresolved:
            raise ExecutionJournalError(
                "Admission requires current usable evidence and no unresolved submission."
            )
        proposals = command.proposals
        includes_buy = any(
            leg.side == OrderSide.BUY for row in proposals for leg in row.intent.legs
        )
        if self._broker is not None and includes_buy and not self._exposure_reconciled():
            raise ExecutionJournalError("Broker reconciliation blocks new exposure.")
        ids = {row.intent.intent_id for row in proposals}
        keys = {row.intent.idempotency_key for row in proposals}
        if (
            ids & self._intents
            or keys & self._intent_keys
            or any(
                row.intent.execution_mode != ExecutionMode.BACKTEST
                or row.intent.processing_time_utc != self.at
                or row.intent.earliest_executable_time_utc < self._earliest
                for row in proposals
            )
        ):
            raise ExecutionJournalError("Duplicate or incompatible intent evidence.")
        decisions = self.simulator.submit_pretrade_batch(
            proposals,
            policy=self.policy,
            registry=self.registry,
            as_of_utc=self.at,
            instruments=self.instruments,
            markets=self._markets,
            position_risk=command.position_risk,
            concentration=command.concentration,
        )
        self._intents.update(ids)
        self._intent_keys.update(keys)
        if self._broker is not None and any(orders for _, orders in decisions):
            self._broker_ready = False
        return tuple(decision for decision, _ in decisions)

    def _exposure_reconciled(self) -> bool:
        return (
            self._broker_ready
            and self._broker_report is not None
            and self._broker_report.checked_at_utc == self.at
            and not self._unresolved
        )

    def _compare(self, snapshot: BrokerSnapshot, checked_at: datetime) -> BrokerComparison:
        if self._broker is None:
            raise ExecutionJournalError("The journal has no bound synthetic broker.")
        execution = self.simulator.build_report()
        self.book.verify_reconciliation(record=False)
        self._evidence.reservations(execution)
        return compare_broker_snapshot(
            self._broker,
            snapshot,
            LocalBrokerEvidence(
                execution,
                self.book.value_portfolio(
                    as_of_utc=self.at,
                    record=False,
                    track_diagnostics=False,
                ),
                self.book.position_ledger.all_positions(),
                self._opened_at,
                self.at,
                self._submitted,
                self._broker_orders,
                self._broker_fills,
            ),
            checked_at=checked_at,
        )

    def _record_comparison(self, comparison: BrokerComparison) -> None:
        report = comparison.report
        self._broker_report = report
        self._broker_ready = report.status == ReconciliationStatus.VERIFIED
        if self._broker_ready:
            self._broker_orders.update(comparison.order_links)
            self._broker_fills.update(comparison.fill_links)

    def _reconcile(self, command: ReconcileBrokerSnapshot) -> None:
        snapshot = command.snapshot
        chronology_invalid = (
            command.checked_at_utc < self.at
            or command.checked_at_utc < self._broker_checked_through
            or self._broker_timeline.conflicts(snapshot)
            or snapshot.sequence < self._broker_sequence
            or (
                snapshot.sequence == self._broker_sequence
                and snapshot.snapshot_sha256 != self._broker_snapshot_sha
            )
        )
        comparison = self._compare(snapshot, command.checked_at_utc)
        if chronology_invalid:
            report = comparison.report
            comparison = BrokerComparison(
                report.model_copy(
                    update={
                        "status": ReconciliationStatus.UNRESOLVED,
                        "findings": (
                            *report.findings,
                            ReconciliationFinding(
                                status=ReconciliationStatus.UNRESOLVED,
                                code="snapshot_clock_or_sequence_conflict",
                                identity="snapshot",
                            ),
                        ),
                    }
                ),
                False,
                {},
                {},
            )
        self._record_comparison(comparison)
        if not chronology_invalid:
            self._broker_checked_through = command.checked_at_utc
        if (
            not chronology_invalid
            and self._broker is not None
            and (snapshot.account_id, snapshot.stream_id)
            == (self._broker.account_id, self._broker.stream_id)
        ):
            if snapshot.as_of_utc <= snapshot.observed_at_utc <= command.checked_at_utc:
                self._broker_timeline.record(snapshot)
            self._broker_sequence = snapshot.sequence
            self._broker_snapshot_sha = snapshot.snapshot_sha256
        self._broker_usable_snapshot_sha = snapshot.snapshot_sha256 if comparison.usable else None

    def _recover_broker(self, command: RecoverBrokerExecution) -> None:
        prior = self._broker_report
        if (
            self._finished
            or prior is None
            or prior.snapshot_sha256 != command.snapshot.snapshot_sha256
            or self._broker_usable_snapshot_sha != command.snapshot.snapshot_sha256
            or not prior.missed_fill_ids
            or prior.local_at_utc != self.at
            or prior.checked_at_utc != command.checked_at_utc
            or any(row.code == "snapshot_clock_or_sequence_conflict" for row in prior.findings)
            or command.batches[-1].decision_time_utc != command.snapshot.as_of_utc
        ):
            raise ExecutionJournalError(
                "Recovery requires a current, committed missed-fill report."
            )
        new_fills: list[FillRecord] = []
        for batch in command.batches:
            new_fills.extend(self._observe(batch, recover_broker=True))
        if {row.fill_id for row in new_fills} != set(prior.missed_fill_ids) or any(
            row.side == OrderSide.BUY
            and (
                row.order_id not in self._submitted
                or self._submitted[row.order_id] > row.fill_time_utc
            )
            for row in new_fills
        ):
            raise ExecutionJournalError(
                "Recovered fills disagree with the committed broker report."
            )
        comparison = self._compare(command.snapshot, command.checked_at_utc)
        if comparison.report.status != ReconciliationStatus.VERIFIED:
            raise ExecutionJournalError("Recovered execution and accounting did not reconcile.")
        self._record_comparison(comparison)

    def _apply(self, command: ExecutionCommand) -> tuple[RiskDecision, ...]:
        if isinstance(command, ReconcileBrokerSnapshot):
            self._reconcile(command)
            return ()
        if isinstance(command, RecoverBrokerExecution):
            self._recover_broker(command)
            return ()
        if isinstance(command, ConfirmSyntheticFill):
            if self._evidence.fills.get(command.fill.fill_id) != command.fill:
                raise ExecutionJournalError(
                    "Fill notification disagrees with recognized local evidence."
                )
            return ()
        if isinstance(command, ObserveExecution):
            if self._finished:
                raise ExecutionJournalError("Finished execution cannot consume observations.")
            self._observe(command.batch)
            return ()
        if command.at_utc != self.at:
            raise ExecutionJournalError("Command requires the current processing cutoff.")
        if isinstance(command, RecordBrokerSubmission):
            order = self._evidence.orders.get(command.client_order_id)
            if (
                self._broker is None
                or self._finished
                or self._unresolved
                or order is None
                or order.status in TERMINAL_ORDER_STATUSES
                or order.accepted_at_utc is None
            ):
                raise ExecutionJournalError("Submission marker requires an accepted working order.")
            self._submitted[command.client_order_id] = self.at
            self._broker_ready = False
            return ()
        if isinstance(command, AdmitExecution):
            if self._finished:
                raise ExecutionJournalError("Finished execution cannot admit orders.")
            return self._admit(command)
        if isinstance(command, UncertainSubmission):
            self._unresolved[command.submission_id] = command.intent_id
            self.monitor.emergency_halt(at=self.at, detail="Unresolved execution submission")
        elif isinstance(command, HaltExecution):
            if command.liquidate and self._finished:
                raise ExecutionJournalError("Finished execution cannot schedule liquidation.")
            if command.liquidate:
                self.simulator.coordinate_emergency_liquidation(
                    at=self.at,
                    operator_id=command.operator_id,
                    detail=command.detail,
                    registry=self.registry,
                    scope=command.scope,
                )
                self._broker_ready = False
                return ()
            if command.scope is not None:
                raise ExecutionJournalError(
                    "Liquidation scope requires an explicit liquidation request."
                )
            self.monitor.emergency_halt(
                at=self.at, operator_id=command.operator_id, detail=command.detail
            )
        else:
            self._finished = True
        self._broker_ready = False
        self.simulator.finish_governed_entries(at=self.at)
        return ()

    def apply(
        self, sequence: int, event_id: str, command: ExecutionCommand
    ) -> ExecutionJournalReceipt:
        decisions = self._apply(command)
        return self._evidence.capture(
            sequence,
            event_id,
            self.at,
            decisions,
            unresolved=tuple(sorted(self._unresolved)),
            reconciliation=self._broker_report,
        )

    def recovered_state(self) -> RecoveredExecution:
        return replace(
            self._evidence.state(self.at),
            unresolved_submissions=tuple(sorted(self._unresolved)),
            reconciliation=self._broker_report,
            exposure_reconciled=None if self._broker is None else self._exposure_reconciled(),
        )


class ExecutionEvidence:
    """Capture incremental receipts from the existing simulator and accounting ledgers."""

    def __init__(
        self, simulator: OhlcExecutionSimulator, book: PortfolioAccountant, monitor: LossMonitor
    ) -> None:
        self.simulator = simulator
        self.book = book
        self.monitor = monitor
        self.orders: dict[str, SimulatedOrder] = {}
        self._audit_sequences: dict[str, int] = {}
        self.fills: dict[str, FillRecord] = {}
        self._cash_count = 0
        self._position_count = 0
        self._charge_count = 0

    def reservations(self, execution: ExecutionReport) -> tuple[WorkingReservation, ...]:
        cash, positions = self.book.cash_ledger, self.book.position_ledger
        rows = []
        reserved_by_instrument: dict[str, int] = {}
        for order in execution.final_orders:
            if order.status in TERMINAL_ORDER_STATUSES:
                continue
            name = order.instrument_id
            shares = positions.sell_reservation_quantity(name, order.order_id)
            reserved_by_instrument[name] = reserved_by_instrument.get(name, 0) + shares
            rows.append(
                WorkingReservation(
                    order_id=order.order_id,
                    reserved_cash=cash.reserved_for_order(order.order_id),
                    reserved_shares=shares,
                )
            )
        if sum(row.reserved_cash for row in rows) != cash.reserved_cash or any(
            reserved_by_instrument.get(position.instrument_id, 0) != position.reserved_sell_quantity
            for position in positions.all_positions()
        ):
            raise ExecutionJournalError("Working orders do not reconcile to ledger reservations.")
        return tuple(rows)

    def capture(
        self,
        sequence: int,
        event_id: str,
        at: datetime,
        decisions: tuple[RiskDecision, ...],
        *,
        unresolved: tuple[str, ...] = (),
        reconciliation: ReconciliationReport | None = None,
    ) -> ExecutionJournalReceipt:
        execution = self.simulator.build_report()
        updates = tuple(
            order for order in execution.final_orders if self.orders.get(order.order_id) != order
        )
        transitions = tuple(
            event
            for event in execution.audit_events
            if event.event_sequence > self._audit_sequences.get(event.order_id, 0)
        )
        fills = execution.fills[len(self.fills) :]
        if len({fill.fill_id for fill in fills}) != len(fills) or any(
            fill.fill_id in self.fills for fill in fills
        ):
            raise ExecutionJournalError("Execution generated duplicate fill identities.")
        self.orders.update((order.order_id, order) for order in updates)
        self._audit_sequences.update(
            (event.order_id, event.event_sequence) for event in transitions
        )
        self.fills.update((fill.fill_id, fill) for fill in fills)
        cash = self.book.cash_ledger.entries
        positions = self.book.position_ledger.entries
        charges = self.book.cost_breakdowns
        receipt = ExecutionJournalReceipt(
            sequence=sequence,
            event_id=event_id,
            at_utc=at,
            decisions=decisions,
            order_updates=updates,
            transitions=transitions,
            fills=fills,
            cash_entries=cash[self._cash_count :],
            position_entries=positions[self._position_count :],
            charges=charges[self._charge_count :],
            reservations=self.reservations(execution),
            equity=self.book.value_portfolio(as_of_utc=at, record=False, track_diagnostics=False),
            loss=self.monitor.state(),
            unresolved_submissions=unresolved,
            reconciliation=reconciliation,
        )
        self._cash_count, self._position_count, self._charge_count = (
            len(cash),
            len(positions),
            len(charges),
        )
        return receipt

    def state(self, at: datetime) -> RecoveredExecution:
        self.book.verify_reconciliation(record=False)
        execution = self.simulator.build_report(observed_through_utc=at)
        return RecoveredExecution(
            execution=execution,
            equity=self.book.value_portfolio(as_of_utc=at, record=False, track_diagnostics=False),
            positions=self.book.position_ledger.all_positions(),
            reservations=self.reservations(execution),
            charges=self.book.cost_breakdowns,
            loss=self.monitor.state(),
            unresolved_submissions=(),
        )
