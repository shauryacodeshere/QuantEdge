"""Explicit version-one state layout for the governed synthetic execution projection."""

from collections import deque
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from hashlib import sha256
from typing import Any, Literal

from pydantic import TypeAdapter

from quantedge.backtesting.broker_reconciliation import ReconciliationReport
from quantedge.backtesting.execution_recovery import (
    ExecutionEvidence,
    ExecutionJournalError,
    ExecutionJournalReceipt,
    ExecutionProjection,
)
from quantedge.backtesting.execution_sim import _GovernedEntry, _ProtectionFailure
from quantedge.backtesting.fingerprints import canonical_bytes
from quantedge.backtesting.orders import (
    EntryRevalidationEvidence,
    FillRecord,
    InitialProtectionInterval,
    LiquidationEvent,
    LiquidationScope,
    OrderAuditEvent,
    OrderStateMachine,
    OrderStatus,
    SimulatedOrder,
)
from quantedge.backtesting.protection import _Exposure
from quantedge.market_data import IST, TradingDayEntry
from quantedge.portfolio import (
    MarketValuationQuote,
    OrderSide,
    PortfolioEquitySnapshot,
    ProductType,
    TransactionCostEngine,
    round_inr,
)
from quantedge.portfolio.cash_ledger import CashLedgerEntry, _UnsettledTranche
from quantedge.portfolio.equity_history import (
    EquityHistoryStreamWriter,
    canonical_equity_snapshot_bytes,
)
from quantedge.portfolio.fees import TransactionCostBreakdown
from quantedge.portfolio.position_ledger import PositionLedgerEntry, PositionState
from quantedge.risk import LossState, MarketEvidence
from quantedge.risk.contracts import RiskContract, UtcTime


@dataclass(frozen=True)
class _Field:
    """A fixed schema entry. Every target attribute and allowed type is defined in code."""

    adapter: TypeAdapter[Any]
    form: Literal["value", "map", "set", "deque"] = "value"

    def pack(self, value: Any) -> object:
        if self.form == "map":
            value = list(value.items())
        if self.form in ("set", "deque"):
            value = list(value)
        serialized = self.adapter.dump_python(value, mode="json")
        return sorted(serialized, key=canonical_bytes) if self.form == "set" else serialized

    def unpack(self, value: object) -> Any:
        decoded = self.adapter.validate_json(canonical_bytes(value))
        if self.form in ("map", "set"):
            converted = dict(decoded) if self.form == "map" else set(decoded)
            if len(converted) != len(decoded):
                raise ExecutionJournalError("Checkpoint contains duplicate state keys.")
            return converted
        if self.form == "deque":
            if len(decoded) > 16:
                raise ExecutionJournalError("Checkpoint protection history exceeds its bound.")
            return deque(decoded, maxlen=16)
        return decoded


def _field(annotation: Any, form: Literal["value", "map", "set", "deque"] = "value") -> _Field:
    return _Field(TypeAdapter(annotation), form)


def _counters(names: str) -> dict[str, _Field]:
    return {"_" + name: _field(int) for name in names.split()}


def _pack(obj: object, layout: dict[str, _Field]) -> dict[str, object]:
    return {key: codec.pack(getattr(obj, key)) for key, codec in layout.items()}


def _unpack(obj: object, state: dict[str, object], layout: dict[str, _Field]) -> None:
    if state.keys() != layout.keys():
        raise ExecutionJournalError("Checkpoint state fields differ from the supported layout.")
    for key, codec in layout.items():
        setattr(obj, key, codec.unpack(state[key]))


_CASH = {
    "_total_cash": _field(Decimal),
    "_reserved_cash": _field(Decimal),
    "_unsettled_cash": _field(Decimal),
    "_buy_reservations": _field(list[tuple[str, Decimal]], "map"),
    "_unsettled_tranches": _field(list[_UnsettledTranche]),
    "_last_settled_trading_date": _field(date | None),
    "_entries": _field(list[CashLedgerEntry]),
    "_tranche_seq": _field(int),
    "_cumulative_transaction_costs": _field(Decimal),
}
_POSITIONS = {
    "_positions": _field(list[tuple[str, PositionState]], "map"),
    "_sell_reservations": _field(list[tuple[str, dict[str, int]]], "map"),
    "_entries": _field(list[PositionLedgerEntry]),
    "_reservation_owners": _field(list[tuple[tuple[str, str], str]], "map"),
}
_FEES = {
    "_order_accruals": _field(list[tuple[tuple[str, str], Decimal]], "map"),
    "_day_accruals": _field(list[tuple[tuple[str, date, str, str], Decimal]], "map"),
    "_committed_fill_ids": _field(list[str], "set"),
}
_BOOK = {
    "_latest_quotes": _field(list[tuple[str, MarketValuationQuote]], "map"),
    "_seen_fill_ids": _field(list[str], "set"),
    "_cost_breakdowns": _field(list[TransactionCostBreakdown]),
    "_order_products": _field(list[tuple[str, ProductType]], "map"),
    "_order_owners": _field(list[tuple[str, tuple[str, str, OrderSide]]], "map"),
    "_seeded_initial_equity_offset": _field(Decimal),
    **_counters("""
        orders_admitted orders_rejected_admission fills_applied fills_rejected_duplicate
        fills_rejected_insufficient_cash fills_quantity_reduced_for_cash fills_rejected_inventory
        cash_overrun_events stale_valuation_events unvalued_position_events intraday_eod_conversions
        intraday_eod_rejections unsettled_cash_blocks reconciliation_checks_passed
    """),
}
_SIMULATOR = {
    "_entry_revalidation": _field(list[EntryRevalidationEvidence]),
    "_governed_entries": _field(list[tuple[str, _GovernedEntry]], "map"),
    "_entry_controls_faulted": _field(bool),
    "_protection_failures": _field(list[tuple[tuple[str, str], _ProtectionFailure]], "map"),
    "_failed_protection_cancellations": _field(list[str], "set"),
    "_used_pretrade_checks": _field(bool),
    "_governed_cutoff": _field(UtcTime | None),
    "_mark_ends": _field(list[tuple[str, UtcTime]], "map"),
    "_intraday_session": _field(TradingDayEntry | None),
    "_liquidation_events": _field(list[LiquidationEvent]),
    "_square_off_attempts": _field(list[LiquidationScope], "set"),
    "_emergency_scopes": _field(list[LiquidationScope], "set"),
    "_intraday_session_finalized": _field(bool),
    "_intraday_rollover_failed": _field(bool),
    "_submission_seq": _field(list[tuple[str, int]], "map"),
    "_fill_seq_by_order": _field(list[tuple[str, int]], "map"),
    "_fills": _field(list[FillRecord]),
    "_simulated_positions": _field(list[tuple[str, int]], "map"),
    "_last_processed_ist_date": _field(date | None),
    "_last_close_utc_by_date": _field(list[tuple[date, UtcTime]], "map"),
    "_last_bar_open_utc_by_inst_tf": _field(list[tuple[tuple[str, str], UtcTime]], "map"),
    "_active_order_ids_by_inst": _field(list[tuple[str, list[str]]], "map"),
    "_pretrade_buy_plans": _field(list[tuple[str, tuple[Decimal, Decimal]]], "map"),
    **_counters("""
        order_sequence coordination_seq orders_submitted orders_accepted orders_rejected
        stop_activations gap_stop_activations gap_limit_fills ambiguous_intrabar_events
        ambiguous_stop_limit_deferred ambiguous_stop_vs_target_events
        ambiguous_same_bar_roundtrip_events skipped_pre_eligibility_bars zero_volume_skips
        incomplete_or_missing_bar_skips liquidity_constrained_partials session_filtered_skips
        inventory_rejected_sells inventory_capped_fills coordinated_exit_cancellations
        duplicate_bar_skips
        out_of_bar_range_fills out_of_bar_range_rejections
    """),
}
_PROTECTION = {
    "_entries": _field(
        list[tuple[tuple[str, str], tuple[str, Decimal, Decimal, Decimal | None]]], "map"
    ),
    "_held": _field(list[tuple[tuple[str, str], _Exposure]], "map"),
    "_recent": _field(list[InitialProtectionInterval], "deque"),
    "_mae": _field(Decimal),
    "_possible_mae": _field(Decimal),
    **_counters(
        "fills peak_quantity recognition latency never_protected candles confirmed ambiguous"
    ),
}
_ALLOCATOR = {"_remaining_budgets": _field(list[tuple[tuple[str, UtcTime], int]], "map")}
_PROJECTION = {
    "at": _field(UtcTime),
    "_earliest": _field(UtcTime),
    "_warmup": _field(bool),
    "_broker_report": _field(ReconciliationReport | None),
    "_broker_ready": _field(bool),
    "_broker_sequence": _field(int),
    "_broker_snapshot_sha": _field(str | None),
    "_broker_usable_snapshot_sha": _field(str | None),
    "_broker_checked_through": _field(UtcTime),
    "_submitted": _field(list[tuple[str, UtcTime]], "map"),
    "_broker_orders": _field(list[tuple[str, str]], "map"),
    "_broker_fills": _field(list[tuple[str, str]], "map"),
    "_has_observation": _field(bool),
    "_markets": _field(list[tuple[str, MarketEvidence]], "map"),
    "_finished": _field(bool),
    "_intents": _field(list[str], "set"),
    "_intent_keys": _field(list[str], "set"),
    "_unresolved": _field(list[tuple[str, str]], "map"),
}


class _MachineState(RiskContract):
    order: SimulatedOrder
    events: tuple[OrderAuditEvent, ...]
    total_notional: Decimal

    def build(self) -> OrderStateMachine:
        if (
            not self.events
            or self.events[0].to_status != OrderStatus.CREATED
            or self.events[-1].to_status != self.order.status
            or any(
                event.event_sequence != seq or event.order_id != self.order.order_id
                for seq, event in enumerate(self.events, 1)
            )
            or tuple(event.fill_id for event in self.events if event.fill_id is not None)
            != self.order.processed_fill_ids
        ):
            raise ExecutionJournalError("Checkpoint order audit chain is inconsistent.")
        machine = OrderStateMachine(self.order.model_copy(update={"status": OrderStatus.CREATED}))
        machine._events = list(self.events)
        machine.restore_state(
            {
                "order": self.order,
                "seen_fill_ids": self.order.processed_fill_ids,
                "total_notional": self.total_notional,
                "events_len": len(self.events),
            }
        )
        return machine


class EconomicCheckpoint(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    cash: dict[str, object]
    positions: dict[str, object]
    fees: dict[str, object]
    accounting: dict[str, object]
    equity_history: tuple[PortfolioEquitySnapshot, ...]
    orders: tuple[_MachineState, ...]
    simulator: dict[str, object]
    protection: dict[str, object]
    liquidity: dict[str, object]
    loss_tail: tuple[LossState, ...]

    @classmethod
    def capture(cls, evidence: ExecutionEvidence) -> "EconomicCheckpoint":
        book, sim = evidence.book, evidence.simulator
        if sim.protection_audit is None:
            raise ExecutionJournalError("Checkpoint requires governed protection evidence.")
        book.verify_reconciliation(record=False)
        return cls(
            cash=_pack(book.cash_ledger, _CASH),
            positions=_pack(book.position_ledger, _POSITIONS),
            fees=_pack(book._cost_engine, _FEES),
            accounting=_pack(book, _BOOK),
            equity_history=tuple(book.iter_complete_equity_history()),
            orders=tuple(
                _MachineState(
                    order=machine.order,
                    events=machine.events,
                    total_notional=machine._total_notional,
                )
                for machine in sim._machines.values()
            ),
            simulator=_pack(sim, _SIMULATOR),
            protection=_pack(sim.protection_audit, _PROTECTION),
            liquidity=_pack(sim._allocator, _ALLOCATOR),
            loss_tail=evidence.monitor.checkpoint_tail(),
        )

    def restore(self, evidence: ExecutionEvidence) -> None:
        """Restore only into a fresh private governed projection."""
        book, sim = evidence.book, evidence.simulator
        if sim.protection_audit is None or not self.equity_history or sim._machines:
            raise ExecutionJournalError(
                "Checkpoint requires a fresh governed execution projection."
            )
        _unpack(book.cash_ledger, self.cash, _CASH)
        _unpack(book.position_ledger, self.positions, _POSITIONS)
        _unpack(book._cost_engine, self.fees, _FEES)
        _unpack(book, self.accounting, _BOOK)
        _unpack(sim, self.simulator, _SIMULATOR)
        _unpack(sim.protection_audit, self.protection, _PROTECTION)
        _unpack(sim._allocator, self.liquidity, _ALLOCATOR)
        sim._machines = {row.order.order_id: row.build() for row in self.orders}
        if (
            len(sim._machines) != len(self.orders)
            or sim._machines.keys() != sim._submission_seq.keys()
        ):
            raise ExecutionJournalError(
                "Checkpoint order identity or submission sequence is invalid."
            )
        book._equity_stream.close()
        book._equity_stream = EquityHistoryStreamWriter()
        book._equity_snapshots.clear()
        book._equity_hasher = sha256()
        for snapshot in self.equity_history:
            book._equity_stream.append(snapshot)
            book._equity_snapshots.append(snapshot)
            book._equity_hasher.update(canonical_equity_snapshot_bytes(snapshot))
        book._latest_snapshot = self.equity_history[-1]
        book._equity_snapshot_count = len(self.equity_history)
        book._costs_hasher = sha256()
        for row in book.cost_breakdowns:
            book._costs_hasher.update(canonical_bytes(row.model_dump(mode="json")))
        evidence.monitor.restore_checkpoint_tail(self.loss_tail)

        execution = sim.build_report()
        if (
            len({fill.fill_id for fill in execution.fills}) != len(execution.fills)
            or {fill.fill_id for fill in execution.fills} != book._seen_fill_ids
            or len(execution.fills) != len(book.cost_breakdowns)
        ):
            raise ExecutionJournalError("Checkpoint fills and accounting fees disagree.")
        evidence.orders = {row.order_id: row for row in execution.final_orders}
        fee_engine = book._cost_engine
        regenerated = TransactionCostEngine(
            registry=fee_engine.registry, require_verified=fee_engine._require_verified
        )
        for fill, charge in zip(execution.fills, book.cost_breakdowns, strict=True):
            order = evidence.orders.get(fill.order_id)
            if order is None or (order.instrument_id, order.side) != (
                fill.instrument_id,
                fill.side,
            ):
                raise ExecutionJournalError("Checkpoint fill is missing its accounting order.")
            priced = regenerated.compute_fill_cost(
                order_id=fill.order_id,
                instrument_id=fill.instrument_id,
                trading_date=(fill.recognized_at_utc or fill.visible_to_strategy_at_utc)
                .astimezone(IST)
                .date(),
                side=fill.side,
                product_type=order.product_type or book.policy.default_product_type,
                gross_notional=round_inr(fill.execution_price * fill.quantity),
                slippage_attribution=round_inr(fill.slippage_per_share * fill.quantity),
                fill_id=fill.fill_id,
            )
            if priced != charge:
                raise ExecutionJournalError("Checkpoint charges contradict historical fills.")
        if regenerated.snapshot_state() != fee_engine.snapshot_state():
            raise ExecutionJournalError("Checkpoint fee accruals contradict historical fills.")
        evidence.fills = {fill.fill_id: fill for fill in execution.fills}
        evidence._audit_sequences = {
            event.order_id: event.event_sequence for event in execution.audit_events
        }
        evidence._cash_count = len(book.cash_ledger.entries)
        evidence._position_count = len(book.position_ledger.entries)
        evidence._charge_count = len(book.cost_breakdowns)


class LocalExecutionCheckpoint(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    economy: EconomicCheckpoint
    projection: dict[str, object]

    @classmethod
    def capture(cls, projection: ExecutionProjection) -> "LocalExecutionCheckpoint":
        return cls(
            economy=EconomicCheckpoint.capture(projection._evidence),
            projection=_pack(projection, _PROJECTION),
        )

    def restore(self, projection: ExecutionProjection, anchor: ExecutionJournalReceipt) -> None:
        _unpack(projection, self.projection, _PROJECTION)
        self.economy.restore(projection._evidence)
        state = projection.recovered_state()
        if (
            projection.at != anchor.at_utc
            or state.equity != anchor.equity
            or state.loss != anchor.loss
            or state.reservations != anchor.reservations
            or state.reconciliation != anchor.reconciliation
            or state.unresolved_submissions != anchor.unresolved_submissions
            or any(
                projection._evidence.orders.get(row.order_id) != row for row in anchor.order_updates
            )
            or any(projection._evidence.fills.get(row.fill_id) != row for row in anchor.fills)
            or (
                anchor.cash_entries
                and anchor.cash_entries
                != projection.book.cash_ledger.entries[-len(anchor.cash_entries) :]
            )
            or (
                anchor.position_entries
                and anchor.position_entries
                != projection.book.position_ledger.entries[-len(anchor.position_entries) :]
            )
            or (anchor.charges and anchor.charges != state.charges[-len(anchor.charges) :])
        ):
            raise ExecutionJournalError("Checkpoint state contradicts its committed receipt.")


class CheckpointPrefixEvidence:
    """Compare historical journal deltas to the restored financial records."""

    def __init__(self, projection: ExecutionProjection) -> None:
        evidence = projection._evidence
        self._current = evidence
        self._cash = iter(evidence.book.cash_ledger.entries)
        self._positions = iter(evidence.book.position_ledger.entries)
        self._charges = iter(evidence.book.cost_breakdowns)
        self._fills = iter(evidence.fills.values())
        audit = evidence.simulator.build_report().audit_events
        self._audit = {(row.order_id, row.event_sequence): row for row in audit}
        self._orders: dict[str, SimulatedOrder] = {}

    def observe(self, receipt: ExecutionJournalReceipt) -> None:
        for records, expected in (
            (receipt.cash_entries, self._cash),
            (receipt.position_entries, self._positions),
            (receipt.charges, self._charges),
            (receipt.fills, self._fills),
        ):
            if any(row != next(expected, None) for row in records):
                raise ExecutionJournalError(
                    "Checkpoint contradicts historical accounting evidence."
                )
        if any(
            self._audit.pop((row.order_id, row.event_sequence), None) != row
            for row in receipt.transitions
        ):
            raise ExecutionJournalError("Checkpoint contradicts historical order transitions.")
        self._orders.update((row.order_id, row) for row in receipt.order_updates)

    def finish(self) -> None:
        if (
            any(
                next(cursor, None) is not None
                for cursor in (
                    self._cash,
                    self._positions,
                    self._charges,
                    self._fills,
                )
            )
            or self._audit
            or self._orders != self._current.orders
        ):
            raise ExecutionJournalError("Checkpoint historical evidence is incomplete.")
