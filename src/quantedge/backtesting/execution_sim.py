"""Conservative causal OHLC-based execution simulator for cash equities."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.backtesting.liquidity import BarLiquidityAllocator, LiquidityPolicy
from quantedge.backtesting.orders import (
    TERMINAL_ORDER_STATUSES,
    ExecutionDiagnostics,
    ExecutionReport,
    FillRecord,
    OrderAuditEvent,
    OrderExecutionError,
    OrderStateMachine,
    OrderStatus,
    SimulatedOrder,
    compute_deterministic_fill_id,
    compute_deterministic_order_id,
)
from quantedge.backtesting.protection import ProtectionAudit
from quantedge.backtesting.slippage import (
    FixedBpsSlippageModel,
    TickBasedSlippageModel,
    ZeroSlippageModel,
    align_price_to_tick,
    is_price_aligned_to_tick,
)
from quantedge.core import ExecutionMode
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    ExchangeCalendar,
    InstrumentNotFoundError,
    InstrumentRegistry,
    InstrumentType,
    SessionClassification,
    SessionType,
    Timeframe,
)
from quantedge.portfolio import (
    ExecutionAtomicity,
    OrderIntent,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    PortfolioError,
    ProductType,
    TimeInForce,
)
from quantedge.strategies.contracts import CandleObservation, ObservationBatch


class AmbiguousIntrabarPolicy(StrEnum):
    """Explicit handling rules when OHLC bars contain unresolved intrabar sequences."""

    CONSERVATIVE_ADVERSE_FIRST = "CONSERVATIVE_ADVERSE_FIRST"
    SKIP_AMBIGUOUS = "SKIP_AMBIGUOUS"
    OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC = "OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC"


class FillTimingAssumption(StrEnum):
    """Causal rule governing earliest candle bar eligible to simulate order execution."""

    STRICT_FULL_BAR_AFTER_ELIGIBILITY = "STRICT_FULL_BAR_AFTER_ELIGIBILITY"


class OutOfRangeFillPricePolicy(StrEnum):
    """Explicit handling when adverse slippage puts modelled fill outside `[bar.low, bar.high]`."""

    ALLOW_AND_RECORD = "ALLOW_AND_RECORD"
    CLAMP_TO_BAR_RANGE = "CLAMP_TO_BAR_RANGE"
    REJECT_FILL = "REJECT_FILL"


class SimulationExecutionPolicy(BaseModel):
    """Immutable, fail-closed simulation policy for OHLC equity execution."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    execution_timeframe: Timeframe = Field(default=Timeframe.M1)
    ambiguity_policy: AmbiguousIntrabarPolicy = Field(
        default=AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST
    )
    timing_assumption: FillTimingAssumption = Field(
        default=FillTimingAssumption.STRICT_FULL_BAR_AFTER_ELIGIBILITY
    )
    out_of_range_price_policy: OutOfRangeFillPricePolicy = Field(
        default=OutOfRangeFillPricePolicy.ALLOW_AND_RECORD
    )
    enforce_sell_inventory_reservation: bool = Field(default=True)
    require_limit_cross: bool = Field(default=True)
    allow_limit_touch_fill: bool = Field(default=False)
    allow_post_close_execution: bool = Field(default=False)
    allow_special_session_execution: bool = Field(default=True)
    require_verified_calendar: bool = Field(default=True)
    equity_only: Literal[True] = True
    short_selling_disabled: Literal[True] = True
    leverage_disabled: Literal[True] = True
    allow_live_execution: Literal[False] = False
    liquidity_policy: LiquidityPolicy = Field(default_factory=LiquidityPolicy)
    slippage_model: ZeroSlippageModel | FixedBpsSlippageModel | TickBasedSlippageModel = Field(
        default_factory=ZeroSlippageModel
    )

    @model_validator(mode="after")
    def _validate_consistency(self) -> SimulationExecutionPolicy:
        if self.require_limit_cross and self.allow_limit_touch_fill:
            raise ValueError(
                "SimulationExecutionPolicy cannot set both require_limit_cross=True and "
                "allow_limit_touch_fill=True."
            )
        return self

    def policy_digest(self) -> str:
        """Compute deterministic SHA-256 digest of execution, slippage, and liquidity policies."""
        payload = self.model_dump(mode="json")
        payload["slippage_model_type"] = type(self.slippage_model).__name__
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class _FillCandidate:
    reference_price: Decimal
    fill_time_utc: datetime
    visible_at_utc: datetime
    is_opening_gap_fill: bool
    note: str
    activated_stop_at_utc: datetime | None = None
    is_gap_stop_trigger: bool = False
    is_gap_limit_fill: bool = False


class OhlcExecutionSimulator:
    """Deterministic, causal OHLC simulator enforcing order lifecycle & ambiguity controls."""

    def __init__(
        self,
        *,
        policy: SimulationExecutionPolicy | None = None,
        accountant: PortfolioAccountant | None = None,
        allow_delivery_carry: bool = False,
        audit_protection: bool = False,
        _commit_fault_hook: Callable[[str], None] | None = None,
    ) -> None:
        self._policy = policy or SimulationExecutionPolicy()
        self._accountant = accountant
        self._allow_delivery_carry = allow_delivery_carry
        self.protection_audit = ProtectionAudit() if audit_protection else None
        self._commit_fault_hook = _commit_fault_hook
        self._allocator = BarLiquidityAllocator(self._policy.liquidity_policy)
        self._machines: dict[str, OrderStateMachine] = {}
        self._submission_seq: dict[str, int] = {}
        self._order_sequence = 0
        self._fill_seq_by_order: dict[str, int] = {}
        self._fills: list[FillRecord] = []
        self._simulated_positions: dict[str, int] = {}
        self._last_processed_ist_date: date | None = None
        self._last_close_utc_by_date: dict[date, datetime] = {}
        self._last_bar_open_utc_by_inst_tf: dict[tuple[str, str], datetime] = {}
        self._active_order_ids_by_inst: dict[str, list[str]] = {}
        self._coordination_seq = 0

        # Structured diagnostic counters
        self._orders_submitted = 0
        self._orders_accepted = 0
        self._orders_rejected = 0
        self._stop_activations = 0
        self._gap_stop_activations = 0
        self._gap_limit_fills = 0
        self._ambiguous_intrabar_events = 0
        self._ambiguous_stop_limit_deferred = 0
        self._ambiguous_stop_vs_target_events = 0
        self._ambiguous_same_bar_roundtrip_events = 0
        self._skipped_pre_eligibility_bars = 0
        self._zero_volume_skips = 0
        self._incomplete_or_missing_bar_skips = 0
        self._liquidity_constrained_partials = 0
        self._session_filtered_skips = 0
        self._inventory_rejected_sells = 0
        self._inventory_capped_fills = 0
        self._coordinated_exit_cancellations = 0
        self._duplicate_bar_skips = 0
        self._out_of_bar_range_fills = 0
        self._out_of_bar_range_rejections = 0

    @property
    def policy(self) -> SimulationExecutionPolicy:
        """Return immutable simulation execution policy."""
        return self._policy

    @property
    def accountant(self) -> PortfolioAccountant | None:
        """Return attached authoritative `PortfolioAccountant`, or None in standalone mode."""
        return self._accountant

    def seed_position(self, instrument_id: str, quantity: int) -> None:
        """Initialize an existing long cash-equity share balance prior to order submission."""
        if self._accountant is not None:
            raise OrderExecutionError(
                "In integrated accounting mode, seed positions directly on PortfolioAccountant."
            )
        if quantity < 0:
            raise OrderExecutionError("Short positions are disallowed; quantity must be >= 0.")
        reserved = self.reserved_sell_for(instrument_id)
        if quantity < reserved:
            raise OrderExecutionError(
                f"Cannot set position ({quantity}) below active reserved sell shares ({reserved}) "
                f"for {instrument_id!r}."
            )
        self._simulated_positions[instrument_id] = quantity

    def position_for(self, instrument_id: str) -> int:
        """Return authoritative long shares currently held for `instrument_id`."""
        if self._accountant is not None:
            return self._accountant.position_for(instrument_id)
        return self._simulated_positions.get(instrument_id, 0)

    def reserved_sell_for(self, instrument_id: str) -> int:
        """Return shares reserved by active standalone/coordinated `SELL` orders."""
        if self._accountant is not None:
            return self._accountant.position_ledger.reserved_sell_for(instrument_id)
        groups: dict[str, int] = {}
        for oid in self._active_order_ids_by_inst.get(instrument_id, ()):
            order = self._machines[oid].order
            if order.side != OrderSide.SELL or order.status in TERMINAL_ORDER_STATUSES:
                continue
            group_key = order.exit_coordination_group or order.order_id
            prev = groups.get(group_key, 0)
            if order.remaining_quantity > prev:
                groups[group_key] = order.remaining_quantity
        return sum(groups.values())

    def available_to_sell_for(self, instrument_id: str) -> int:
        """Return unreserved long shares available for new independent `SELL` orders."""
        if self._accountant is not None:
            return self._accountant.position_ledger.available_sell_for(instrument_id)
        return max(0, self.position_for(instrument_id) - self.reserved_sell_for(instrument_id))

    def visible_fills_as_of(self, as_of_utc: datetime) -> tuple[FillRecord, ...]:
        """Return only fills whose strategy visibility time is `<= as_of_utc`."""
        cutoff = as_of_utc.astimezone(UTC)
        return tuple(f for f in self._fills if f.visible_to_strategy_at_utc <= cutoff)

    def visible_events_as_of(self, as_of_utc: datetime) -> tuple[OrderAuditEvent, ...]:
        """Return ordered audit events visible to strategies as of `as_of_utc`."""
        cutoff = as_of_utc.astimezone(UTC)
        out: list[OrderAuditEvent] = []
        for oid in sorted(self._machines, key=lambda item: self._submission_seq[item]):
            for ev in self._machines[oid].events:
                if ev.visible_to_strategy_at_utc <= cutoff:
                    out.append(ev)
        return tuple(out)

    def submit_intent(
        self,
        intent: OrderIntent,
        *,
        registry: InstrumentRegistry,
        as_of_utc: datetime | None = None,
        existing_long_positions: Mapping[str, int] | None = None,
        reference_prices: Mapping[str, Decimal] | None = None,
    ) -> tuple[SimulatedOrder, ...]:
        """Validate and register an `OrderIntent` into simulated lifecycle state machines."""
        if intent.execution_mode != ExecutionMode.BACKTEST:
            raise OrderExecutionError(
                f"Execution mode {intent.execution_mode.value!r} blocked; BACKTEST required."
            )
        if intent.execution_atomicity != ExecutionAtomicity.INDEPENDENT:
            raise OrderExecutionError(
                f"Unsupported multi-leg execution_atomicity {intent.execution_atomicity.value!r}; "
                "Phase 2B supports INDEPENDENT execution only."
            )
        if self._accountant is not None and existing_long_positions is not None:
            raise OrderExecutionError(
                "existing_long_positions cannot override authoritative PortfolioAccountant."
            )
        check_utc = (as_of_utc or intent.processing_time_utc).astimezone(UTC)
        as_of_date = check_utc.astimezone(IST).date()

        if existing_long_positions is not None:
            for inst_id, qty in existing_long_positions.items():
                if qty < 0:
                    raise OrderExecutionError(
                        f"Negative position ({qty}) disallowed for {inst_id!r}."
                    )
                reserved = self.reserved_sell_for(inst_id)
                if qty < reserved:
                    raise OrderExecutionError(
                        f"Provided position ({qty}) is below active reserved sell shares "
                        f"({reserved}) for {inst_id!r}."
                    )
                self._simulated_positions[inst_id] = qty

        return self._submit_intent_internal(
            intent=intent,
            registry=registry,
            check_utc=check_utc,
            as_of_date=as_of_date,
            exit_coordination_group=None,
            reference_prices=reference_prices,
        )

    def submit_protective_exit_pair(
        self,
        *,
        stop_intent: OrderIntent,
        target_intent: OrderIntent,
        registry: InstrumentRegistry,
        as_of_utc: datetime | None = None,
    ) -> tuple[SimulatedOrder, SimulatedOrder]:
        """Register one coordinated long protective stop + target limit exit pair.

        Limitations:
        - Supports single-leg `EQUITY` `SELL` exit pairs on the same `instrument_id` ONLY
          (one `STOP_MARKET`/`STOP_LIMIT` stop + one `LIMIT` profit target sharing the long
          holding cap so both cannot double-liquidate the same position).
        - Does NOT claim exchange-native real-time OCO semantics on intrabar ticks or support
          multi-instrument / multi-leg / buy-side paired brackets (rejected explicitly).
        """
        if len(stop_intent.legs) != 1 or len(target_intent.legs) != 1:
            raise OrderExecutionError(
                "Protective exit pairs require single-leg OrderIntents; multi-leg OCO unsupported."
            )
        stop_leg = stop_intent.legs[0]
        target_leg = target_intent.legs[0]
        if stop_leg.instrument_id != target_leg.instrument_id:
            raise OrderExecutionError(
                "Protective exit pairs must target the exact same instrument_id."
            )
        if stop_leg.side != OrderSide.SELL or target_leg.side != OrderSide.SELL:
            raise OrderExecutionError(
                "Protective exit pairs support SELL long-liquidation exits only."
            )
        if stop_leg.order_type not in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT):
            raise OrderExecutionError(
                f"stop_intent must use STOP_MARKET or STOP_LIMIT, got {stop_leg.order_type.value}."
            )
        if target_leg.order_type != OrderType.LIMIT:
            raise OrderExecutionError(
                f"target_intent must use LIMIT, got {target_leg.order_type.value}."
            )
        for it in (stop_intent, target_intent):
            if it.execution_mode != ExecutionMode.BACKTEST:
                raise OrderExecutionError(
                    f"Execution mode {it.execution_mode.value!r} blocked; BACKTEST required."
                )
            if it.execution_atomicity != ExecutionAtomicity.INDEPENDENT:
                raise OrderExecutionError(
                    f"Unsupported execution_atomicity {it.execution_atomicity.value!r} "
                    "in protective exit pair."
                )

        check_utc = (
            as_of_utc or max(stop_intent.processing_time_utc, target_intent.processing_time_utc)
        ).astimezone(UTC)
        as_of_date = check_utc.astimezone(IST).date()

        # Verify joint inventory cap against unreserved holdings before admitting either leg.
        max_leg_qty = max(stop_leg.quantity, target_leg.quantity)
        unreserved = self.available_to_sell_for(stop_leg.instrument_id)
        self._coordination_seq += 1
        group_id = f"exitgrp_{self._coordination_seq:06d}"

        if self._policy.enforce_sell_inventory_reservation and max_leg_qty > unreserved:
            o1 = self._submit_intent_internal(
                intent=stop_intent,
                registry=registry,
                check_utc=check_utc,
                as_of_date=as_of_date,
                exit_coordination_group=None,
                force_inventory_rejection=(
                    f"INVENTORY_RESERVATION_EXCEEDED:available={unreserved}:requested={max_leg_qty}"
                ),
            )[0]
            o2 = self._submit_intent_internal(
                intent=target_intent,
                registry=registry,
                check_utc=check_utc,
                as_of_date=as_of_date,
                exit_coordination_group=None,
                force_inventory_rejection=(
                    f"INVENTORY_RESERVATION_EXCEEDED:available={unreserved}:requested={max_leg_qty}"
                ),
            )[0]
            return (o1, o2)

        o1 = self._submit_intent_internal(
            intent=stop_intent,
            registry=registry,
            check_utc=check_utc,
            as_of_date=as_of_date,
            exit_coordination_group=group_id,
        )[0]
        if o1.status == OrderStatus.REJECTED:
            o2 = self._submit_intent_internal(
                intent=target_intent,
                registry=registry,
                check_utc=check_utc,
                as_of_date=as_of_date,
                exit_coordination_group=None,
                force_inventory_rejection=o1.rejection_reason or "PAIR_LEG1_REJECTED",
            )[0]
            return (o1, o2)
        o2 = self._submit_intent_internal(
            intent=target_intent,
            registry=registry,
            check_utc=check_utc,
            as_of_date=as_of_date,
            exit_coordination_group=group_id,
        )[0]
        return (o1, o2)

    def _submit_intent_internal(
        self,
        *,
        intent: OrderIntent,
        registry: InstrumentRegistry,
        check_utc: datetime,
        as_of_date: date,
        exit_coordination_group: str | None,
        force_inventory_rejection: str | None = None,
        reference_prices: Mapping[str, Decimal] | None = None,
    ) -> tuple[SimulatedOrder, ...]:
        created_orders: list[SimulatedOrder] = []
        # Track intra-intent sell reservations across multiple SELL legs inside one intent.
        pending_intent_sell_reserved: dict[str, int] = {}
        effective_earliest = max(intent.earliest_executable_time_utc, check_utc)

        for idx, leg in enumerate(intent.legs):
            self._order_sequence += 1
            self._orders_submitted += 1
            order_id = compute_deterministic_order_id(
                intent_id=intent.intent_id,
                instrument_id=leg.instrument_id,
                leg_index=idx,
                sequence_number=self._order_sequence,
            )

            inst = registry.find(leg.instrument_id)
            rejection_reason: str | None = force_inventory_rejection
            tick_size = Decimal("0.05")
            lot_size = 1

            if leg.time_in_force == TimeInForce.GTC and (
                not self._allow_delivery_carry
                or self._accountant is None
                or self._accountant.policy.default_product_type != ProductType.DELIVERY
                or intent.product_type != ProductType.DELIVERY
                or leg.side != OrderSide.SELL
                or leg.order_type not in (OrderType.MARKET, OrderType.STOP_MARKET)
            ):
                rejection_reason = "UNSUPPORTED_DELIVERY_CARRY_ORDER"

            if rejection_reason is None:
                if inst is None:
                    rejection_reason = f"UNKNOWN_INSTRUMENT:{leg.instrument_id}"
                elif inst.instrument_type != InstrumentType.EQUITY:
                    rejection_reason = (
                        f"UNSUPPORTED_INSTRUMENT_TYPE:{inst.instrument_type.value}:EQUITY_ONLY"
                    )
                elif not inst.is_tradable_on(as_of_date):
                    status = inst.trading_status_on(as_of_date)
                    rejection_reason = f"INSTRUMENT_NOT_TRADABLE:{status.value}"
                else:
                    try:
                        spec = inst.specification_on(as_of_date)
                    except InstrumentNotFoundError:
                        rejection_reason = f"MISSING_SPECIFICATION:{leg.instrument_id}"
                    else:
                        tick_size = spec.tick_size
                        lot_size = spec.lot_size
                        if not spec.is_tradable:
                            rejection_reason = f"SPEC_NON_TRADABLE:{leg.instrument_id}"
                        elif leg.quantity % spec.lot_size != 0:
                            rejection_reason = (
                                f"LOT_SIZE_MISMATCH:qty={leg.quantity}:lot={spec.lot_size}"
                            )
                        elif leg.limit_price is not None and not is_price_aligned_to_tick(
                            leg.limit_price, spec.tick_size
                        ):
                            rejection_reason = (
                                f"LIMIT_TICK_MISALIGNED:{leg.limit_price}:tick={spec.tick_size}"
                            )
                        elif leg.stop_price is not None and not is_price_aligned_to_tick(
                            leg.stop_price, spec.tick_size
                        ):
                            rejection_reason = (
                                f"STOP_TICK_MISALIGNED:{leg.stop_price}:tick={spec.tick_size}"
                            )

            if (
                rejection_reason is None
                and self._policy.short_selling_disabled
                and leg.side == OrderSide.SELL
            ):
                held = self.position_for(leg.instrument_id)
                if exit_coordination_group is not None:
                    if leg.quantity > held:
                        rejection_reason = (
                            f"SHORT_SELL_DISALLOWED:requested={leg.quantity}:held={held}"
                        )
                        self._inventory_rejected_sells += 1
                elif self._policy.enforce_sell_inventory_reservation:
                    available = self.available_to_sell_for(
                        leg.instrument_id
                    ) - pending_intent_sell_reserved.get(leg.instrument_id, 0)
                    if leg.quantity > available:
                        rejection_reason = (
                            f"SHORT_SELL_DISALLOWED:requested={leg.quantity}:"
                            f"available_unreserved={max(0, available)}:held={held}"
                        )
                        self._inventory_rejected_sells += 1
                elif leg.quantity > held:
                    rejection_reason = f"SHORT_SELL_DISALLOWED:requested={leg.quantity}:held={held}"
                    self._inventory_rejected_sells += 1

            # Reserve cash (BUY) or inventory (SELL) inside PortfolioAccountant when attached.
            eff_product: ProductType | None = None
            if rejection_reason is None and self._accountant is not None:
                eff_product = intent.product_type or self._accountant.policy.default_product_type
                if leg.side == OrderSide.BUY:
                    ref_px = (
                        leg.limit_price
                        or leg.stop_price
                        or (reference_prices.get(leg.instrument_id) if reference_prices else None)
                        or (
                            self._accountant._latest_quotes[leg.instrument_id].price
                            if leg.instrument_id in self._accountant._latest_quotes
                            else None
                        )
                    )
                    if (
                        ref_px is None
                        and intent.estimated_notional > Decimal("0")
                        and len(intent.legs) == 1
                    ):
                        ref_px = intent.estimated_notional / Decimal(leg.quantity)
                    if ref_px is None or ref_px <= Decimal("0"):
                        rejection_reason = f"MISSING_BUY_REFERENCE_PRICE:{leg.instrument_id}"
                    else:
                        try:
                            self._accountant.admit_and_reserve_buy(
                                order_id=order_id,
                                instrument_id=leg.instrument_id,
                                quantity=leg.quantity,
                                reference_price=ref_px,
                                order_type=leg.order_type,
                                limit_price=leg.limit_price,
                                product_type=eff_product,
                                at_utc=check_utc,
                            )
                        except PortfolioError as exc:
                            rejection_reason = f"PORTFOLIO_ADMISSION_REJECTED:{exc}"
                else:
                    try:
                        self._accountant.admit_and_reserve_sell(
                            order_id=order_id,
                            instrument_id=leg.instrument_id,
                            quantity=leg.quantity,
                            product_type=eff_product,
                            at_utc=check_utc,
                            reservation_key=exit_coordination_group or order_id,
                            allow_shared_group=(exit_coordination_group is not None),
                        )
                    except PortfolioError as exc:
                        rejection_reason = f"PORTFOLIO_SELL_REJECTED:{exc}"
                        self._inventory_rejected_sells += 1

            initial = SimulatedOrder(
                schema_version="1.1.0" if leg.time_in_force == TimeInForce.GTC else "1.0.0",
                order_id=order_id,
                intent_id=intent.intent_id,
                idempotency_key=f"{intent.idempotency_key}:leg_{idx}",
                strategy_id=intent.strategy_id,
                execution_mode=intent.execution_mode,
                instrument_id=leg.instrument_id,
                side=leg.side,
                order_type=leg.order_type,
                time_in_force=leg.time_in_force,
                requested_quantity=leg.quantity,
                filled_quantity=0,
                remaining_quantity=leg.quantity,
                limit_price=leg.limit_price,
                stop_price=leg.stop_price,
                tick_size=tick_size,
                lot_size=lot_size,
                status=OrderStatus.CREATED,
                created_at_utc=intent.processing_time_utc,
                earliest_executable_time_utc=effective_earliest,
                updated_at_utc=check_utc,
                exit_coordination_group=exit_coordination_group,
            )
            machine = OrderStateMachine(initial)
            self._machines[order_id] = machine
            self._submission_seq[order_id] = self._order_sequence

            if rejection_reason is not None:
                self._orders_rejected += 1
                created_orders.append(machine.reject(at_utc=check_utc, reason=rejection_reason))
            else:
                self._orders_accepted += 1
                if (
                    self._accountant is None
                    and exit_coordination_group is None
                    and leg.side == OrderSide.SELL
                ):
                    pending_intent_sell_reserved[leg.instrument_id] = (
                        pending_intent_sell_reserved.get(leg.instrument_id, 0) + leg.quantity
                    )
                accepted = machine.accept(at_utc=check_utc)
                self._active_order_ids_by_inst.setdefault(leg.instrument_id, []).append(order_id)
                created_orders.append(accepted)

        return tuple(created_orders)

    def _remaining_group_sell_qty(self, instrument_id: str, group_key: str) -> int:
        return max(
            (
                m.order.remaining_quantity
                for m in self._active_orders_for(instrument_id)
                if m.order.side == OrderSide.SELL
                and (m.order.exit_coordination_group or m.order.order_id) == group_key
            ),
            default=0,
        )

    def _release_accountant_reservations_on_terminal(
        self, *, order: SimulatedOrder, at_utc: datetime
    ) -> None:
        if self._accountant is None:
            return
        group_key = order.exit_coordination_group or order.order_id
        rem_group = (
            self._remaining_group_sell_qty(order.instrument_id, group_key)
            if order.side == OrderSide.SELL
            else 0
        )
        self._accountant.release_order_reservations(
            order_id=order.order_id,
            instrument_id=order.instrument_id,
            side=order.side,
            at_utc=at_utc,
            reservation_key=group_key,
            remaining_group_qty=rem_group,
        )

    def cancel_order(
        self,
        order_id: str,
        *,
        at_utc: datetime,
        visible_at_utc: datetime | None = None,
        reason: str = "USER_OR_STRATEGY_CANCEL",
    ) -> SimulatedOrder:
        """Cancel a non-terminal simulated order while preserving any partial fills."""
        machine = self._machines.get(order_id)
        if machine is None:
            raise OrderExecutionError(f"Unknown order_id {order_id!r}.")
        vis = visible_at_utc or at_utc
        cancelled = machine.cancel(
            at_utc=at_utc,
            visible_at_utc=vis,
            reason=reason,
        )
        self._release_accountant_reservations_on_terminal(order=cancelled, at_utc=vis)
        return cancelled

    def expire_day_orders(
        self,
        *,
        session_close_utc: datetime,
        visible_at_utc: datetime | None = None,
        reason: str = "DAY_SESSION_CLOSED",
    ) -> tuple[SimulatedOrder, ...]:
        """Expire all active `DAY` orders cleanly at session close without erasing fills."""
        expired: list[SimulatedOrder] = []
        vis = visible_at_utc or session_close_utc
        close_ist_date = session_close_utc.astimezone(IST).date()
        for order_id in sorted(self._machines, key=lambda oid: self._submission_seq[oid]):
            machine = self._machines[order_id]
            order = machine.order
            if (
                order.status not in TERMINAL_ORDER_STATUSES
                and order.time_in_force == TimeInForce.DAY
                and order.created_at_utc.astimezone(IST).date() <= close_ist_date
            ):
                exp_ord = machine.expire(
                    at_utc=session_close_utc, visible_at_utc=vis, reason=reason
                )
                self._release_accountant_reservations_on_terminal(order=exp_ord, at_utc=vis)
                expired.append(exp_ord)
        return tuple(expired)

    def process_observation_batch(
        self,
        batch: ObservationBatch,
        *,
        calendar: ExchangeCalendar,
        registry: InstrumentRegistry,
        is_session_close: bool = False,
        observed_intraday_only: bool = False,
    ) -> tuple[FillRecord, ...]:
        """Evaluate active orders against causal completed bars in `ObservationBatch`."""
        exec_bars = [
            obs for obs in batch.observations if obs.timeframe == self._policy.execution_timeframe
        ]
        if any(bar.adjustment_status == AdjustmentStatus.PROVIDER_ADJUSTED for bar in exec_bars):
            raise OrderExecutionError(
                "Provider-adjusted history cannot drive execution or accounting."
            )
        if not exec_bars:
            return ()

        batch_fills: list[FillRecord] = []
        # Preserve instrument ordering within each trading day, then roll forward once.
        ordered_bars = sorted(
            exec_bars,
            key=lambda bar: (
                bar.bar_open_time_utc.astimezone(IST).date(),
                bar.instrument_id,
                bar.bar_open_time_utc,
                bar.sequence_number,
            ),
        )

        for obs in exec_bars:
            bar_date = obs.bar_open_time_utc.astimezone(IST).date()
            prev = self._last_close_utc_by_date.get(bar_date)
            if prev is None or obs.bar_close_time_utc > prev:
                self._last_close_utc_by_date[bar_date] = obs.bar_close_time_utc

        for bar in ordered_bars:
            instrument_id = bar.instrument_id
            bar_ist_date = bar.bar_open_time_utc.astimezone(IST).date()
            if (
                self._last_processed_ist_date is not None
                and bar_ist_date < self._last_processed_ist_date
            ):
                continue
            inst_tf_key = (instrument_id, bar.timeframe.value)
            bar_open_utc = bar.bar_open_time_utc.astimezone(UTC)
            prev_open = self._last_bar_open_utc_by_inst_tf.get(inst_tf_key)
            if prev_open is not None and bar_open_utc <= prev_open:
                self._duplicate_bar_skips += 1
                continue

            self._last_bar_open_utc_by_inst_tf[inst_tf_key] = bar_open_utc

            if (
                self._last_processed_ist_date is not None
                and bar_ist_date > self._last_processed_ist_date
            ):
                prev_close = self._last_close_utc_by_date.get(self._last_processed_ist_date)
                if prev_close is not None:
                    self.expire_day_orders(
                        session_close_utc=prev_close,
                        visible_at_utc=bar.effective_availability_time_utc,
                        reason="PRIOR_DAY_SESSION_ENDED",
                    )
                if self._accountant is not None:
                    self._accountant.reconcile_end_of_session(
                        trading_date=self._last_processed_ist_date,
                        at_utc=prev_close or bar.effective_availability_time_utc,
                    )
                    self._accountant.advance_trading_day(
                        new_trading_date=bar_ist_date,
                        at_utc=bar.effective_availability_time_utc,
                    )
            self._last_processed_ist_date = bar_ist_date

            observe = self.protection_audit is not None and self.protection_audit.tracks(
                instrument_id
            )
            prior_orders = self.active_orders_snapshot(instrument_id) if observe else ()
            fills_on_bar = self._evaluate_instrument_bar(
                instrument_id=instrument_id,
                bar=bar,
                calendar=calendar,
                registry=registry,
                observed_intraday_only=observed_intraday_only,
            )
            if observe and self.protection_audit is not None:
                instrument = registry.find(instrument_id)
                self.protection_audit.observe(
                    bar,
                    prior_orders,
                    fills_on_bar,
                    price_evidence=(
                        bar.is_complete
                        and instrument is not None
                        and instrument.is_tradable_on(bar_ist_date)
                        and self._is_observed_replay_interval(bar, calendar, bar_ist_date)
                        and bar.volume is not None
                        and bar.volume > 0
                        and 0
                        < bar.low_scaled
                        <= min(bar.open_scaled, bar.close_scaled)
                        <= max(bar.open_scaled, bar.close_scaled)
                        <= bar.high_scaled
                    ),
                )
            batch_fills.extend(fills_on_bar)

        if is_session_close and exec_bars:
            close_utc = max(obs.bar_close_time_utc for obs in exec_bars)
            self.expire_day_orders(
                session_close_utc=close_utc,
                visible_at_utc=max(
                    batch.decision_time_utc,
                    max(obs.effective_availability_time_utc for obs in exec_bars),
                ),
                reason="EXPLICIT_DAY_SESSION_CLOSE",
            )

        return tuple(batch_fills)

    def build_report(self, *, observed_through_utc: datetime | None = None) -> ExecutionReport:
        """Assemble deterministic immutable `ExecutionReport` with orders, fills, and counts."""
        ordered_ids = sorted(self._machines, key=lambda oid: self._submission_seq[oid])
        final_orders = tuple(self._machines[oid].order for oid in ordered_ids)
        audit_events: list[OrderAuditEvent] = []
        for oid in ordered_ids:
            audit_events.extend(self._machines[oid].events)

        filled_count = sum(1 for o in final_orders if o.status == OrderStatus.FILLED)
        partial_count = sum(
            1 for o in final_orders if o.filled_quantity > 0 and o.status != OrderStatus.FILLED
        )
        cancelled_count = sum(1 for o in final_orders if o.status == OrderStatus.CANCELLED)
        expired_count = sum(1 for o in final_orders if o.status == OrderStatus.EXPIRED)
        total_shares = sum(f.quantity for f in self._fills)

        diagnostics = ExecutionDiagnostics(
            orders_submitted=self._orders_submitted,
            orders_accepted=self._orders_accepted,
            orders_rejected=self._orders_rejected,
            orders_filled=filled_count,
            orders_partially_filled=partial_count,
            orders_cancelled=cancelled_count,
            orders_expired=expired_count,
            total_fills=len(self._fills),
            total_shares_filled=total_shares,
            stop_activations=self._stop_activations,
            gap_stop_activations=self._gap_stop_activations,
            gap_limit_fills=self._gap_limit_fills,
            ambiguous_intrabar_events=self._ambiguous_intrabar_events,
            ambiguous_stop_limit_deferred=self._ambiguous_stop_limit_deferred,
            ambiguous_stop_vs_target_events=self._ambiguous_stop_vs_target_events,
            ambiguous_same_bar_roundtrip_events=self._ambiguous_same_bar_roundtrip_events,
            skipped_pre_eligibility_bars=self._skipped_pre_eligibility_bars,
            zero_volume_skips=self._zero_volume_skips,
            incomplete_or_missing_bar_skips=self._incomplete_or_missing_bar_skips,
            liquidity_constrained_partials=self._liquidity_constrained_partials,
            session_filtered_skips=self._session_filtered_skips,
            inventory_rejected_sells=self._inventory_rejected_sells,
            inventory_capped_fills=self._inventory_capped_fills,
            coordinated_exit_cancellations=self._coordinated_exit_cancellations,
            duplicate_bar_skips=self._duplicate_bar_skips,
            out_of_bar_range_fills=self._out_of_bar_range_fills,
            out_of_bar_range_rejections=self._out_of_bar_range_rejections,
            ambiguity_policy_used=self._policy.ambiguity_policy.value,
        )
        return ExecutionReport(
            final_orders=final_orders,
            fills=tuple(self._fills),
            audit_events=tuple(audit_events),
            diagnostics=diagnostics,
            protection=self.protection_audit.finalize(observed_through_utc)
            if self.protection_audit is not None and observed_through_utc is not None
            else None,
        )

    def active_orders_snapshot(self, instrument_id: str) -> tuple[SimulatedOrder, ...]:
        """Return currently non-terminal active orders for `instrument_id`."""
        return tuple(m.order for m in self._active_orders_for(instrument_id))

    def _active_orders_for(self, instrument_id: str) -> list[OrderStateMachine]:
        ids = self._active_order_ids_by_inst.get(instrument_id)
        if not ids:
            return []
        kept_ids: list[str] = []
        machines: list[OrderStateMachine] = []
        for oid in ids:
            m = self._machines[oid]
            if m.order.status not in TERMINAL_ORDER_STATUSES:
                kept_ids.append(oid)
                machines.append(m)
        if len(kept_ids) != len(ids):
            if kept_ids:
                self._active_order_ids_by_inst[instrument_id] = kept_ids
            else:
                self._active_order_ids_by_inst.pop(instrument_id, None)
        return sorted(machines, key=lambda m: self._submission_seq[m.order.order_id])

    def _is_observed_replay_interval(
        self, bar: CandleObservation, calendar: ExchangeCalendar, bar_date: date
    ) -> bool:
        visible = calendar.describe_date_as_of(
            bar_date, known_as_of_utc=bar.effective_availability_time_utc
        )
        entry = visible.entry
        return not (
            entry is None
            or entry.session is None
            or not visible.is_trading_day
            or entry.availability_source != "OBSERVED"
            or bar.availability_source != AvailabilitySource.OBSERVED
            or bar.availability_time_utc != bar.effective_availability_time_utc
            or bar.adjustment_status != AdjustmentStatus.RAW
            or not bar.bar_close_time_utc
            <= bar.effective_availability_time_utc
            <= entry.session.bounds_utc(bar_date)[1]
            or (
                entry.session.session_type != SessionType.REGULAR
                and not self._policy.allow_special_session_execution
            )
            or not any(
                start <= bar.bar_open_time_utc < bar.bar_close_time_utc <= end
                for start, end in entry.session.segment_bounds_utc(bar_date)
            )
        )

    def _is_bar_tradable_and_in_session(
        self,
        *,
        instrument_id: str,
        bar: CandleObservation,
        calendar: ExchangeCalendar,
        registry: InstrumentRegistry,
        observed_intraday_only: bool,
    ) -> bool:
        bar_date = bar.bar_open_time_utc.astimezone(IST).date()
        if observed_intraday_only:
            if not self._is_observed_replay_interval(bar, calendar, bar_date):
                self._session_filtered_skips += 1
                return False
        else:
            if self._policy.require_verified_calendar:
                status = calendar.describe_date(bar_date)
                if not status.is_verified or not status.is_trading_day:
                    self._session_filtered_skips += 1
                    return False

            classification = calendar.classify_interval_utc(
                bar.bar_open_time_utc,
                bar.bar_close_time_utc,
            )
            if classification == SessionClassification.UNKNOWN_SESSION:
                self._session_filtered_skips += 1
                return False
            if (
                classification == SessionClassification.POST_CLOSE
                and not self._policy.allow_post_close_execution
            ):
                self._session_filtered_skips += 1
                return False
            if (
                classification == SessionClassification.SPECIAL_SESSION
                and not self._policy.allow_special_session_execution
            ):
                self._session_filtered_skips += 1
                return False

        inst = registry.find(instrument_id)
        if (
            inst is None
            or inst.instrument_type != InstrumentType.EQUITY
            or not inst.is_tradable_on(bar_date)
        ):
            self._session_filtered_skips += 1
            return False

        if not bar.is_complete:
            self._incomplete_or_missing_bar_skips += 1
            return False
        if bar.volume is None or bar.volume <= 0:
            self._zero_volume_skips += 1
            return False
        return True

    def _evaluate_instrument_bar(
        self,
        *,
        instrument_id: str,
        bar: CandleObservation,
        calendar: ExchangeCalendar,
        registry: InstrumentRegistry,
        observed_intraday_only: bool,
    ) -> list[FillRecord]:
        active = self._active_orders_for(instrument_id)
        if not active:
            return []

        eligible: list[OrderStateMachine] = []
        for machine in active:
            if bar.bar_open_time_utc < machine.order.earliest_executable_time_utc:
                self._skipped_pre_eligibility_bars += 1
            else:
                eligible.append(machine)

        if not eligible:
            return []

        if not self._is_bar_tradable_and_in_session(
            instrument_id=instrument_id,
            bar=bar,
            calendar=calendar,
            registry=registry,
            observed_intraday_only=observed_intraday_only,
        ):
            return []

        candidates: dict[str, _FillCandidate] = {}
        deferred_stop_limit_ids: set[str] = set()
        for machine in eligible:
            if machine.order.time_in_force == TimeInForce.GTC:
                specification = registry.get(instrument_id).specification_on(
                    bar.bar_open_time_utc.astimezone(IST).date()
                )
                if (
                    specification.lot_size != machine.order.lot_size
                    or specification.tick_size != machine.order.tick_size
                ):
                    raise OrderExecutionError("Delivery carry order crossed a lot/tick revision.")
            cand, deferred = self._inspect_order_on_bar(
                machine=machine,
                bar=bar,
                managed_exits=observed_intraday_only,
            )
            if deferred:
                deferred_stop_limit_ids.add(machine.order.order_id)
            if cand is not None:
                candidates[machine.order.order_id] = cand

        execution_plan = self._resolve_intrabar_conflicts(
            eligible=eligible,
            candidates=candidates,
        )

        if observed_intraday_only:
            # Opening fills have a known ordering relative to inferred intrabar fills.
            # Stable sort preserves the ambiguity policy for equal simulated times.
            execution_plan.sort(key=lambda m: candidates[m.order.order_id].fill_time_utc)
        emitted: list[FillRecord] = []
        for machine in execution_plan:
            order = machine.order
            if order.status in TERMINAL_ORDER_STATUSES:
                continue
            cand = candidates.get(order.order_id)
            if cand is None:
                continue

            if self._accountant is not None and (
                cand.fill_time_utc.astimezone(IST).date()
                != bar.effective_availability_time_utc.astimezone(IST).date()
            ):
                raise OrderExecutionError(
                    "Cross-date fill recognition requires historical fee and settlement handling."
                )
            if not observed_intraday_only and order.strategy_id == "__system_intraday_square_off__":
                session_day = bar.bar_open_time_utc.astimezone(IST).date()
                entry = calendar.describe_date(session_day).entry
                if entry is None or entry.session is None:
                    continue
                _, session_close = entry.session.bounds_utc(session_day)
                if bar.effective_availability_time_utc > session_close:
                    continue

            if (
                observed_intraday_only
                and order.side == OrderSide.SELL
                and (self.position_for(instrument_id) <= 0)
            ):
                continue
            if (
                cand.activated_stop_at_utc is not None
                and order.status == OrderStatus.TRIGGER_PENDING
            ):
                machine.activate_stop(
                    at_utc=cand.activated_stop_at_utc,
                    visible_at_utc=bar.effective_availability_time_utc,
                    detail=cand.note,
                )
                self._stop_activations += 1
                if cand.is_gap_stop_trigger:
                    self._gap_stop_activations += 1
                order = machine.order
                if observed_intraday_only and order.exit_coordination_group is not None:
                    for sibling in self._active_orders_for(instrument_id):
                        other = sibling.order
                        if other.order_id != order.order_id and (
                            other.exit_coordination_group == order.exit_coordination_group
                        ):
                            self.cancel_order(
                                other.order_id,
                                at_utc=cand.activated_stop_at_utc,
                                visible_at_utc=bar.effective_availability_time_utc,
                                reason="MANAGED_STOP_TRIGGERED",
                            )
                            self._coordinated_exit_cancellations += 1

            desired_qty = order.remaining_quantity
            pre_cash_qty: int | None = None
            if self._policy.short_selling_disabled and order.side == OrderSide.SELL:
                held = self.position_for(instrument_id)
                if held < desired_qty:
                    self._inventory_capped_fills += 1
                desired_qty = min(desired_qty, held)
                if desired_qty <= 0:
                    continue

            limit_cap = (
                order.limit_price
                if order.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT)
                else None
            )
            quote = self._policy.slippage_model.apply(
                reference_price=cand.reference_price,
                side=order.side,
                tick_size=order.tick_size,
                limit_price=limit_cap,
            )
            bar_low = bar.low_decimal()
            bar_high = bar.high_decimal()
            exec_px = quote.execution_price
            outside_bar = exec_px < bar_low or exec_px > bar_high
            note = cand.note
            if outside_bar:
                if self._policy.out_of_range_price_policy == OutOfRangeFillPricePolicy.REJECT_FILL:
                    self._out_of_bar_range_rejections += 1
                    continue
                self._out_of_bar_range_fills += 1
                if (
                    self._policy.out_of_range_price_policy
                    == OutOfRangeFillPricePolicy.CLAMP_TO_BAR_RANGE
                ):
                    if exec_px > bar_high:
                        clamped = align_price_to_tick(bar_high, order.tick_size, OrderSide.SELL)
                        exec_px = max(bar_low, clamped)
                    else:
                        clamped = align_price_to_tick(bar_low, order.tick_size, OrderSide.BUY)
                        exec_px = min(bar_high, clamped)
                    if limit_cap is not None:
                        exec_px = (
                            min(exec_px, limit_cap)
                            if order.side == OrderSide.BUY
                            else max(exec_px, limit_cap)
                        )
                    note = f"{cand.note}; slipped price clamped to observed bar range"
                else:
                    note = (
                        f"{cand.note}; modelled fill {exec_px} outside observed "
                        f"[{bar_low}, {bar_high}] range"
                    )

            if self._accountant is not None and order.side == OrderSide.BUY:
                bar_date = bar.bar_open_time_utc.astimezone(IST).date()
                affordable = self._accountant.affordable_buy_quantity(
                    order_id=order.order_id,
                    instrument_id=instrument_id,
                    desired_quantity=desired_qty,
                    execution_price=exec_px,
                    lot_size=order.lot_size,
                    trading_date=bar_date,
                )
                if affordable <= 0:
                    self._accountant.record_cash_overrun_rejection()
                    continue
                if affordable < desired_qty:
                    pre_cash_qty = desired_qty
                desired_qty = min(desired_qty, affordable)

            alloc = self._allocator.allocate(
                instrument_id=instrument_id,
                bar_open_time_utc=bar.bar_open_time_utc,
                bar_volume=bar.volume,
                is_complete=bar.is_complete,
                desired_quantity=desired_qty,
                lot_size=order.lot_size,
            )
            if alloc.allocated_quantity <= 0:
                continue

            next_seq = self._fill_seq_by_order.get(order.order_id, 0) + 1
            self._fill_seq_by_order[order.order_id] = next_seq
            fill_id = compute_deterministic_fill_id(
                order_id=order.order_id,
                fill_sequence=next_seq,
                bar_open_time_utc=bar.bar_open_time_utc,
                fill_time_utc=cand.fill_time_utc,
            )
            recognized_at = max(bar.effective_availability_time_utc, cand.fill_time_utc)
            visible_at = max(cand.visible_at_utc, recognized_at)
            is_partial = alloc.allocated_quantity < order.remaining_quantity
            fill = FillRecord(
                fill_id=fill_id,
                order_id=order.order_id,
                intent_id=order.intent_id,
                instrument_id=instrument_id,
                side=order.side,
                quantity=alloc.allocated_quantity,
                reference_price=quote.reference_price,
                execution_price=exec_px,
                slippage_per_share=abs(exec_px - quote.reference_price),
                gross_notional=exec_px * Decimal(alloc.allocated_quantity),
                bar_open_time_utc=bar.bar_open_time_utc,
                bar_close_time_utc=bar.bar_close_time_utc,
                fill_time_utc=cand.fill_time_utc,
                recognized_at_utc=recognized_at,
                visible_to_strategy_at_utc=visible_at,
                is_partial=is_partial,
                is_opening_gap_fill=cand.is_opening_gap_fill,
                is_outside_bar_range=outside_bar,
                assumption_note=note,
            )

            mach_snap = machine.snapshot_state()
            fills_len = len(self._fills)
            if self._accountant is not None:
                acct_snap = self._accountant.snapshot_state()
                rem_after = order.remaining_quantity - alloc.allocated_quantity
                group_key = order.exit_coordination_group or order.order_id
                rem_group_sell: int | None = None
                if order.side == OrderSide.SELL:
                    other_max = max(
                        (
                            m.order.remaining_quantity
                            for m in self._active_orders_for(instrument_id)
                            if m.order.side == OrderSide.SELL
                            and m.order.order_id != order.order_id
                            and (m.order.exit_coordination_group or m.order.order_id) == group_key
                        ),
                        default=0,
                    )
                    rem_group_sell = max(rem_after, other_max)
                try:
                    outcome = self._accountant.apply_fill_atomically(
                        order_id=order.order_id,
                        fill_id=fill.fill_id,
                        instrument_id=instrument_id,
                        side=order.side,
                        quantity=fill.quantity,
                        execution_price=fill.execution_price,
                        slippage_per_share=fill.slippage_per_share,
                        order_remaining_after_fill=rem_after,
                        at_utc=recognized_at,
                        lot_size=order.lot_size,
                        pre_cash_reduced_from_qty=pre_cash_qty,
                        reservation_key=group_key,
                        remaining_group_sell_qty=rem_group_sell,
                        raise_on_failure=False,
                        _fault_injection_hook=self._commit_fault_hook,
                    )
                    if not outcome.accepted:
                        self._allocator.restore_budget(
                            instrument_id=instrument_id,
                            bar_open_time_utc=bar.bar_open_time_utc,
                            budget_remaining=alloc.bar_budget_before,
                        )
                        self._fill_seq_by_order[order.order_id] = next_seq - 1
                        continue
                    if self._commit_fault_hook is not None:
                        self._commit_fault_hook("before_machine_fill")
                    machine.apply_fill(fill)
                    if self._commit_fault_hook is not None:
                        self._commit_fault_hook("after_machine_fill")
                    self._fills.append(fill)
                except Exception:
                    self._accountant.restore_state(acct_snap)
                    machine.restore_state(mach_snap)
                    self._allocator.restore_budget(
                        instrument_id=instrument_id,
                        bar_open_time_utc=bar.bar_open_time_utc,
                        budget_remaining=alloc.bar_budget_before,
                    )
                    self._fill_seq_by_order[order.order_id] = next_seq - 1
                    del self._fills[fills_len:]
                    raise
            else:
                try:
                    if self._commit_fault_hook is not None:
                        self._commit_fault_hook("before_machine_fill")
                    machine.apply_fill(fill)
                    if self._commit_fault_hook is not None:
                        self._commit_fault_hook("after_machine_fill")
                    self._fills.append(fill)
                except Exception:
                    machine.restore_state(mach_snap)
                    self._allocator.restore_budget(
                        instrument_id=instrument_id,
                        bar_open_time_utc=bar.bar_open_time_utc,
                        budget_remaining=alloc.bar_budget_before,
                    )
                    self._fill_seq_by_order[order.order_id] = next_seq - 1
                    del self._fills[fills_len:]
                    raise
            if alloc.liquidity_constrained:
                self._liquidity_constrained_partials += 1
            emitted.append(fill)
            if self._accountant is None:
                if order.side == OrderSide.BUY:
                    self._simulated_positions[instrument_id] = (
                        self._simulated_positions.get(instrument_id, 0) + fill.quantity
                    )
                else:
                    self._simulated_positions[instrument_id] = max(
                        0,
                        self._simulated_positions.get(instrument_id, 0) - fill.quantity,
                    )
            if cand.is_gap_limit_fill:
                self._gap_limit_fills += 1

        # Coordinate liquidation cleanup: if holdings reached 0, cancel remaining active SELL
        # orders in coordinated exit groups (or any unbacked SELL remainder whose group exhausted)
        # so stale protective targets/stops can never re-fire on a future position.
        if emitted and self._policy.short_selling_disabled:
            remaining_held = self.position_for(instrument_id)
            if remaining_held == 0:
                for active_m in self._active_orders_for(instrument_id):
                    if (
                        active_m.order.side == OrderSide.SELL
                        and active_m.order.exit_coordination_group is not None
                    ):
                        cancelled = active_m.cancel(
                            at_utc=bar.bar_close_time_utc,
                            visible_at_utc=bar.effective_availability_time_utc,
                            reason="POSITION_LIQUIDATED_INVENTORY_EXHAUSTED",
                        )
                        self._release_accountant_reservations_on_terminal(
                            order=cancelled, at_utc=bar.effective_availability_time_utc
                        )
                        self._coordinated_exit_cancellations += 1

        # Handle deferred IOC or unfilled IOC cancellations at end of bar opportunity.
        for machine in eligible:
            order = machine.order
            if (
                order.time_in_force == TimeInForce.IOC
                and order.status not in TERMINAL_ORDER_STATUSES
            ):
                reason = (
                    "IOC_STOP_LIMIT_DEFERRED_CANCELLED"
                    if order.order_id in deferred_stop_limit_ids
                    else "IOC_UNFILLED_REMAINDER_CANCELLED"
                )
                cancelled = machine.cancel(
                    at_utc=bar.bar_close_time_utc,
                    visible_at_utc=bar.effective_availability_time_utc,
                    reason=reason,
                )
                self._release_accountant_reservations_on_terminal(
                    order=cancelled, at_utc=bar.effective_availability_time_utc
                )

        return emitted

    def _limit_crossed(
        self, *, side: OrderSide, limit_price: Decimal, high_p: Decimal, low_p: Decimal
    ) -> bool:
        if side == OrderSide.BUY:
            return (
                low_p <= limit_price if self._policy.allow_limit_touch_fill else low_p < limit_price
            )
        return (
            high_p >= limit_price if self._policy.allow_limit_touch_fill else high_p > limit_price
        )

    def _inspect_order_on_bar(
        self,
        *,
        machine: OrderStateMachine,
        bar: CandleObservation,
        managed_exits: bool = False,
    ) -> tuple[_FillCandidate | None, bool]:
        """Evaluate stop activation and fill eligibility for one order on `bar`.

        Returns `(candidate_or_None, was_stop_limit_deferred)`.
        """
        order = machine.order
        open_p = bar.open_decimal()
        high_p = bar.high_decimal()
        low_p = bar.low_decimal()
        vis_at = max(bar.effective_availability_time_utc, bar.bar_open_time_utc)

        if order.order_type == OrderType.MARKET:
            return (
                _FillCandidate(
                    reference_price=open_p,
                    fill_time_utc=bar.bar_open_time_utc,
                    visible_at_utc=vis_at,
                    is_opening_gap_fill=False,
                    note="Eligible market order filled at bar open",
                ),
                False,
            )

        if order.order_type == OrderType.LIMIT:
            if order.limit_price is None:
                raise OrderExecutionError(f"LIMIT order {order.order_id!r} lacks limit_price.")
            limit_p = order.limit_price
            gapped_open = (
                (open_p <= limit_p) if order.side == OrderSide.BUY else (open_p >= limit_p)
            )
            if gapped_open:
                return (
                    _FillCandidate(
                        reference_price=open_p,
                        fill_time_utc=bar.bar_open_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=True,
                        is_gap_limit_fill=True,
                        note="Opening price satisfied or improved limit price",
                    ),
                    False,
                )
            if self._limit_crossed(
                side=order.side, limit_price=limit_p, high_p=high_p, low_p=low_p
            ):
                return (
                    _FillCandidate(
                        reference_price=limit_p,
                        fill_time_utc=bar.bar_close_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=False,
                        note="Intrabar limit condition satisfied",
                    ),
                    False,
                )
            return (None, False)

        if order.order_type == OrderType.STOP_MARKET:
            if order.stop_price is None:
                raise OrderExecutionError(f"STOP_MARKET {order.order_id!r} lacks stop_price.")
            stop_p = order.stop_price
            if order.status == OrderStatus.OPEN or (
                (managed_exits or order.time_in_force == TimeInForce.GTC) and order.stop_triggered
            ):
                return (
                    _FillCandidate(
                        reference_price=open_p,
                        fill_time_utc=bar.bar_open_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=False,
                        note="Previously activated stop-market filled at bar open",
                    ),
                    False,
                )
            gap_trigger = (open_p >= stop_p) if order.side == OrderSide.BUY else (open_p <= stop_p)
            if gap_trigger:
                return (
                    _FillCandidate(
                        reference_price=open_p,
                        fill_time_utc=bar.bar_open_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=True,
                        activated_stop_at_utc=bar.bar_open_time_utc,
                        is_gap_stop_trigger=True,
                        note="Opening gap triggered stop-market",
                    ),
                    False,
                )
            intrabar_trigger = (
                (high_p >= stop_p) if order.side == OrderSide.BUY else (low_p <= stop_p)
            )
            if intrabar_trigger:
                return (
                    _FillCandidate(
                        reference_price=stop_p,
                        fill_time_utc=bar.bar_close_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=False,
                        activated_stop_at_utc=bar.bar_close_time_utc,
                        note="Intrabar stop-market triggered conservatively at stop reference",
                    ),
                    False,
                )
            return (None, False)

        # OrderType.STOP_LIMIT
        if order.stop_price is None or order.limit_price is None:
            raise OrderExecutionError(
                f"STOP_LIMIT {order.order_id!r} requires both stop_price and limit_price."
            )
        stop_p = order.stop_price
        limit_p = order.limit_price

        if order.status == OrderStatus.OPEN:
            gapped_open = (
                (open_p <= limit_p) if order.side == OrderSide.BUY else (open_p >= limit_p)
            )
            if gapped_open:
                return (
                    _FillCandidate(
                        reference_price=open_p,
                        fill_time_utc=bar.bar_open_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=True,
                        is_gap_limit_fill=True,
                        note="Activated stop-limit satisfied limit at bar open",
                    ),
                    False,
                )
            if self._limit_crossed(
                side=order.side, limit_price=limit_p, high_p=high_p, low_p=low_p
            ):
                return (
                    _FillCandidate(
                        reference_price=limit_p,
                        fill_time_utc=bar.bar_close_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=False,
                        note="Activated stop-limit satisfied limit intrabar",
                    ),
                    False,
                )
            return (None, False)

        gap_trigger = (open_p >= stop_p) if order.side == OrderSide.BUY else (open_p <= stop_p)
        if gap_trigger:
            self._stop_activations += 1
            self._gap_stop_activations += 1
            machine.activate_stop(
                at_utc=bar.bar_open_time_utc,
                visible_at_utc=vis_at,
                detail="Opening gap triggered stop-limit",
            )
            limit_ok_at_open = (
                (open_p <= limit_p) if order.side == OrderSide.BUY else (open_p >= limit_p)
            )
            if limit_ok_at_open:
                return (
                    _FillCandidate(
                        reference_price=open_p,
                        fill_time_utc=bar.bar_open_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=True,
                        is_gap_limit_fill=True,
                        note="Opening gap triggered stop-limit within limit bound",
                    ),
                    False,
                )
            # Gapped past limit price too; check whether rebound occurred later in same bar.
            if self._limit_crossed(
                side=order.side, limit_price=limit_p, high_p=high_p, low_p=low_p
            ):
                if (
                    self._policy.ambiguity_policy
                    == AmbiguousIntrabarPolicy.OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC
                ):
                    return (
                        _FillCandidate(
                            reference_price=limit_p,
                            fill_time_utc=bar.bar_close_time_utc,
                            visible_at_utc=vis_at,
                            is_opening_gap_fill=False,
                            note="Diagnostic optimistic fill after gap past limit and rebound",
                        ),
                        False,
                    )
                self._ambiguous_intrabar_events += 1
                self._ambiguous_stop_limit_deferred += 1
                return (None, True)
            return (None, False)

        intrabar_trigger = (high_p >= stop_p) if order.side == OrderSide.BUY else (low_p <= stop_p)
        if not intrabar_trigger:
            return (None, False)

        self._stop_activations += 1
        machine.activate_stop(
            at_utc=bar.bar_close_time_utc,
            visible_at_utc=vis_at,
            detail="Intrabar stop-limit triggered; awaiting limit evaluation",
        )
        if self._limit_crossed(side=order.side, limit_price=limit_p, high_p=high_p, low_p=low_p):
            if (
                self._policy.ambiguity_policy
                == AmbiguousIntrabarPolicy.OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC
            ):
                return (
                    _FillCandidate(
                        reference_price=limit_p,
                        fill_time_utc=bar.bar_close_time_utc,
                        visible_at_utc=vis_at,
                        is_opening_gap_fill=False,
                        note="Diagnostic optimistic same-bar stop-limit fill",
                    ),
                    False,
                )
            self._ambiguous_intrabar_events += 1
            self._ambiguous_stop_limit_deferred += 1
            return (None, True)
        return (None, False)

    def _resolve_intrabar_conflicts(
        self,
        *,
        eligible: list[OrderStateMachine],
        candidates: dict[str, _FillCandidate],
    ) -> list[OrderStateMachine]:
        """Resolve same-bar opposing exits, stop-vs-target, and same-bar round-trip ambiguity."""
        with_cand = [m for m in eligible if m.order.order_id in candidates]
        if len(with_cand) <= 1:
            return with_cand

        policy = self._policy.ambiguity_policy
        buy_orders = [m for m in with_cand if m.order.side == OrderSide.BUY]
        sell_orders = [m for m in with_cand if m.order.side == OrderSide.SELL]

        # 1. Detect same-bar entry + exit round-trip conflict (BUY and SELL on same bar).
        filtered: list[OrderStateMachine]
        if buy_orders and sell_orders:
            self._ambiguous_intrabar_events += 1
            self._ambiguous_same_bar_roundtrip_events += 1
            if policy == AmbiguousIntrabarPolicy.SKIP_AMBIGUOUS:
                return []
            if policy == AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST:
                has_sell_stop = any(
                    m.order.order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT)
                    for m in sell_orders
                )
                filtered = sell_orders if has_sell_stop else buy_orders
            else:
                filtered = with_cand
        else:
            filtered = with_cand

        # 2. Detect same-bar stop-loss vs profit-target conflict on the same side.
        stops = [
            m
            for m in filtered
            if m.order.order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT)
            and not candidates[m.order.order_id].is_gap_stop_trigger
        ]
        targets = [
            m
            for m in filtered
            if m.order.order_type == OrderType.LIMIT
            and not candidates[m.order.order_id].is_gap_limit_fill
        ]
        if stops and targets:
            self._ambiguous_intrabar_events += 1
            self._ambiguous_stop_vs_target_events += 1
            if policy == AmbiguousIntrabarPolicy.SKIP_AMBIGUOUS:
                excluded = {m.order.order_id for m in stops} | {m.order.order_id for m in targets}
                return [m for m in filtered if m.order.order_id not in excluded]
            if policy == AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST:
                # Prioritize protective stop-loss before profit target on same bar.
                ordered_ids = (
                    [m.order.order_id for m in stops]
                    + [m.order.order_id for m in filtered if m not in stops and m not in targets]
                    + [m.order.order_id for m in targets]
                )
                by_id = {m.order.order_id: m for m in filtered}
                return [by_id[oid] for oid in ordered_ids]
            # OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC
            ordered_ids = (
                [m.order.order_id for m in targets]
                + [m.order.order_id for m in filtered if m not in stops and m not in targets]
                + [m.order.order_id for m in stops]
            )
            by_id = {m.order.order_id: m for m in filtered}
            return [by_id[oid] for oid in ordered_ids]

        return filtered
