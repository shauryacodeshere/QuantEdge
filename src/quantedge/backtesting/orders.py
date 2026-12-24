"""Order lifecycle state machine and immutable order, fill, and execution report contracts."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.backtesting.exceptions import BacktestError
from quantedge.core import ExecutionMode
from quantedge.portfolio import OrderSide, OrderType, ProductType, TimeInForce


class OrderExecutionError(BacktestError):
    """Raised when an invalid order instruction, transition, or causal fill occurs."""


class OrderStatus(StrEnum):
    """Complete deterministic lifecycle states for simulated equity orders."""

    CREATED = "CREATED"
    ACCEPTED = "ACCEPTED"
    OPEN = "OPEN"
    TRIGGER_PENDING = "TRIGGER_PENDING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"


TERMINAL_ORDER_STATUSES: frozenset[OrderStatus] = frozenset(
    {
        OrderStatus.FILLED,
        OrderStatus.CANCELLED,
        OrderStatus.REJECTED,
        OrderStatus.EXPIRED,
    }
)

ALLOWED_ORDER_TRANSITIONS: dict[OrderStatus, frozenset[OrderStatus]] = {
    OrderStatus.CREATED: frozenset({OrderStatus.ACCEPTED, OrderStatus.REJECTED}),
    OrderStatus.ACCEPTED: frozenset(
        {
            OrderStatus.OPEN,
            OrderStatus.TRIGGER_PENDING,
            OrderStatus.CANCELLED,
            OrderStatus.REJECTED,
            OrderStatus.EXPIRED,
        }
    ),
    OrderStatus.TRIGGER_PENDING: frozenset(
        {
            OrderStatus.OPEN,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.CANCELLED,
            OrderStatus.EXPIRED,
            OrderStatus.REJECTED,
        }
    ),
    OrderStatus.OPEN: frozenset(
        {
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.CANCELLED,
            OrderStatus.EXPIRED,
            OrderStatus.REJECTED,
        }
    ),
    OrderStatus.PARTIALLY_FILLED: frozenset(
        {
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.CANCELLED,
            OrderStatus.EXPIRED,
        }
    ),
    OrderStatus.FILLED: frozenset(),
    OrderStatus.CANCELLED: frozenset(),
    OrderStatus.REJECTED: frozenset(),
    OrderStatus.EXPIRED: frozenset(),
}


class OrderAuditEventType(StrEnum):
    """Audit trail event categories recorded across an order's lifecycle."""

    ORDER_CREATED = "ORDER_CREATED"
    ORDER_ACCEPTED = "ORDER_ACCEPTED"
    ORDER_OPENED = "ORDER_OPENED"
    STOP_TRIGGER_PENDING = "STOP_TRIGGER_PENDING"
    STOP_ACTIVATED = "STOP_ACTIVATED"
    FILL_RECORDED = "FILL_RECORDED"
    ORDER_CANCELLED = "ORDER_CANCELLED"
    ORDER_REJECTED = "ORDER_REJECTED"
    ORDER_EXPIRED = "ORDER_EXPIRED"


def _require_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC.")
    return value.astimezone(UTC)


def protective_intent_id(fill_id: str) -> str:
    """Identity of the governed stop created for a recognized entry fill."""
    return f"protect_{fill_id}"


def compute_deterministic_order_id(
    *,
    intent_id: str,
    instrument_id: str,
    leg_index: int,
    sequence_number: int,
) -> str:
    """Compute a deterministic unique order ID from intent and submission sequence."""
    payload = {
        "intent_id": intent_id,
        "instrument_id": instrument_id,
        "leg_index": leg_index,
        "sequence_number": sequence_number,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"ord_{hashlib.sha256(encoded).hexdigest()[:24]}"


def compute_deterministic_fill_id(
    *,
    order_id: str,
    fill_sequence: int,
    bar_open_time_utc: datetime,
    fill_time_utc: datetime,
) -> str:
    """Compute a deterministic unique fill ID from order identity and fill timestamp."""
    payload = {
        "order_id": order_id,
        "fill_sequence": fill_sequence,
        "bar_open_time_utc": bar_open_time_utc.astimezone(UTC).isoformat(),
        "fill_time_utc": fill_time_utc.astimezone(UTC).isoformat(),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"fill_{hashlib.sha256(encoded).hexdigest()[:24]}"


class OrderAuditEvent(BaseModel):
    """Immutable audit record documenting one validated lifecycle transition."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_sequence: int = Field(ge=1)
    order_id: str = Field(min_length=8)
    event_type: OrderAuditEventType
    from_status: OrderStatus | None = Field(default=None)
    to_status: OrderStatus
    occurred_at_utc: datetime
    visible_to_strategy_at_utc: datetime
    reason_code: str = Field(min_length=1)
    detail: str = Field(default="")
    fill_id: str | None = Field(default=None)

    @field_validator("occurred_at_utc", "visible_to_strategy_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_utc(value, str(info.field_name))


class FillRecord(BaseModel):
    """Immutable simulated execution fill record using exact `Decimal` pricing (zero brokerage)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    fill_id: str = Field(min_length=8)
    order_id: str = Field(min_length=8)
    intent_id: str = Field(min_length=8)
    instrument_id: str = Field(min_length=1)
    side: OrderSide
    quantity: int = Field(ge=1)
    reference_price: Decimal
    execution_price: Decimal
    slippage_per_share: Decimal
    gross_notional: Decimal
    bar_open_time_utc: datetime
    bar_close_time_utc: datetime
    fill_time_utc: datetime
    recognized_at_utc: datetime | None = Field(default=None)
    visible_to_strategy_at_utc: datetime
    is_partial: bool
    is_opening_gap_fill: bool = Field(default=False)
    is_outside_bar_range: bool = Field(default=False)
    assumption_note: str = Field(default="OHLC bar-level conservative fill simulation")

    @field_validator("reference_price", "execution_price", "gross_notional")
    @classmethod
    def _validate_positive_decimal(cls, value: Decimal) -> Decimal:
        if not value.is_finite() or value <= Decimal("0"):
            raise ValueError("Fill financial prices and notionals must be finite and > 0.")
        return value

    @field_validator("slippage_per_share")
    @classmethod
    def _validate_non_negative_decimal(cls, value: Decimal) -> Decimal:
        if not value.is_finite() or value < Decimal("0"):
            raise ValueError("slippage_per_share must be finite and >= 0.")
        return value

    @field_validator(
        "bar_open_time_utc",
        "bar_close_time_utc",
        "fill_time_utc",
        "visible_to_strategy_at_utc",
    )
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_utc(value, str(info.field_name))

    @field_validator("recognized_at_utc")
    @classmethod
    def _ensure_opt_rec_utc(cls, value: datetime | None, info: Any) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, str(info.field_name))

    @model_validator(mode="after")
    def _validate_temporal_invariants(self) -> FillRecord:
        if self.bar_close_time_utc <= self.bar_open_time_utc:
            raise ValueError("bar_close_time_utc must follow bar_open_time_utc.")
        if self.fill_time_utc < self.bar_open_time_utc:
            raise ValueError("fill_time_utc cannot precede bar_open_time_utc.")
        rec = self.recognized_at_utc or self.visible_to_strategy_at_utc
        if rec < self.fill_time_utc:
            raise ValueError("recognized_at_utc cannot precede fill_time_utc.")
        if self.visible_to_strategy_at_utc < rec:
            raise ValueError("visible_to_strategy_at_utc cannot precede recognized_at_utc.")
        if self.recognized_at_utc is None:
            object.__setattr__(self, "recognized_at_utc", rec)
        return self


class SimulatedOrder(BaseModel):
    """Immutable snapshot of a simulated equity order at its current lifecycle state."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    order_id: str = Field(min_length=8)
    intent_id: str = Field(min_length=8)
    idempotency_key: str = Field(min_length=8)
    strategy_id: str = Field(min_length=1)
    product_type: ProductType | None = Field(default=None, exclude_if=lambda value: value is None)
    execution_mode: ExecutionMode
    instrument_id: str = Field(min_length=1)
    side: OrderSide
    order_type: OrderType
    time_in_force: TimeInForce
    requested_quantity: int = Field(ge=1)
    filled_quantity: int = Field(default=0, ge=0)
    remaining_quantity: int = Field(ge=0)
    limit_price: Decimal | None = Field(default=None)
    stop_price: Decimal | None = Field(default=None)
    tick_size: Decimal = Field(gt=Decimal("0"))
    lot_size: int = Field(default=1, ge=1)
    average_fill_price: Decimal | None = Field(default=None)
    status: OrderStatus
    stop_triggered: bool = Field(default=False)
    created_at_utc: datetime
    accepted_at_utc: datetime | None = Field(default=None)
    earliest_executable_time_utc: datetime
    activated_at_utc: datetime | None = Field(default=None)
    updated_at_utc: datetime
    rejection_reason: str | None = Field(default=None)
    exit_coordination_group: str | None = Field(default=None)
    processed_fill_ids: tuple[str, ...] = Field(default=())

    @field_validator("limit_price", "stop_price", "tick_size", "average_fill_price")
    @classmethod
    def _ensure_finite_decimal(cls, value: Decimal | None) -> Decimal | None:
        if value is not None and not value.is_finite():
            raise ValueError("SimulatedOrder Decimal fields must be finite.")
        return value

    @field_validator(
        "created_at_utc",
        "earliest_executable_time_utc",
        "updated_at_utc",
    )
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_utc(value, str(info.field_name))

    @field_validator("accepted_at_utc", "activated_at_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None, info: Any) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, str(info.field_name))

    @model_validator(mode="after")
    def _validate_consistency(self) -> SimulatedOrder:
        if self.execution_mode != ExecutionMode.BACKTEST:
            raise ValueError(
                f"SimulatedOrder permits BACKTEST mode only, got {self.execution_mode.value!r}."
            )
        if self.filled_quantity > self.requested_quantity:
            raise ValueError(
                f"filled_quantity ({self.filled_quantity}) cannot exceed "
                f"requested_quantity ({self.requested_quantity})."
            )
        expected_rem = self.requested_quantity - self.filled_quantity
        if self.remaining_quantity != expected_rem:
            raise ValueError(
                f"remaining_quantity ({self.remaining_quantity}) != "
                f"requested_quantity - filled_quantity ({expected_rem})."
            )
        if self.status == OrderStatus.FILLED and self.remaining_quantity != 0:
            raise ValueError("FILLED order must have remaining_quantity == 0.")
        if self.status == OrderStatus.PARTIALLY_FILLED and (
            self.filled_quantity == 0 or self.remaining_quantity == 0
        ):
            raise ValueError("PARTIALLY_FILLED order requires 0 < filled < requested.")
        if len(set(self.processed_fill_ids)) != len(self.processed_fill_ids):
            raise ValueError("Duplicate fill_ids detected in SimulatedOrder.")
        if self.earliest_executable_time_utc < self.created_at_utc:
            raise ValueError("earliest_executable_time_utc cannot precede created_at_utc.")
        return self


class ExecutionDiagnostics(BaseModel):
    """Structured simulation counters exposing model assumptions and ambiguity occurrences."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    orders_submitted: int = Field(ge=0)
    orders_accepted: int = Field(ge=0)
    orders_rejected: int = Field(ge=0)
    orders_filled: int = Field(ge=0)
    orders_partially_filled: int = Field(ge=0)
    orders_cancelled: int = Field(ge=0)
    orders_expired: int = Field(ge=0)
    total_fills: int = Field(ge=0)
    total_shares_filled: int = Field(ge=0)
    stop_activations: int = Field(ge=0)
    gap_stop_activations: int = Field(ge=0)
    gap_limit_fills: int = Field(ge=0)
    ambiguous_intrabar_events: int = Field(ge=0)
    ambiguous_stop_limit_deferred: int = Field(ge=0)
    ambiguous_stop_vs_target_events: int = Field(ge=0)
    ambiguous_same_bar_roundtrip_events: int = Field(ge=0)
    skipped_pre_eligibility_bars: int = Field(ge=0)
    zero_volume_skips: int = Field(ge=0)
    incomplete_or_missing_bar_skips: int = Field(ge=0)
    liquidity_constrained_partials: int = Field(ge=0)
    session_filtered_skips: int = Field(ge=0)
    inventory_rejected_sells: int = Field(default=0, ge=0)
    inventory_capped_fills: int = Field(default=0, ge=0)
    coordinated_exit_cancellations: int = Field(default=0, ge=0)
    duplicate_bar_skips: int = Field(default=0, ge=0)
    out_of_bar_range_fills: int = Field(default=0, ge=0)
    out_of_bar_range_rejections: int = Field(default=0, ge=0)
    ambiguity_policy_used: str = Field(min_length=1)
    model_disclaimer: str = Field(
        default=(
            "Bar-level OHLC simulation relies on explicit liquidity/slippage/ordering "
            "assumptions rather than historical exchange queue positions or L2 depth."
        )
    )


_ProtectionEnd = Literal["stop_eligible", "position_closed", "observation_ended"]


class InitialProtectionInterval(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str
    entry_fill_id: str
    entry_quantity: int
    fill_time_utc: datetime
    recognized_at_utc: datetime
    ended_at_utc: datetime
    end_reason: _ProtectionEnd
    opportunity_available_at_utc: datetime | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    opportunity_processed_at_utc: datetime | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class ProtectionDiagnostics(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    entry_fills: int
    max_unprotected_quantity: int
    max_recognition_delay_microseconds: int
    max_initial_exposure_microseconds: int
    initial_intervals_without_eligible_stop: int
    unprotected_candles: int
    confirmed_breach_candles: int
    ambiguous_breach_candles: int
    max_confirmed_adverse_excursion_inr_per_share: Decimal
    max_possible_adverse_excursion_inr_per_share: Decimal
    recent_initial_intervals: tuple[InitialProtectionInterval, ...]


class ExecutionProfile(StrEnum):
    LEGACY_EXPLORATORY = "legacy_exploratory"
    PARTIAL_RISK = "partial_risk"
    FULLY_GOVERNED = "fully_governed"


class ProtectionFailureEvidence(BaseModel):
    """Committed exposure and the simulator's bounded response to failed protection."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    entry_fill_id: str
    instrument_id: str
    strategy_id: str
    fill_quantity: int = Field(gt=0)
    intended_stop: Decimal = Field(gt=0)
    fill_at_utc: datetime
    failed_at_utc: datetime
    failure_reason: str
    initial_held_quantity: int = Field(ge=0)
    initial_protected_quantity: int = Field(ge=0)
    initial_unprotected_quantity: int = Field(ge=0)
    held_quantity: int = Field(ge=0)
    protected_quantity: int = Field(ge=0)
    unprotected_quantity: int = Field(ge=0)
    uncovered_through_utc: datetime
    uncovered_duration_microseconds: int = Field(ge=0)
    exposure_resolution: Literal["unresolved", "protected", "closed"]
    halt_state_sha256: str | None
    buy_cancellation_failures: tuple[str, ...]
    recovery_attempted_at_utc: datetime | None
    recovery_order_id: str | None
    recovery_filled_quantity: int = Field(ge=0)
    recovery_status: Literal["waiting", "working", "filled", "failed", "unnecessary"]
    recovery_reason: str | None

    @field_validator(
        "fill_at_utc", "failed_at_utc", "uncovered_through_utc", "recovery_attempted_at_utc"
    )
    @classmethod
    def _validate_timestamp(cls, value: datetime | None) -> datetime | None:
        return None if value is None else _require_utc(value, "protection failure timestamp")

    @model_validator(mode="after")
    def _validate_evidence(self) -> ProtectionFailureEvidence:
        if (
            self.initial_held_quantity
            != self.initial_protected_quantity + self.initial_unprotected_quantity
            or self.held_quantity != self.protected_quantity + self.unprotected_quantity
            or not self.fill_at_utc <= self.failed_at_utc <= self.uncovered_through_utc
            or (
                self.recovery_attempted_at_utc is not None
                and self.recovery_attempted_at_utc <= self.failed_at_utc
            )
        ):
            raise ValueError("Inconsistent protection failure quantities or times.")
        return self


class LiquidationScope(BaseModel):
    """One reconciled, product-specific owner position eligible for coordinated reduction."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    product_type: ProductType


class LiquidationEvent(BaseModel):
    """Causally recorded transition or terminal evidence for a coordinated exit."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    at_utc: datetime
    trigger: Literal["square_off", "emergency", "session_end", "replay_end", "entry_cleanup"]
    status: Literal[
        "exit_pending", "replacement_failed", "cancellation_failed", "unresolved_exposure"
    ]
    scope: LiquidationScope
    quantity: int = Field(gt=0)
    reserved_quantity: int = Field(ge=0)
    unprotected_quantity: int = Field(ge=0)
    activation_pending_quantity: int = Field(ge=0)
    liquidation_pending_quantity: int = Field(ge=0)
    exit_order_ids: tuple[str, ...] = ()
    stop_order_ids: tuple[str, ...] = ()
    operator_id: str | None = None
    authority_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    scheduled_close_utc: datetime | None = None
    calendar_sha256: str | None = None


class EntryRevalidationEvidence(BaseModel):
    """Independent risk reevaluation before an eligible BUY matching opportunity."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    order_id: str
    recognized_at_utc: datetime
    modeled_at_utc: datetime
    prior_remaining_quantity: int = Field(gt=0)
    permitted_quantity: int = Field(ge=0)
    reason: str


class ExecutionReport(BaseModel):
    """Immutable summary of order lifecycle transitions, fills, and simulation diagnostics."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    owner_selective_lots: bool = Field(default=False, exclude_if=lambda value: not value)
    execution_profile: ExecutionProfile | None = Field(default=None, exclude_if=lambda v: v is None)
    entry_controls_faulted: bool = Field(default=False, exclude_if=lambda v: not v)
    governed_intraday: bool = Field(default=False, exclude_if=lambda value: not value)
    liquidation_events: tuple[LiquidationEvent, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )
    entry_revalidation: tuple[EntryRevalidationEvidence, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )
    final_orders: tuple[SimulatedOrder, ...]
    fills: tuple[FillRecord, ...]
    audit_events: tuple[OrderAuditEvent, ...]
    diagnostics: ExecutionDiagnostics
    protection: ProtectionDiagnostics | None = Field(default=None, exclude_if=lambda v: v is None)
    protection_failures: tuple[ProtectionFailureEvidence, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )


class OrderStateMachine:
    """Enforces fail-closed state transitions, duplicate-fill guards, and fill accounting."""

    def __init__(self, initial_order: SimulatedOrder) -> None:
        if initial_order.status != OrderStatus.CREATED:
            raise OrderExecutionError(
                f"OrderStateMachine must start at CREATED, got {initial_order.status.value!r}."
            )
        self._order = initial_order
        self._seen_fill_ids: set[str] = set(initial_order.processed_fill_ids)
        self._total_notional = Decimal("0")
        self._events: list[OrderAuditEvent] = [
            OrderAuditEvent(
                event_sequence=1,
                order_id=initial_order.order_id,
                event_type=OrderAuditEventType.ORDER_CREATED,
                from_status=None,
                to_status=OrderStatus.CREATED,
                occurred_at_utc=initial_order.created_at_utc,
                visible_to_strategy_at_utc=initial_order.created_at_utc,
                reason_code="CREATED",
                detail=f"{initial_order.order_type.value} {initial_order.side.value}",
            )
        ]

    @property
    def order(self) -> SimulatedOrder:
        """Return current immutable `SimulatedOrder` snapshot."""
        return self._order

    @property
    def events(self) -> tuple[OrderAuditEvent, ...]:
        """Return ordered audit trail for this order."""
        return tuple(self._events)

    def snapshot_state(self) -> dict[str, Any]:
        """Snapshot current order state and audit event length for atomic rollback."""
        return {
            "order": self._order,
            "seen_fill_ids": set(self._seen_fill_ids),
            "total_notional": self._total_notional,
            "events_len": len(self._events),
        }

    def restore_state(self, snapshot: dict[str, Any]) -> None:
        """Restore exact prior order state and audit events after an aborted commit."""
        self._order = snapshot["order"]
        self._seen_fill_ids = set(snapshot["seen_fill_ids"])
        self._total_notional = snapshot["total_notional"]
        del self._events[snapshot["events_len"] :]

    def _assert_transition(self, target: OrderStatus) -> None:
        if self._order.status in TERMINAL_ORDER_STATUSES:
            raise OrderExecutionError(
                f"Terminal order {self._order.order_id!r} ({self._order.status.value}) "
                f"cannot transition to {target.value}."
            )
        allowed = ALLOWED_ORDER_TRANSITIONS[self._order.status]
        if target not in allowed:
            raise OrderExecutionError(
                f"Illegal order transition for {self._order.order_id!r}: "
                f"{self._order.status.value} -> {target.value}."
            )

    def _record_event(
        self,
        *,
        event_type: OrderAuditEventType,
        from_status: OrderStatus,
        to_status: OrderStatus,
        occurred_at_utc: datetime,
        visible_at_utc: datetime,
        reason_code: str,
        detail: str = "",
        fill_id: str | None = None,
    ) -> None:
        self._events.append(
            OrderAuditEvent(
                event_sequence=len(self._events) + 1,
                order_id=self._order.order_id,
                event_type=event_type,
                from_status=from_status,
                to_status=to_status,
                occurred_at_utc=occurred_at_utc,
                visible_to_strategy_at_utc=visible_at_utc,
                reason_code=reason_code,
                detail=detail,
                fill_id=fill_id,
            )
        )

    def accept(self, *, at_utc: datetime) -> SimulatedOrder:
        """Transition `CREATED -> ACCEPTED -> OPEN` (or `TRIGGER_PENDING` for stop orders)."""
        if self._order.requested_quantity % self._order.lot_size != 0:
            raise OrderExecutionError(
                f"Cannot accept order {self._order.order_id!r}: requested_quantity "
                f"({self._order.requested_quantity}) is not divisible by lot_size "
                f"({self._order.lot_size})."
            )
        prior = self._order.status
        self._assert_transition(OrderStatus.ACCEPTED)
        accepted = self._order.model_copy(
            update={
                "status": OrderStatus.ACCEPTED,
                "accepted_at_utc": at_utc,
                "updated_at_utc": at_utc,
            }
        )
        self._order = accepted
        self._record_event(
            event_type=OrderAuditEventType.ORDER_ACCEPTED,
            from_status=prior,
            to_status=OrderStatus.ACCEPTED,
            occurred_at_utc=at_utc,
            visible_at_utc=at_utc,
            reason_code="ACCEPTED",
        )

        is_stop = self._order.order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT)
        next_state = OrderStatus.TRIGGER_PENDING if is_stop else OrderStatus.OPEN
        self._assert_transition(next_state)
        opened = self._order.model_copy(update={"status": next_state, "updated_at_utc": at_utc})
        self._order = opened
        self._record_event(
            event_type=(
                OrderAuditEventType.STOP_TRIGGER_PENDING
                if is_stop
                else OrderAuditEventType.ORDER_OPENED
            ),
            from_status=OrderStatus.ACCEPTED,
            to_status=next_state,
            occurred_at_utc=at_utc,
            visible_at_utc=at_utc,
            reason_code="AWAITING_STOP_TRIGGER" if is_stop else "ACTIVE_OPEN",
        )
        return self._order

    def activate_stop(
        self, *, at_utc: datetime, visible_at_utc: datetime, detail: str = ""
    ) -> SimulatedOrder:
        """Transition `TRIGGER_PENDING -> OPEN` when stop condition triggers."""
        prior = self._order.status
        if prior != OrderStatus.TRIGGER_PENDING:
            raise OrderExecutionError(
                f"Cannot activate stop on order {self._order.order_id!r} in state {prior.value}."
            )
        self._assert_transition(OrderStatus.OPEN)
        self._order = self._order.model_copy(
            update={
                "status": OrderStatus.OPEN,
                "stop_triggered": True,
                "activated_at_utc": at_utc,
                "updated_at_utc": at_utc,
            }
        )
        self._record_event(
            event_type=OrderAuditEventType.STOP_ACTIVATED,
            from_status=prior,
            to_status=OrderStatus.OPEN,
            occurred_at_utc=at_utc,
            visible_at_utc=visible_at_utc,
            reason_code="STOP_TRIGGERED",
            detail=detail,
        )
        return self._order

    def apply_fill(self, fill: FillRecord) -> SimulatedOrder:
        """Record a fill against this order, checking duplicate IDs, overfills, and timestamps."""
        if fill.order_id != self._order.order_id:
            raise OrderExecutionError(
                f"Fill {fill.fill_id!r} targets {fill.order_id!r}, "
                f"expected {self._order.order_id!r}."
            )
        if fill.fill_id in self._seen_fill_ids:
            raise OrderExecutionError(
                f"Duplicate fill_id {fill.fill_id!r} rejected for order {self._order.order_id!r}."
            )
        if self._order.status in TERMINAL_ORDER_STATUSES:
            raise OrderExecutionError(
                f"Terminal order {self._order.order_id!r} ({self._order.status.value}) "
                "cannot receive subsequent fills."
            )
        if fill.fill_time_utc < self._order.earliest_executable_time_utc:
            raise OrderExecutionError(
                f"Fill time {fill.fill_time_utc.isoformat()} precedes "
                "earliest_executable_time_utc "
                f"{self._order.earliest_executable_time_utc.isoformat()}."
            )
        new_filled = self._order.filled_quantity + fill.quantity
        if new_filled > self._order.requested_quantity:
            raise OrderExecutionError(
                f"Overfill rejected for {self._order.order_id!r}: {new_filled} > "
                f"{self._order.requested_quantity}."
            )
        new_rem = self._order.requested_quantity - new_filled
        target_status = OrderStatus.FILLED if new_rem == 0 else OrderStatus.PARTIALLY_FILLED
        self._assert_transition(target_status)

        self._seen_fill_ids.add(fill.fill_id)
        self._total_notional += fill.execution_price * Decimal(fill.quantity)
        avg_px = self._total_notional / Decimal(new_filled)
        prior = self._order.status
        self._order = self._order.model_copy(
            update={
                "filled_quantity": new_filled,
                "remaining_quantity": new_rem,
                "average_fill_price": avg_px,
                "status": target_status,
                "updated_at_utc": fill.fill_time_utc,
                "processed_fill_ids": (*self._order.processed_fill_ids, fill.fill_id),
            }
        )
        self._record_event(
            event_type=OrderAuditEventType.FILL_RECORDED,
            from_status=prior,
            to_status=target_status,
            occurred_at_utc=fill.fill_time_utc,
            visible_at_utc=fill.visible_to_strategy_at_utc,
            reason_code="FILLED" if target_status == OrderStatus.FILLED else "PARTIALLY_FILLED",
            detail=f"qty={fill.quantity}@{fill.execution_price}",
            fill_id=fill.fill_id,
        )
        return self._order

    def cancel(self, *, at_utc: datetime, visible_at_utc: datetime, reason: str) -> SimulatedOrder:
        """Transition non-terminal order to `CANCELLED` while preserving prior fills."""
        prior = self._order.status
        self._assert_transition(OrderStatus.CANCELLED)
        self._order = self._order.model_copy(
            update={
                "status": OrderStatus.CANCELLED,
                "updated_at_utc": at_utc,
                "rejection_reason": reason,
            }
        )
        self._record_event(
            event_type=OrderAuditEventType.ORDER_CANCELLED,
            from_status=prior,
            to_status=OrderStatus.CANCELLED,
            occurred_at_utc=at_utc,
            visible_at_utc=visible_at_utc,
            reason_code="CANCELLED",
            detail=reason,
        )
        return self._order

    def expire(self, *, at_utc: datetime, visible_at_utc: datetime, reason: str) -> SimulatedOrder:
        """Transition non-terminal order to `EXPIRED` while preserving prior fills."""
        prior = self._order.status
        self._assert_transition(OrderStatus.EXPIRED)
        self._order = self._order.model_copy(
            update={
                "status": OrderStatus.EXPIRED,
                "updated_at_utc": at_utc,
                "rejection_reason": reason,
            }
        )
        self._record_event(
            event_type=OrderAuditEventType.ORDER_EXPIRED,
            from_status=prior,
            to_status=OrderStatus.EXPIRED,
            occurred_at_utc=at_utc,
            visible_at_utc=visible_at_utc,
            reason_code="EXPIRED",
            detail=reason,
        )
        return self._order

    def reject(self, *, at_utc: datetime, reason: str) -> SimulatedOrder:
        """Transition pre-fill order to `REJECTED`."""
        prior = self._order.status
        self._assert_transition(OrderStatus.REJECTED)
        self._order = self._order.model_copy(
            update={
                "status": OrderStatus.REJECTED,
                "updated_at_utc": at_utc,
                "rejection_reason": reason,
            }
        )
        self._record_event(
            event_type=OrderAuditEventType.ORDER_REJECTED,
            from_status=prior,
            to_status=OrderStatus.REJECTED,
            occurred_at_utc=at_utc,
            visible_at_utc=at_utc,
            reason_code="REJECTED",
            detail=reason,
        )
        return self._order
