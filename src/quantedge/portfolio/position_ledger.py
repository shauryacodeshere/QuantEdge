"""Long-only cash-equity position ledger with weighted-average & individual lot tracking."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from quantedge.portfolio.contracts import (
    InsufficientInventoryError,
    OrderSide,
    PortfolioReconciliationError,
    ProductType,
    round_inr,
)

_AVG_PRICE_QUANTUM = Decimal("0.0001")


class PositionActionType(StrEnum):
    """Canonical position-ledger mutation event types."""

    BUY_FILL = "BUY_FILL"
    SELL_FILL = "SELL_FILL"
    RESERVE_SELL = "RESERVE_SELL"
    RELEASE_SELL_RESERVATION = "RELEASE_SELL_RESERVATION"


class AcquisitionLot(BaseModel):
    """Immutable original BUY fill preserved for future FIFO/tax auditability."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    fill_id: str = Field(min_length=8)
    order_id: str = Field(min_length=8)
    instrument_id: str = Field(min_length=1)
    product_type: ProductType
    strategy_id: str | None = Field(default=None, min_length=1, exclude_if=lambda v: v is None)
    acquired_at_utc: datetime
    original_qty: int = Field(ge=1)
    remaining_qty: int = Field(ge=0)
    unit_price: Decimal = Field(gt=Decimal("0"))
    total_cost_ex_fees: Decimal = Field(gt=Decimal("0"))
    total_fees: Decimal = Field(ge=Decimal("0"))
    remaining_cost_ex_fees: Decimal = Field(ge=Decimal("0"))
    remaining_fees: Decimal = Field(ge=Decimal("0"))

    @field_validator("acquired_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("AcquisitionLot.acquired_at_utc must be timezone-aware UTC.")
        return value.astimezone(UTC)


class PositionState(BaseModel):
    """Instrument aggregate. A null product denotes separately attributed mixed inventory."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    product_type: ProductType | None
    quantity: int = Field(ge=0)
    reserved_sell_quantity: int = Field(ge=0)
    available_sell_quantity: int = Field(ge=0)
    weighted_avg_price: Decimal = Field(ge=Decimal("0"))
    remaining_acquisition_cost: Decimal = Field(ge=Decimal("0"))
    remaining_acquisition_fees: Decimal = Field(ge=Decimal("0"))
    gross_realized_pnl: Decimal
    net_realized_pnl: Decimal
    cumulative_fees: Decimal = Field(ge=Decimal("0"))
    cumulative_buy_notional: Decimal = Field(ge=Decimal("0"))
    cumulative_sell_notional: Decimal = Field(ge=Decimal("0"))
    open_lots: tuple[AcquisitionLot, ...] = Field(default=())


class PositionLedgerEntry(BaseModel):
    """Immutable position ledger audit entry."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    entry_sequence: int = Field(ge=1)
    entry_id: str = Field(min_length=8)
    timestamp_utc: datetime
    instrument_id: str = Field(min_length=1)
    product_type: ProductType
    action: PositionActionType
    quantity_delta: int
    price: Decimal = Field(ge=Decimal("0"))
    fees: Decimal = Field(ge=Decimal("0"))
    realized_gross_pnl_delta: Decimal
    realized_net_pnl_delta: Decimal
    quantity_after: int = Field(ge=0)
    reserved_sell_after: int = Field(ge=0)
    weighted_avg_price_after: Decimal = Field(ge=Decimal("0"))
    fill_id: str | None = Field(default=None)
    order_id: str | None = Field(default=None)
    strategy_id: str | None = Field(default=None, min_length=1, exclude_if=lambda v: v is None)

    @field_validator("timestamp_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("PositionLedgerEntry.timestamp_utc must be timezone-aware UTC.")
        return value.astimezone(UTC)


class PositionLedger:
    """Authoritative long-only position & weighted-average cost-basis ledger."""

    def __init__(
        self,
        *,
        default_product_type: ProductType = ProductType.DELIVERY,
        owner_selective: bool = False,
        owner_selective_products: bool = False,
    ) -> None:
        self._default_product_type = default_product_type
        self._positions: dict[str, PositionState] = {}
        self._sell_reservations: dict[str, dict[str, int]] = {}  # inst_id -> {group_key: qty}
        self._entries: list[PositionLedgerEntry] = []
        if owner_selective_products and not owner_selective:
            raise ValueError("Product-selective lots require owner-selective accounting.")
        self._owner_selective = owner_selective
        self._owner_selective_products = owner_selective_products
        self._reservation_owners: dict[tuple[str, str], str] = {}

    @property
    def entries(self) -> tuple[PositionLedgerEntry, ...]:
        """Return ordered immutable position ledger entries."""
        return tuple(self._entries)

    def get_position(self, instrument_id: str) -> PositionState:
        """Return current `PositionState` for `instrument_id` (zero-qty default if flat)."""
        pos = self._positions.get(instrument_id)
        if pos is not None:
            return pos
        return PositionState(
            instrument_id=instrument_id,
            product_type=self._default_product_type,
            quantity=0,
            reserved_sell_quantity=0,
            available_sell_quantity=0,
            weighted_avg_price=Decimal("0.0000"),
            remaining_acquisition_cost=Decimal("0.00"),
            remaining_acquisition_fees=Decimal("0.00"),
            gross_realized_pnl=Decimal("0.00"),
            net_realized_pnl=Decimal("0.00"),
            cumulative_fees=Decimal("0.00"),
            cumulative_buy_notional=Decimal("0.00"),
            cumulative_sell_notional=Decimal("0.00"),
            open_lots=(),
        )

    def all_positions(self) -> tuple[PositionState, ...]:
        """Return all tracked positions ordered by `instrument_id`."""
        return tuple(self._positions[k] for k in sorted(self._positions))

    def open_positions(self) -> tuple[PositionState, ...]:
        """Return positions with non-zero share quantity ordered by `instrument_id`."""
        return tuple(
            self._positions[k] for k in sorted(self._positions) if self._positions[k].quantity > 0
        )

    def quantity_for(self, instrument_id: str) -> int:
        """Return held quantity for `instrument_id`."""
        return self.get_position(instrument_id).quantity

    def reserved_sell_for(self, instrument_id: str) -> int:
        """Return reserved sell quantity across active standalone/coordinated groups."""
        return sum(self._sell_reservations.get(instrument_id, {}).values())

    def sell_reservation_quantity(self, instrument_id: str, reservation_key: str) -> int:
        """Read the remaining inventory backing one sell order or coordinated group."""
        return self._sell_reservations.get(instrument_id, {}).get(reservation_key, 0)

    def available_sell_for(self, instrument_id: str) -> int:
        """Return unreserved long shares available for new sell orders."""
        pos = self.get_position(instrument_id)
        return max(0, pos.quantity - self.reserved_sell_for(instrument_id))

    def quantity_for_owner(self, instrument_id: str, strategy_id: str) -> int:
        return sum(
            lot.remaining_qty
            for lot in self.get_position(instrument_id).open_lots
            if lot.strategy_id == strategy_id
        )

    def product_for_owner(self, instrument_id: str, strategy_id: str) -> ProductType | None:
        products = {
            lot.product_type
            for lot in self.get_position(instrument_id).open_lots
            if lot.strategy_id == strategy_id
        }
        return next(iter(products)) if len(products) == 1 else None

    def reservation_owner(self, instrument_id: str, key: str) -> str | None:
        return self._reservation_owners.get((instrument_id, key))

    def reserved_for_owner(self, instrument_id: str, strategy_id: str) -> int:
        return sum(
            quantity
            for key, quantity in self._sell_reservations.get(instrument_id, {}).items()
            if self.reservation_owner(instrument_id, key) == strategy_id
        )

    def available_for_owner(self, instrument_id: str, strategy_id: str) -> int:
        return self.quantity_for_owner(instrument_id, strategy_id) - self.reserved_for_owner(
            instrument_id, strategy_id
        )

    def _require_owner(self, strategy_id: str | None) -> None:
        if (self._owner_selective and (strategy_id is None or not strategy_id.strip())) or (
            not self._owner_selective and strategy_id is not None
        ):
            raise PortfolioReconciliationError("Inventory ownership is missing or unsupported.")

    def snapshot_state(self) -> dict[str, Any]:
        """Snapshot internal positions, reservations, and entries for atomic rollback."""
        return {
            "positions": dict(self._positions),
            "sell_reservations": {k: dict(v) for k, v in self._sell_reservations.items()},
            "entries_len": len(self._entries),
            "reservation_owners": dict(self._reservation_owners),
        }

    def restore_state(self, snapshot: dict[str, Any]) -> None:
        """Restore position ledger identically upon atomic fill failure."""
        self._positions = dict(snapshot["positions"])
        self._sell_reservations = {k: dict(v) for k, v in snapshot["sell_reservations"].items()}
        self._reservation_owners = dict(snapshot.get("reservation_owners", {}))
        del self._entries[snapshot["entries_len"] :]

    def _append_entry(
        self,
        *,
        timestamp_utc: datetime,
        instrument_id: str,
        product_type: ProductType,
        action: PositionActionType,
        quantity_delta: int,
        price: Decimal,
        fees: Decimal,
        realized_gross_delta: Decimal,
        realized_net_delta: Decimal,
        pos_after: PositionState,
        fill_id: str | None = None,
        order_id: str | None = None,
        strategy_id: str | None = None,
    ) -> PositionLedgerEntry:
        seq = len(self._entries) + 1
        payload = {
            "seq": seq,
            "inst": instrument_id,
            "act": action.value,
            "dq": quantity_delta,
            "px": str(price),
            "fee": str(fees),
            "fill_id": fill_id,
            "order_id": order_id,
        }
        if strategy_id is not None:
            payload["strategy_id"] = strategy_id
        entry_id = (
            f"pos_{hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:20]}"
        )
        entry = PositionLedgerEntry(
            entry_sequence=seq,
            entry_id=entry_id,
            timestamp_utc=timestamp_utc,
            instrument_id=instrument_id,
            product_type=product_type,
            action=action,
            quantity_delta=quantity_delta,
            price=price,
            fees=fees,
            realized_gross_pnl_delta=realized_gross_delta,
            realized_net_pnl_delta=realized_net_delta,
            quantity_after=pos_after.quantity,
            reserved_sell_after=pos_after.reserved_sell_quantity,
            weighted_avg_price_after=pos_after.weighted_avg_price,
            fill_id=fill_id,
            order_id=order_id,
            strategy_id=strategy_id,
        )
        self._entries.append(entry)
        return entry

    def seed_position(
        self,
        *,
        instrument_id: str,
        quantity: int,
        average_price: Decimal,
        at_utc: datetime,
        product_type: ProductType | None = None,
    ) -> PositionState:
        """Initialize an opening long equity position cleanly (synthetic setups)."""
        if self._owner_selective and quantity:
            raise PortfolioReconciliationError(
                "Owner-selective inventory requires originating fills."
            )
        if quantity < 0 or average_price <= Decimal("0") or not average_price.is_finite():
            raise ValueError(
                "seed_position requires quantity >= 0 and positive finite average_price."
            )
        existing = self.get_position(instrument_id)
        if existing.quantity != 0 or self.reserved_sell_for(instrument_id) != 0:
            raise PortfolioReconciliationError(
                f"Cannot seed_position for {instrument_id!r} with active holdings/reservations."
            )
        p_type = product_type or self._default_product_type
        if quantity == 0:
            return existing
        cost = round_inr(average_price * Decimal(quantity))
        lot = AcquisitionLot(
            fill_id=f"seed_{instrument_id}_{quantity}"[:24].ljust(8, "_"),
            order_id="seed_order_000",
            instrument_id=instrument_id,
            product_type=p_type,
            acquired_at_utc=at_utc,
            original_qty=quantity,
            remaining_qty=quantity,
            unit_price=average_price,
            total_cost_ex_fees=cost,
            total_fees=Decimal("0.00"),
            remaining_cost_ex_fees=cost,
            remaining_fees=Decimal("0.00"),
        )
        state = PositionState(
            instrument_id=instrument_id,
            product_type=p_type,
            quantity=quantity,
            reserved_sell_quantity=0,
            available_sell_quantity=quantity,
            weighted_avg_price=average_price.quantize(_AVG_PRICE_QUANTUM, rounding=ROUND_HALF_UP),
            remaining_acquisition_cost=cost,
            remaining_acquisition_fees=Decimal("0.00"),
            gross_realized_pnl=Decimal("0.00"),
            net_realized_pnl=Decimal("0.00"),
            cumulative_fees=Decimal("0.00"),
            cumulative_buy_notional=cost,
            cumulative_sell_notional=Decimal("0.00"),
            open_lots=(lot,),
        )
        self._positions[instrument_id] = state
        return state

    def reserve_for_sell(
        self,
        *,
        instrument_id: str,
        reservation_key: str,
        quantity: int,
        at_utc: datetime,
        allow_shared_group: bool = False,
        strategy_id: str | None = None,
        product_type: ProductType | None = None,
    ) -> PositionState:
        """Reserve shares for a SELL (`allow_shared_group` uses max across coordinated pair)."""
        if quantity <= 0:
            raise ValueError("Sell reservation quantity must be > 0.")
        pos = self.get_position(instrument_id)
        self._require_owner(strategy_id)
        if strategy_id is not None and (
            allow_shared_group
            or quantity > self.available_for_owner(instrument_id, strategy_id)
            or (
                self._owner_selective_products
                and (
                    product_type is None
                    or product_type != self.product_for_owner(instrument_id, strategy_id)
                )
            )
        ):
            raise InsufficientInventoryError(
                "Insufficient owner inventory or unsupported shared sell."
            )
        inst_groups = self._sell_reservations.get(instrument_id, {})
        current_group_res = inst_groups.get(reservation_key, 0)
        if allow_shared_group:
            proposed_group_res = max(current_group_res, quantity)
        else:
            if reservation_key in inst_groups:
                raise PortfolioReconciliationError(
                    f"Duplicate sell reservation key {reservation_key!r} for {instrument_id!r}."
                )
            proposed_group_res = quantity

        other_reserved = sum(v for k, v in inst_groups.items() if k != reservation_key)
        if other_reserved + proposed_group_res > pos.quantity:
            avail = max(0, pos.quantity - other_reserved)
            raise InsufficientInventoryError(
                f"Insufficient unreserved inventory for {instrument_id!r}: "
                f"requested={quantity}, available_unreserved={avail}, held={pos.quantity}."
            )
        self._sell_reservations.setdefault(instrument_id, {})[reservation_key] = proposed_group_res
        if strategy_id is not None:
            self._reservation_owners[instrument_id, reservation_key] = strategy_id
        inst_groups = self._sell_reservations[instrument_id]
        total_res = sum(inst_groups.values())
        updated = pos.model_copy(
            update={
                "reserved_sell_quantity": total_res,
                "available_sell_quantity": max(0, pos.quantity - total_res),
            }
        )
        self._positions[instrument_id] = updated
        self._append_entry(
            timestamp_utc=at_utc,
            instrument_id=instrument_id,
            product_type=product_type or pos.product_type or self._default_product_type,
            action=PositionActionType.RESERVE_SELL,
            quantity_delta=0,
            price=Decimal("0.00"),
            fees=Decimal("0.00"),
            realized_gross_delta=Decimal("0.00"),
            realized_net_delta=Decimal("0.00"),
            pos_after=updated,
            order_id=reservation_key,
            strategy_id=strategy_id,
        )
        return updated

    def sync_sell_reservation_remaining(
        self,
        *,
        instrument_id: str,
        reservation_key: str,
        remaining_quantity: int,
        at_utc: datetime,
        strategy_id: str | None = None,
        product_type: ProductType | None = None,
    ) -> PositionState:
        """Update or release sell reservation after cancellation, expiry, or partial exit."""
        pos = self.get_position(instrument_id)
        self._require_owner(strategy_id)
        if strategy_id is not None and (
            self.reservation_owner(instrument_id, reservation_key) != strategy_id
            or remaining_quantity > self.sell_reservation_quantity(instrument_id, reservation_key)
            or (
                self._owner_selective_products
                and (
                    product_type is None
                    or product_type != self.product_for_owner(instrument_id, strategy_id)
                )
            )
        ):
            raise InsufficientInventoryError(
                "Sell reservation belongs to another or unknown owner."
            )
        inst_groups = self._sell_reservations.setdefault(instrument_id, {})
        if remaining_quantity <= 0:
            self._reservation_owners.pop((instrument_id, reservation_key), None)
            inst_groups.pop(reservation_key, None)
        else:
            inst_groups[reservation_key] = min(remaining_quantity, pos.quantity)
        if not inst_groups:
            self._sell_reservations.pop(instrument_id, None)
        total_res = sum(inst_groups.values())
        if total_res > pos.quantity:
            raise PortfolioReconciliationError(
                f"Reserved sell ({total_res}) exceeds holdings ({pos.quantity}) "
                f"for {instrument_id!r}."
            )
        updated = pos.model_copy(
            update={
                "reserved_sell_quantity": total_res,
                "available_sell_quantity": max(0, pos.quantity - total_res),
            }
        )
        self._positions[instrument_id] = updated
        self._append_entry(
            timestamp_utc=at_utc,
            instrument_id=instrument_id,
            product_type=product_type or pos.product_type or self._default_product_type,
            action=PositionActionType.RELEASE_SELL_RESERVATION,
            quantity_delta=0,
            price=Decimal("0.00"),
            fees=Decimal("0.00"),
            realized_gross_delta=Decimal("0.00"),
            realized_net_delta=Decimal("0.00"),
            pos_after=updated,
            order_id=reservation_key,
            strategy_id=strategy_id,
        )
        return updated

    def apply_fill(
        self,
        *,
        order_id: str,
        fill_id: str,
        instrument_id: str,
        side: OrderSide,
        quantity: int,
        price: Decimal,
        fees: Decimal,
        product_type: ProductType,
        at_utc: datetime,
        reservation_key: str | None = None,
        remaining_group_sell_qty: int | None = None,
        strategy_id: str | None = None,
    ) -> tuple[PositionState, PositionLedgerEntry]:
        """Apply BUY or SELL fill using weighted-average basis and exact partial fee allocation."""
        self._require_owner(strategy_id)
        if self._owner_selective:
            if not self._owner_selective_products and product_type != ProductType.DELIVERY:
                raise PortfolioReconciliationError(
                    "Owner-selective lots require delivery inventory."
                )
            self.verify_reconciliation()
        if quantity <= 0 or price <= Decimal("0") or fees < Decimal("0"):
            raise ValueError("Invalid fill quantity, price, or fees.")

        pos = self.get_position(instrument_id)
        if (
            not self._owner_selective_products
            and pos.quantity > 0
            and pos.product_type != product_type
        ):
            raise PortfolioReconciliationError(
                f"Cannot mix product types on open {instrument_id!r} position: "
                f"existing={pos.product_type}, fill={product_type.value}."
            )

        if self._owner_selective and pos.open_lots and at_utc < pos.open_lots[-1].acquired_at_utc:
            raise PortfolioReconciliationError(
                "Owner-selective fills cannot precede existing lots."
            )

        if side == OrderSide.BUY:
            if (
                strategy_id is not None
                and self.quantity_for_owner(instrument_id, strategy_id)
                and (self.product_for_owner(instrument_id, strategy_id) != product_type)
            ):
                raise PortfolioReconciliationError(
                    "An owner cannot mix products in one instrument."
                )
            consideration = round_inr(price * Decimal(quantity))
            fee_amt = round_inr(fees)
            new_qty = pos.quantity + quantity
            new_cost = round_inr(pos.remaining_acquisition_cost + consideration)
            new_acq_fees = round_inr(pos.remaining_acquisition_fees + fee_amt)
            new_avg = (new_cost / Decimal(new_qty)).quantize(
                _AVG_PRICE_QUANTUM, rounding=ROUND_HALF_UP
            )
            lot = AcquisitionLot(
                fill_id=fill_id,
                order_id=order_id,
                instrument_id=instrument_id,
                product_type=product_type,
                strategy_id=strategy_id,
                acquired_at_utc=at_utc,
                original_qty=quantity,
                remaining_qty=quantity,
                unit_price=price,
                total_cost_ex_fees=consideration,
                total_fees=fee_amt,
                remaining_cost_ex_fees=consideration,
                remaining_fees=fee_amt,
            )
            total_res = self.reserved_sell_for(instrument_id)
            updated = pos.model_copy(
                update={
                    "product_type": (
                        None if pos.quantity and pos.product_type != product_type else product_type
                    ),
                    "quantity": new_qty,
                    "reserved_sell_quantity": total_res,
                    "available_sell_quantity": max(0, new_qty - total_res),
                    "weighted_avg_price": new_avg,
                    "remaining_acquisition_cost": new_cost,
                    "remaining_acquisition_fees": new_acq_fees,
                    "cumulative_fees": round_inr(pos.cumulative_fees + fee_amt),
                    "cumulative_buy_notional": round_inr(
                        pos.cumulative_buy_notional + consideration
                    ),
                    "open_lots": (*pos.open_lots, lot),
                }
            )
            self._positions[instrument_id] = updated
            entry = self._append_entry(
                timestamp_utc=at_utc,
                instrument_id=instrument_id,
                product_type=product_type,
                action=PositionActionType.BUY_FILL,
                quantity_delta=quantity,
                price=price,
                fees=fee_amt,
                realized_gross_delta=Decimal("0.00"),
                realized_net_delta=Decimal("0.00"),
                pos_after=updated,
                fill_id=fill_id,
                order_id=order_id,
                strategy_id=strategy_id,
            )
            return updated, entry

        # SELL liquidation (weighted-average internal PnL + FIFO lot tracking retained)
        if quantity > pos.quantity:
            raise InsufficientInventoryError(
                f"SELL fill {fill_id!r} ({quantity}) exceeds held quantity ({pos.quantity}) "
                f"for {instrument_id!r}; short selling is disallowed."
            )

        own_reservation = self._sell_reservations.get(instrument_id, {}).get(
            reservation_key or order_id, 0
        )
        if quantity > pos.available_sell_quantity + own_reservation:
            raise InsufficientInventoryError(
                f"SELL fill {fill_id!r} would consume inventory reserved for another order."
            )

        if strategy_id is not None and (
            reservation_key is None
            or self.reservation_owner(instrument_id, reservation_key) != strategy_id
            or self.product_for_owner(instrument_id, strategy_id) != product_type
            or not quantity
            <= own_reservation
            <= self.quantity_for_owner(instrument_id, strategy_id)
            or remaining_group_sell_qty != own_reservation - quantity
        ):
            raise InsufficientInventoryError("Fill exceeds the verified owner sell reservation.")

        proceeds = round_inr(price * Decimal(quantity))
        sell_fee = round_inr(fees)
        if quantity == pos.quantity:
            alloc_cost = pos.remaining_acquisition_cost
            alloc_buy_fees = pos.remaining_acquisition_fees
        else:
            alloc_cost = round_inr(
                pos.remaining_acquisition_cost * Decimal(quantity) / Decimal(pos.quantity)
            )
            alloc_buy_fees = round_inr(
                pos.remaining_acquisition_fees * Decimal(quantity) / Decimal(pos.quantity)
            )

        # Update open lots chronologically (preserving remaining lot attribution)
        to_consume = quantity
        new_lots: list[AcquisitionLot] = []
        for lot in pos.open_lots:
            if to_consume == 0 or (strategy_id is not None and lot.strategy_id != strategy_id):
                new_lots.append(lot)
            elif lot.remaining_qty <= to_consume:
                to_consume -= lot.remaining_qty
            else:
                new_rem_qty = lot.remaining_qty - to_consume
                frac_cost = round_inr(
                    lot.remaining_cost_ex_fees * Decimal(new_rem_qty) / Decimal(lot.remaining_qty)
                )
                frac_fee = round_inr(
                    lot.remaining_fees * Decimal(new_rem_qty) / Decimal(lot.remaining_qty)
                )
                new_lots.append(
                    lot.model_copy(
                        update={
                            "remaining_qty": new_rem_qty,
                            "remaining_cost_ex_fees": frac_cost,
                            "remaining_fees": frac_fee,
                        }
                    )
                )
                to_consume = 0

        if strategy_id is not None:
            if to_consume:
                raise InsufficientInventoryError("Owner lots did not cover the fill.")
            alloc_cost = pos.remaining_acquisition_cost - sum(
                lot.remaining_cost_ex_fees for lot in new_lots
            )
            alloc_buy_fees = pos.remaining_acquisition_fees - sum(
                lot.remaining_fees for lot in new_lots
            )

        new_qty = pos.quantity - quantity
        new_cost = round_inr(pos.remaining_acquisition_cost - alloc_cost)
        new_acq_fees = round_inr(pos.remaining_acquisition_fees - alloc_buy_fees)
        gross_delta = round_inr(proceeds - alloc_cost)
        net_delta = round_inr(proceeds - alloc_cost - alloc_buy_fees - sell_fee)
        new_avg = (
            Decimal("0.0000")
            if new_qty == 0
            else (new_cost / Decimal(new_qty)).quantize(_AVG_PRICE_QUANTUM, rounding=ROUND_HALF_UP)
        )

        if reservation_key is not None:
            inst_groups = self._sell_reservations.setdefault(instrument_id, {})
            if remaining_group_sell_qty is None or remaining_group_sell_qty <= 0 or new_qty == 0:
                inst_groups.pop(reservation_key, None)
                self._reservation_owners.pop((instrument_id, reservation_key), None)
            else:
                inst_groups[reservation_key] = min(remaining_group_sell_qty, new_qty)
            if not inst_groups:
                self._sell_reservations.pop(instrument_id, None)

        # Clamp any other active groups if remaining quantity dropped below combined reservations.
        if new_qty == 0:
            self._sell_reservations.pop(instrument_id, None)
        total_res = self.reserved_sell_for(instrument_id)
        if total_res > new_qty:
            # Trim reservations down conservatively if unreserved/extra exits ran; caller
            # cancels stale excess coordinated exits right alongside this.
            inst_groups = self._sell_reservations.get(instrument_id, {})
            excess = total_res - new_qty
            for k in sorted(inst_groups, reverse=True):
                if excess <= 0:
                    break
                cur = inst_groups[k]
                take = min(cur, excess)
                if cur - take == 0:
                    inst_groups.pop(k)
                else:
                    inst_groups[k] = cur - take
                excess -= take
            total_res = self.reserved_sell_for(instrument_id)

        products = {lot.product_type for lot in new_lots}
        updated = pos.model_copy(
            update={
                "product_type": (next(iter(products), product_type) if len(products) <= 1 else None)
                if self._owner_selective_products
                else pos.product_type,
                "quantity": new_qty,
                "reserved_sell_quantity": total_res,
                "available_sell_quantity": max(0, new_qty - total_res),
                "weighted_avg_price": new_avg,
                "remaining_acquisition_cost": new_cost,
                "remaining_acquisition_fees": new_acq_fees,
                "gross_realized_pnl": round_inr(pos.gross_realized_pnl + gross_delta),
                "net_realized_pnl": round_inr(pos.net_realized_pnl + net_delta),
                "cumulative_fees": round_inr(pos.cumulative_fees + sell_fee),
                "cumulative_sell_notional": round_inr(pos.cumulative_sell_notional + proceeds),
                "open_lots": tuple(new_lots),
            }
        )
        self._positions[instrument_id] = updated
        entry = self._append_entry(
            timestamp_utc=at_utc,
            instrument_id=instrument_id,
            product_type=product_type,
            action=PositionActionType.SELL_FILL,
            quantity_delta=-quantity,
            price=price,
            fees=sell_fee,
            realized_gross_delta=gross_delta,
            realized_net_delta=net_delta,
            pos_after=updated,
            fill_id=fill_id,
            order_id=order_id,
            strategy_id=strategy_id,
        )
        return updated, entry

    def verify_reconciliation(self) -> None:
        """Verify non-negative inventory, reservation bounds, and open/closed PnL exactness."""
        for inst_id, pos in self._positions.items():
            if pos.quantity < 0:
                raise PortfolioReconciliationError(f"Negative quantity on {inst_id!r}.")
            if pos.reserved_sell_quantity > pos.quantity:
                raise PortfolioReconciliationError(
                    f"Reserved sell ({pos.reserved_sell_quantity}) > quantity ({pos.quantity}) "
                    f"on {inst_id!r}."
                )
            lot_qty_sum = sum(lot.remaining_qty for lot in pos.open_lots)
            if lot_qty_sum != pos.quantity:
                raise PortfolioReconciliationError(
                    f"Open lots quantity sum ({lot_qty_sum}) != position quantity "
                    f"({pos.quantity}) on {inst_id!r}."
                )
            if self._owner_selective:
                slots = self._sell_reservations.get(inst_id, {})
                owners = {lot.strategy_id for lot in pos.open_lots}
                if (
                    None in owners
                    or len({(lot.strategy_id, lot.product_type) for lot in pos.open_lots})
                    != len(owners)
                    or len({lot.fill_id for lot in pos.open_lots}) != len(pos.open_lots)
                    or sum(lot.remaining_cost_ex_fees for lot in pos.open_lots)
                    != pos.remaining_acquisition_cost
                    or sum(lot.remaining_fees for lot in pos.open_lots)
                    != pos.remaining_acquisition_fees
                    or sum(slots.values()) != pos.reserved_sell_quantity
                    or any(self.reservation_owner(inst_id, key) not in owners for key in slots)
                    or any(
                        self.available_for_owner(inst_id, owner) < 0
                        for owner in owners
                        if owner is not None
                    )
                ):
                    raise PortfolioReconciliationError(
                        "Owner lots, basis or reservations do not reconcile."
                    )
            expected_gross = round_inr(
                pos.cumulative_sell_notional
                - (pos.cumulative_buy_notional - pos.remaining_acquisition_cost)
            )
            if pos.gross_realized_pnl != expected_gross:
                raise PortfolioReconciliationError(
                    f"Position {inst_id!r} gross_realized_pnl {pos.gross_realized_pnl} != "
                    f"expected {expected_gross}."
                )
            expected_net = round_inr(
                pos.cumulative_sell_notional
                - (pos.cumulative_buy_notional - pos.remaining_acquisition_cost)
                - (pos.cumulative_fees - pos.remaining_acquisition_fees)
            )
            if pos.net_realized_pnl != expected_net:
                raise PortfolioReconciliationError(
                    f"Position {inst_id!r} net_realized_pnl {pos.net_realized_pnl} != "
                    f"expected {expected_net}."
                )
            if pos.quantity == 0 and (
                pos.remaining_acquisition_cost != Decimal("0.00")
                or pos.remaining_acquisition_fees != Decimal("0.00")
                or len(pos.open_lots) != 0
            ):
                raise PortfolioReconciliationError(
                    f"Closed position {inst_id!r} still carries non-zero basis or lots."
                )
