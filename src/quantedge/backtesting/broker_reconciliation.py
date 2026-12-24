"""Provider-independent evidence and comparison for the synthetic broker seam."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Literal

from pydantic import Field, field_validator

from quantedge.backtesting.fingerprints import canonical_bytes, digest
from quantedge.backtesting.orders import (
    ExecutionReport,
    OrderStatus,
    SimulatedOrder,
    protective_intent_id,
)
from quantedge.portfolio import (
    OrderSide,
    OrderType,
    PortfolioEquitySnapshot,
    ProductType,
    TimeInForce,
)
from quantedge.portfolio.position_ledger import PositionState
from quantedge.risk.contracts import Cash, Identity, Price, Quantity, RiskContract, UtcTime


class BrokerBinding(RiskContract):
    account_id: Identity
    stream_id: Identity
    max_age_seconds: int = Field(gt=0, le=3600)
    acknowledgment_grace_seconds: int = Field(ge=0, le=3600)


class BrokerOrder(RiskContract):
    order_id: Identity
    client_order_id: Identity
    intent_id: Identity
    instrument_id: Identity
    side: OrderSide
    product_type: ProductType | None
    order_type: OrderType
    time_in_force: TimeInForce
    quantity: Quantity = Field(gt=0)
    filled_quantity: Quantity
    limit_price: Price | None = None
    stop_price: Price | None = None
    status: OrderStatus
    updated_at_utc: UtcTime

    def terms(self) -> tuple[object, ...]:
        return (
            self.intent_id,
            self.instrument_id,
            self.side,
            self.product_type,
            self.order_type,
            self.time_in_force,
            self.quantity,
            self.limit_price,
            self.stop_price,
        )


class BrokerFill(RiskContract):
    fill_id: Identity
    order_id: Identity
    # Explicit association supplied by the synthetic adapter. Never inferred from price alone.
    local_fill_id: Identity
    instrument_id: Identity
    side: OrderSide
    quantity: Quantity = Field(gt=0)
    price: Price
    executed_at_utc: UtcTime


class BrokerPosition(RiskContract):
    instrument_id: Identity
    quantity: Quantity
    reserved_quantity: Quantity


class BrokerFunds(RiskContract):
    currency: Literal["INR"] = "INR"
    cash: Cash
    reserved: Cash
    unsettled: Cash
    available: Cash
    transaction_charges: Cash


def _body(row: RiskContract) -> bytes:
    return canonical_bytes(row.model_dump(mode="json"))


class BrokerPage(RiskContract):
    number: int = Field(ge=1)
    snapshot_id: Identity
    as_of_utc: UtcTime
    orders: tuple[BrokerOrder, ...] = ()
    fills: tuple[BrokerFill, ...] = ()
    positions: tuple[BrokerPosition, ...] = ()
    funds: BrokerFunds | None = None

    @field_validator("orders", "fills", "positions")
    @classmethod
    def _canonical_rows[R: RiskContract](cls, rows: tuple[R, ...]) -> tuple[R, ...]:
        return tuple(sorted(rows, key=_body))


class BrokerSnapshot(RiskContract):
    """Header and pages for a full account snapshot including complete order/fill history."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    account_id: Identity
    stream_id: Identity
    snapshot_id: Identity
    sequence: int = Field(ge=1)
    history_from_utc: UtcTime
    as_of_utc: UtcTime
    observed_at_utc: UtcTime
    page_count: int = Field(ge=1, le=250)
    order_count: int = Field(ge=0)
    fill_count: int = Field(ge=0)
    position_count: int = Field(ge=0)
    pages: tuple[BrokerPage, ...] = Field(max_length=250)

    @field_validator("pages")
    @classmethod
    def _canonical_pages(cls, pages: tuple[BrokerPage, ...]) -> tuple[BrokerPage, ...]:
        return tuple(sorted(pages, key=lambda page: (page.number, _body(page))))

    @property
    def snapshot_sha256(self) -> str:
        return digest(self.model_dump(mode="json"))


@dataclass
class BrokerTimeline:
    """Retain the source clocks and original identity of observed account snapshots."""

    latest: BrokerSnapshot | None = None
    identities: dict[str, str] = field(default_factory=dict)

    def conflicts(self, snapshot: BrokerSnapshot) -> bool:
        latest = self.latest
        known = self.identities.get(snapshot.snapshot_id)
        return (known is not None and known != snapshot.snapshot_sha256) or (
            latest is not None
            and (
                snapshot.sequence < latest.sequence
                or snapshot.observed_at_utc < latest.observed_at_utc
                or snapshot.as_of_utc < latest.as_of_utc
                or (snapshot.sequence == latest.sequence and snapshot != latest)
            )
        )

    def record(self, snapshot: BrokerSnapshot) -> None:
        self.identities[snapshot.snapshot_id] = snapshot.snapshot_sha256
        self.latest = snapshot


class ReconciliationStatus(StrEnum):
    VERIFIED = "verified"
    TIMING_DIFFERENCE = "timing_difference"
    UNRESOLVED = "unresolved"


class ReconciliationFinding(RiskContract):
    status: ReconciliationStatus
    code: str
    identity: str


class ReconciliationReport(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    snapshot_id: Identity
    snapshot_sha256: str
    snapshot_sequence: int
    snapshot_at_utc: UtcTime
    checked_at_utc: UtcTime
    local_at_utc: UtcTime
    status: ReconciliationStatus
    matched_orders: int
    matched_fills: int
    duplicate_notifications: int
    missed_fill_ids: tuple[str, ...]
    findings: tuple[ReconciliationFinding, ...]

    @property
    def fingerprint_sha256(self) -> str:
        return digest(self.model_dump(mode="json"))


@dataclass(frozen=True)
class LocalBrokerEvidence:
    execution: ExecutionReport
    equity: PortfolioEquitySnapshot
    positions: tuple[PositionState, ...]
    opened_at: datetime
    at: datetime
    submitted: dict[str, datetime]
    order_links: dict[str, str]
    fill_links: dict[str, str]


@dataclass(frozen=True)
class BrokerComparison:
    report: ReconciliationReport
    # Only structurally complete evidence may be used in a recovery trial.
    usable: bool
    order_links: dict[str, str]
    fill_links: dict[str, str]


def _funds(equity: PortfolioEquitySnapshot) -> BrokerFunds:
    return BrokerFunds(
        cash=equity.cash_balance,
        reserved=equity.reserved_cash,
        unsettled=equity.unsettled_cash,
        available=equity.available_cash,
        transaction_charges=equity.cumulative_transaction_costs,
    )


def broker_order(order: SimulatedOrder, venue_id: str) -> BrokerOrder:
    """Map local terms to the canonical broker contract in the synthetic adapter."""
    return BrokerOrder(
        order_id=venue_id,
        client_order_id=order.order_id,
        intent_id=order.intent_id,
        instrument_id=order.instrument_id,
        side=order.side,
        product_type=order.product_type,
        order_type=order.order_type,
        time_in_force=order.time_in_force,
        quantity=order.requested_quantity,
        filled_quantity=order.filled_quantity,
        limit_price=order.limit_price,
        stop_price=order.stop_price,
        status=order.status,
        updated_at_utc=order.updated_at_utc,
    )


def _recoverable_linked_fill(
    fill: BrokerFill,
    order: SimulatedOrder,
    local: LocalBrokerEvidence,
    snapshot: BrokerSnapshot,
) -> bool:
    submitted = local.submitted.get(order.order_id)
    return (
        order.accepted_at_utc is not None
        and order.accepted_at_utc <= fill.executed_at_utc
        and local.at <= fill.executed_at_utc <= snapshot.as_of_utc
        and local.at < snapshot.as_of_utc
        and (
            fill.side != OrderSide.BUY
            or (submitted is not None and submitted <= fill.executed_at_utc)
        )
    )


def compare_broker_snapshot(
    binding: BrokerBinding,
    snapshot: BrokerSnapshot,
    local: LocalBrokerEvidence,
    *,
    checked_at: datetime,
) -> BrokerComparison:
    """Reconcile full order and fill history plus inventory and cash at a common cutoff."""
    issues: set[tuple[ReconciliationStatus, str, str]] = set()
    unresolved = ReconciliationStatus.UNRESOLVED
    timing = ReconciliationStatus.TIMING_DIFFERENCE

    def issue(code: str, key: str = "snapshot", status: ReconciliationStatus = unresolved) -> None:
        issues.add((status, code, key))

    if (snapshot.account_id, snapshot.stream_id) != (binding.account_id, binding.stream_id):
        issue("account_or_stream_mismatch")
    if not snapshot.history_from_utc == local.opened_at <= snapshot.as_of_utc:
        issue("incomplete_history")
    if not snapshot.as_of_utc <= snapshot.observed_at_utc <= checked_at:
        issue("invalid_snapshot_clock")
    # Transport receipt or re-check time never renews the source valuation cutoff.
    if checked_at - snapshot.as_of_utc > timedelta(seconds=binding.max_age_seconds):
        issue("stale_snapshot")
    if [page.number for page in snapshot.pages] != list(range(1, snapshot.page_count + 1)):
        issue("missing_or_duplicate_pages")
    if any(
        (page.snapshot_id, page.as_of_utc) != (snapshot.snapshot_id, snapshot.as_of_utc)
        for page in snapshot.pages
    ):
        issue("mixed_snapshot_pages")

    orders: dict[str, BrokerOrder] = {}
    fills: dict[str, BrokerFill] = {}
    positions: dict[str, BrokerPosition] = {}
    funds = [p.funds for p in snapshot.pages if p.funds is not None]
    duplicate_notifications = 0
    for page in snapshot.pages:
        for order in page.orders:
            if order.order_id in orders:
                issue("duplicate_broker_order", order.order_id)
            orders[order.order_id] = order
        for fill in page.fills:
            if fill.fill_id in fills:
                if fills[fill.fill_id] == fill:
                    duplicate_notifications += 1
                else:
                    issue("conflicting_fill_notification", fill.fill_id)
            fills[fill.fill_id] = fill
        for position in page.positions:
            if position.instrument_id in positions:
                issue("duplicate_broker_position", position.instrument_id)
            positions[position.instrument_id] = position
    if (len(orders), len(fills), len(positions)) != (
        snapshot.order_count,
        snapshot.fill_count,
        snapshot.position_count,
    ):
        issue("snapshot_record_counts")
    if len(funds) != 1:
        issue("missing_or_duplicate_funds")
    elif funds[0].available != funds[0].cash - funds[0].reserved - funds[0].unsettled:
        issue("inconsistent_available_funds")
    if any(row.reserved_quantity > row.quantity for row in positions.values()):
        issue("inconsistent_position_reservations")

    broker_clients = {row.client_order_id: row for row in orders.values()}
    broker_local_fills = {row.local_fill_id: row for row in fills.values()}
    if len(broker_clients) != len(orders):
        issue("duplicate_client_order_link")
    if len(broker_local_fills) != len(fills):
        issue("duplicate_local_fill_link")
    totals: Counter[str] = Counter()
    inventory: Counter[str] = Counter()
    for fill in fills.values():
        linked_order = orders.get(fill.order_id)
        if (
            linked_order is None
            or (fill.instrument_id, fill.side) != (linked_order.instrument_id, linked_order.side)
            or not snapshot.history_from_utc <= fill.executed_at_utc <= linked_order.updated_at_utc
        ):
            issue("fill_without_consistent_order", fill.fill_id)
        totals[fill.order_id] += fill.quantity
        inventory[fill.instrument_id] += (
            fill.quantity if fill.side == OrderSide.BUY else -fill.quantity
        )
    for name in inventory.keys() | positions.keys():
        reported = positions[name].quantity if name in positions else 0
        if inventory[name] != reported:
            issue("position_disagrees_with_fill_history", name)
    for order_row in orders.values():
        if (
            not snapshot.history_from_utc <= order_row.updated_at_utc <= snapshot.as_of_utc
            or totals[order_row.order_id] != order_row.filled_quantity
            or order_row.filled_quantity > order_row.quantity
            or (order_row.status == OrderStatus.FILLED)
            != (order_row.filled_quantity == order_row.quantity)
            or (order_row.status == OrderStatus.PARTIALLY_FILLED and order_row.filled_quantity == 0)
            or (
                order_row.status
                in (
                    OrderStatus.CREATED,
                    OrderStatus.ACCEPTED,
                    OrderStatus.OPEN,
                    OrderStatus.TRIGGER_PENDING,
                    OrderStatus.REJECTED,
                )
                and order_row.filled_quantity
            )
        ):
            issue("inconsistent_order_execution", order_row.order_id)

    usable = not issues
    matched_orders = matched_fills = 0
    missed: list[str] = []
    order_links: dict[str, str] = {}
    fill_links: dict[str, str] = {}
    if usable:
        if snapshot.as_of_utc != local.at:
            issue("different_account_cutoffs", status=timing)
        local_orders = {
            order.order_id: order
            for order in local.execution.final_orders
            if order.accepted_at_utc is not None
        }
        for client, external_order in broker_clients.items():
            local_order = local_orders.get(client)
            if local_order is None:
                issue("unknown_broker_order", external_order.order_id)
                continue
            if (
                local.order_links.get(client, external_order.order_id) != external_order.order_id
                or external_order.terms()
                != broker_order(local_order, external_order.order_id).terms()
            ):
                issue("conflicting_order_evidence", client)
                continue
            order_links[client] = external_order.order_id
            if external_order.updated_at_utc < local_order.created_at_utc:
                issue("broker_order_precedes_local_intent", client)
            elif (local_order.filled_quantity, local_order.status) == (
                external_order.filled_quantity,
                external_order.status,
            ):
                matched_orders += 1
            else:
                issue(
                    "order_state_difference",
                    client,
                    timing
                    if max(local_order.updated_at_utc, external_order.updated_at_utc)
                    > min(local.at, snapshot.as_of_utc)
                    else unresolved,
                )
        for client, local_order in local_orders.items():
            if client not in broker_clients:
                sent = local.submitted.get(client, local_order.created_at_utc)
                age = checked_at - sent
                recent = (
                    timedelta(0) <= age <= timedelta(seconds=binding.acknowledgment_grace_seconds)
                )
                issue("missing_acknowledgment", client, timing if recent else unresolved)

        local_fills = {row.fill_id: row for row in local.execution.fills}
        recoverable = {
            identity
            for identity, fill in broker_local_fills.items()
            if identity not in local_fills
            and (client := orders[fill.order_id].client_order_id) in order_links
            and _recoverable_linked_fill(fill, local_orders[client], local, snapshot)
        }
        parent_entries = {
            protective_intent_id(identity): broker_local_fills[identity]
            for identity in recoverable
            if broker_local_fills[identity].side == OrderSide.BUY
        }
        for identity, external_fill in broker_local_fills.items():
            local_fill = local_fills.get(identity)
            if local_fill is None:
                order = orders[external_fill.order_id]
                parent = parent_entries.get(order.intent_id)
                if identity in recoverable:
                    missed.append(identity)
                    issue("missed_fill", identity, timing)
                elif (
                    parent is not None
                    and order.client_order_id not in local_orders
                    and order.side == OrderSide.SELL
                    and order.order_type == OrderType.STOP_MARKET
                    and order.instrument_id == parent.instrument_id
                    and order.product_type == orders[parent.order_id].product_type
                    and order.quantity <= parent.quantity
                    and parent.executed_at_utc < external_fill.executed_at_utc
                ):
                    # The trial must regenerate this exact stop and fill from the parent entry.
                    missed.append(identity)
                else:
                    issue(
                        "missed_fill_outside_recovery_scope"
                        if order.client_order_id in order_links
                        else "fill_for_unverified_local_order",
                        identity,
                    )
                    usable = False
            elif (
                order_links.get(local_fill.order_id) != external_fill.order_id
                or local.fill_links.get(identity, external_fill.fill_id) != external_fill.fill_id
                or (
                    local_fill.instrument_id,
                    local_fill.side,
                    local_fill.quantity,
                    local_fill.execution_price,
                    local_fill.fill_time_utc,
                )
                != (
                    external_fill.instrument_id,
                    external_fill.side,
                    external_fill.quantity,
                    external_fill.price,
                    external_fill.executed_at_utc,
                )
            ):
                issue("conflicting_fill_evidence", identity)
            else:
                matched_fills += 1
                fill_links[identity] = external_fill.fill_id
        for identity, local_fill in local_fills.items():
            if identity not in broker_local_fills:
                issue(
                    "broker_fill_missing",
                    identity,
                    timing if local_fill.fill_time_utc > snapshot.as_of_utc else unresolved,
                )

        local_positions = {
            row.instrument_id: (row.quantity, row.reserved_sell_quantity)
            for row in local.positions
            if row.quantity or row.reserved_sell_quantity
        }
        broker_positions = {
            row.instrument_id: (row.quantity, row.reserved_quantity)
            for row in positions.values()
            if row.quantity or row.reserved_quantity
        }
        for name in local_positions.keys() | broker_positions.keys():
            if local_positions.get(name) != broker_positions.get(name):
                issue("position_or_reservation_difference", name)
        expected_funds = _funds(local.equity)
        for field in ("cash", "reserved", "unsettled", "available", "transaction_charges"):
            if getattr(funds[0], field) != getattr(expected_funds, field):
                issue("balance_difference", field)

    status = (
        unresolved
        if any(row[0] == unresolved for row in issues)
        else timing
        if issues
        else ReconciliationStatus.VERIFIED
    )
    report = ReconciliationReport(
        snapshot_id=snapshot.snapshot_id,
        snapshot_sha256=snapshot.snapshot_sha256,
        snapshot_sequence=snapshot.sequence,
        snapshot_at_utc=snapshot.as_of_utc,
        checked_at_utc=checked_at,
        local_at_utc=local.at,
        status=status,
        matched_orders=matched_orders,
        matched_fills=matched_fills,
        duplicate_notifications=duplicate_notifications,
        missed_fill_ids=tuple(sorted(missed)),
        findings=tuple(
            ReconciliationFinding(status=level, code=code, identity=identity)
            for level, code, identity in sorted(issues)
        ),
    )
    return BrokerComparison(report, usable, order_links, fill_links)
