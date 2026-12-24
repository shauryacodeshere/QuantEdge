"""Read-only synthetic adapter for fixture order, fill and account observations."""

from datetime import datetime

from quantedge.backtesting.broker_reconciliation import (
    BrokerBinding,
    BrokerFill,
    BrokerPage,
    BrokerPosition,
    BrokerSnapshot,
    _funds,
    broker_order,
)
from quantedge.backtesting.execution_recovery import RecoveredExecution
from quantedge.backtesting.fingerprints import digest


class SyntheticBrokerAdapter:
    """Expose an independently executed synthetic account through broker-shaped evidence."""

    def __init__(self, binding: BrokerBinding, opened_at: datetime) -> None:
        self._binding = binding
        self._opened_at = opened_at

    def capture(
        self,
        state: RecoveredExecution,
        *,
        sequence: int,
        observed_at: datetime,
        page_size: int = 25,
    ) -> BrokerSnapshot:
        if page_size < 1:
            raise ValueError("Synthetic page size must be positive.")
        binding = self._binding
        as_of = state.equity.snapshot_time_utc
        snapshot_id = digest([binding.account_id, binding.stream_id, sequence, as_of.isoformat()])
        orders = tuple(
            broker_order(row, "sim-order-" + row.order_id)
            for row in state.execution.final_orders
            if row.accepted_at_utc is not None
        )
        fills = tuple(
            BrokerFill(
                fill_id="sim-fill-" + row.fill_id,
                order_id="sim-order-" + row.order_id,
                local_fill_id=row.fill_id,
                instrument_id=row.instrument_id,
                side=row.side,
                quantity=row.quantity,
                price=row.execution_price,
                executed_at_utc=row.fill_time_utc,
            )
            for row in state.execution.fills
        )
        positions = tuple(
            BrokerPosition(
                instrument_id=row.instrument_id,
                quantity=row.quantity,
                reserved_quantity=row.reserved_sell_quantity,
            )
            for row in state.positions
            if row.quantity or row.reserved_sell_quantity
        )
        size = max(1, len(orders), len(fills), len(positions))
        pages = tuple(
            BrokerPage(
                number=1 + offset // page_size,
                snapshot_id=snapshot_id,
                as_of_utc=as_of,
                orders=orders[offset : offset + page_size],
                fills=fills[offset : offset + page_size],
                positions=positions[offset : offset + page_size],
                funds=_funds(state.equity) if offset == 0 else None,
            )
            for offset in range(0, size, page_size)
        )
        return BrokerSnapshot(
            account_id=binding.account_id,
            stream_id=binding.stream_id,
            snapshot_id=snapshot_id,
            sequence=sequence,
            history_from_utc=self._opened_at,
            as_of_utc=as_of,
            observed_at_utc=observed_at,
            page_count=len(pages),
            order_count=len(orders),
            fill_count=len(fills),
            position_count=len(positions),
            pages=pages,
        )
