"""Shared inventory-owned order lifecycle helpers for research replay."""

from datetime import datetime
from decimal import Decimal

from quantedge.backtesting.exceptions import BacktestConfigError
from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.orders import OrderStatus, SimulatedOrder
from quantedge.core import ExecutionMode
from quantedge.market_data import InstrumentRegistry
from quantedge.portfolio import (
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    ProductType,
    TimeInForce,
)
from quantedge.strategies import TradingSignal


class ManagedOrders:
    def __init__(
        self,
        simulator: OhlcExecutionSimulator,
        accountant: PortfolioAccountant,
        registry: InstrumentRegistry,
        product: ProductType,
        exit_tif: TimeInForce,
        namespace: str,
    ):
        self.simulator = simulator
        self.accountant = accountant
        self.registry = registry
        self.product = product
        self.exit_tif = exit_tif
        self.namespace = namespace
        self._serial = 0

    def _active(self, name: str) -> tuple[SimulatedOrder, ...]:
        return self.simulator.active_orders_snapshot(name)

    def _cancel(self, orders: tuple[SimulatedOrder, ...], now: datetime, reason: str) -> None:
        for order in orders:
            self.simulator.cancel_order(order.order_id, at_utc=now, reason=reason)

    def _require_admitted(self, orders: tuple[SimulatedOrder, ...]) -> None:
        rejected = next((order for order in orders if order.status == OrderStatus.REJECTED), None)
        if not orders or rejected:
            reason = rejected.rejection_reason if rejected else "no order admitted"
            raise BacktestConfigError(
                f"{self.namespace.capitalize()} exit admission failed: {reason}."
            )

    def _exit_intent(
        self,
        name: str,
        signal: TradingSignal,
        quantity: int,
        now: datetime,
        executable: datetime,
        kind: OrderType,
        price: Decimal | None = None,
    ) -> OrderIntent:
        self._serial += 1
        intent_id = f"int_{self.namespace}_exit_{self._serial:08d}"
        return OrderIntent(
            schema_version="1.1.0" if self.exit_tif == TimeInForce.GTC else "1.0.0",
            intent_id=intent_id,
            idempotency_key=f"idem_{intent_id}",
            signal_id=signal.signal_id,
            strategy_id=signal.strategy_id,
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=now,
            processing_time_utc=now,
            earliest_executable_time_utc=executable,
            product_type=self.product,
            legs=(
                OrderIntentLeg(
                    instrument_id=name,
                    side=OrderSide.SELL,
                    quantity=quantity,
                    order_type=kind,
                    time_in_force=self.exit_tif,
                    stop_price=price if kind == OrderType.STOP_MARKET else None,
                    limit_price=price if kind == OrderType.LIMIT else None,
                ),
            ),
            estimated_notional=(price or Decimal("0")) * quantity,
            estimated_margin_required=Decimal("0"),
        )

    def _liquidate(
        self,
        name: str,
        signal: TradingSignal,
        now: datetime,
        executable: datetime,
        reason: str,
    ) -> None:
        active = self._active(name)
        if any(o.order_type == OrderType.MARKET and o.side == OrderSide.SELL for o in active):
            return
        self._cancel(active, now, reason)
        held = self.accountant.position_for(name)
        if held > 0:
            self._require_admitted(
                self.simulator.submit_intent(
                    self._exit_intent(name, signal, held, now, executable, OrderType.MARKET),
                    registry=self.registry,
                    as_of_utc=now,
                )
            )
