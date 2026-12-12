"""Replay adapter for fill-aware intraday strategy protection and admission."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from quantedge.backtesting.contracts import BacktestConfig, ResearchRunMode
from quantedge.backtesting.exceptions import BacktestConfigError
from quantedge.backtesting.execution_sim import (
    AmbiguousIntrabarPolicy,
    OhlcExecutionSimulator,
    SimulationExecutionPolicy,
)
from quantedge.backtesting.managed_orders import ManagedOrders
from quantedge.backtesting.orders import FillRecord, OrderStatus, SimulatedOrder
from quantedge.features import RegimeScope, regime_id
from quantedge.market_data import IST, AdjustmentStatus, ExchangeCalendar, InstrumentRegistry
from quantedge.portfolio import (
    AccountingPolicy,
    IntradayEodPolicy,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    PositionSizingPolicy,
    ProductType,
    SizingMethod,
    TimeInForce,
)
from quantedge.strategies import SignalDirection, TradingSignal
from quantedge.strategies.intraday import (
    IntradayConfig,
    IntradaySession,
    IntradayStrategy,
    IntradayView,
)


def validate_intraday_replay[ConfigT: IntradayConfig](
    strategy: IntradayStrategy[ConfigT],
    config: BacktestConfig,
    execution: SimulationExecutionPolicy | None,
    accounting: AccountingPolicy | None,
    sizing: PositionSizingPolicy | None,
    *,
    external_proposer: bool,
    seeded: bool,
) -> None:
    if (
        config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
        or config.adjustment_status != AdjustmentStatus.RAW
        or external_proposer
        or seeded
        or execution is None
        or execution.execution_timeframe != strategy.config.timeframe
        or not execution.liquidity_policy.respect_lot_size
        or not execution.enforce_sell_inventory_reservation
        or not execution.require_verified_calendar
        or execution.allow_post_close_execution
        or execution.allow_limit_touch_fill
        or execution.ambiguity_policy == AmbiguousIntrabarPolicy.OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC
        or accounting is None
        or accounting.default_product_type != ProductType.INTRADAY
        or accounting.intraday_eod_policy != IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR
        or sizing is None
        or sizing.method != SizingMethod.STOP_DISTANCE_RISK
    ):
        raise BacktestConfigError(
            "Baseline intraday strategies require exploratory raw-price replay with matching "
            "execution timeframe, inventory reservation, conservative execution, INTRADAY "
            "accounting with forced square-off, STOP_DISTANCE_RISK sizing and zero seeded "
            "holdings. External order proposers are unsupported."
        )
    registered = config.features.specs if config.features else ()
    if any(spec not in registered for spec in strategy.required_features):
        raise BacktestConfigError("Configure the strategy's registered native feature specs.")
    if strategy.config.regime_id is not None and (
        config.features is None
        or not any(
            regime_id(spec) == strategy.config.regime_id
            and spec.scope == RegimeScope.INSTRUMENT
            and spec.timeframe == strategy.config.timeframe
            and (spec.instrument_id is None or config.instrument_ids == (spec.instrument_id,))
            for spec in config.features.regimes
        )
    ):
        raise BacktestConfigError("The regime filter requires a matching instrument-scope regime.")


@dataclass(slots=True)
class _Trade:
    signal: TradingSignal
    entry: SimulatedOrder
    distance: Decimal
    target: Decimal | None
    since: datetime | None = None
    fill_price: Decimal | None = None


class IntradayOrderManager(ManagedOrders):
    """One working entry or recognized position per instrument, with exclusive exits."""

    def __init__(
        self,
        simulator: OhlcExecutionSimulator,
        accountant: PortfolioAccountant,
        registry: InstrumentRegistry,
        calendar: ExchangeCalendar,
        entry_minutes: int,
        max_hold_minutes: int | None = None,
    ):
        super().__init__(
            simulator, accountant, registry, ProductType.INTRADAY, TimeInForce.DAY, "intraday"
        )
        self.calendar = calendar
        self.entry_minutes = entry_minutes
        self.max_hold = timedelta(minutes=max_hold_minutes) if max_hold_minutes else None
        self.trades: dict[str, _Trade] = {}
        self.session: IntradaySession | None = None

    def prepare(self, now: datetime) -> IntradaySession | None:
        day = now.astimezone(IST).date()
        coverage = self.calendar.describe_date_as_of(day, known_as_of_utc=now)
        entry = coverage.entry
        self.session = None
        if (
            entry is not None
            and entry.session is not None
            and coverage.is_trading_day
            and (entry.availability_source == "OBSERVED")
        ):
            opening, closing = entry.session.bounds_utc(day)
            cutoff = closing - timedelta(
                minutes=self.accountant.policy.intraday_square_off_lead_minutes
            )
            self.session = IntradaySession(
                opening,
                closing,
                min(opening + timedelta(minutes=self.entry_minutes), cutoff),
                cutoff,
                entry.session.segment_bounds_utc(day),
            )

        for name, plan in self.trades.items():
            deadline = plan.signal.valid_until_utc
            if (
                self.session is None
                or now >= self.session.entry_deadline
                or deadline is None
                or now >= deadline
            ):
                buys = tuple(o for o in self._active(name) if o.side == OrderSide.BUY)
                self._cancel(buys, now, "INTRADAY_ENTRY_CUTOFF")
        return self.session

    def finalize(self, now: datetime) -> None:
        for name in self.trades:
            self._cancel(
                tuple(o for o in self._active(name) if o.side == OrderSide.BUY),
                now,
                "INTRADAY_REPLAY_ENDED",
            )

    def reconcile(
        self, fills: tuple[FillRecord, ...], now: datetime, executable: datetime
    ) -> IntradayView:
        for fill in fills:
            if fill.side == OrderSide.BUY:
                plan = self.trades.get(fill.instrument_id)
                if plan is None or plan.entry.order_id != fill.order_id or plan.since is not None:
                    raise BacktestConfigError("Unexpected intraday entry fill.")
                plan.since = fill.fill_time_utc
                plan.fill_price = fill.execution_price
        pending = set()
        held_since = {}
        for name, plan in tuple(self.trades.items()):
            active = self._active(name)
            held = self.accountant.position_for(name)
            if held == 0:
                if any(o.side == OrderSide.BUY for o in active):
                    pending.add(name)
                else:
                    self._cancel(active, now, "INTRADAY_POSITION_FLAT")
                    del self.trades[name]
                continue
            if plan.since is None or plan.fill_price is None:
                raise BacktestConfigError("Holdings lack a recognized intraday entry fill.")
            if any(o.side == OrderSide.BUY for o in active):
                raise BacktestConfigError("An IOC entry remains active after a recognized fill.")
            held_since[name] = plan.since
            if self.session is None:
                raise BacktestConfigError(
                    "A held intraday position lacks observed session evidence."
                )
            if now >= self.session.liquidation_cutoff:
                pending.add(name)
                continue
            if self.max_hold is not None and now - plan.since >= self.max_hold:
                self._liquidate(name, plan.signal, now, executable, "INTRADAY_MAX_HOLD")
                pending.add(name)
            elif self._protect(name, plan, active, held, now, executable):
                pending.add(name)
        return IntradayView(self.session, frozenset(pending), held_since)

    def _protect(
        self,
        name: str,
        plan: _Trade,
        active: tuple[SimulatedOrder, ...],
        held: int,
        now: datetime,
        executable: datetime,
    ) -> bool:
        if any(o.order_type == OrderType.MARKET for o in active):
            return True
        triggered = next((o for o in active if o.stop_triggered), None)
        if triggered is not None:
            if triggered.remaining_quantity != held:
                self._liquidate(name, plan.signal, now, executable, "RESIDUAL_AFTER_TRIGGER")
            else:
                self._cancel(
                    tuple(o for o in active if o.order_id != triggered.order_id),
                    now,
                    "INTRADAY_STOP_TRIGGERED",
                )
            return True
        if plan.fill_price is None:
            raise BacktestConfigError("Cannot protect an intraday entry without a fill price.")
        instrument = self.registry.get(name)
        tick = instrument.specification_on(now.astimezone(IST).date()).tick_size
        stop = ((plan.fill_price - plan.distance) / tick).to_integral_value(
            rounding=ROUND_FLOOR
        ) * tick
        if stop <= 0 or stop >= plan.fill_price:
            raise BacktestConfigError("Cannot install a valid tick-aligned protective stop.")
        target = (
            (plan.target / tick).to_integral_value(rounding=ROUND_CEILING) * tick
            if plan.target is not None
            else None
        )
        if target is not None and target <= plan.fill_price:
            self._liquidate(name, plan.signal, now, executable, "TARGET_ALREADY_CROSSED_AT_ENTRY")
            return True
        expected = {OrderType.STOP_MARKET: stop}
        if target is not None:
            expected[OrderType.LIMIT] = target
        if (
            len(active) == len(expected)
            and all(
                o.remaining_quantity == held
                and o.order_type in expected
                and (o.stop_price or o.limit_price) == expected[o.order_type]
                for o in active
            )
            and {o.order_type for o in active} == expected.keys()
        ):
            return False
        self._cancel(active, now, "RESIZE_INTRADAY_PROTECTION")
        stop_intent = self._exit_intent(
            name, plan.signal, held, now, executable, OrderType.STOP_MARKET, stop
        )
        if target is None:
            orders = self.simulator.submit_intent(
                stop_intent, registry=self.registry, as_of_utc=now
            )
        else:
            orders = self.simulator.submit_protective_exit_pair(
                stop_intent=stop_intent,
                target_intent=self._exit_intent(
                    name, plan.signal, held, now, executable, OrderType.LIMIT, target
                ),
                registry=self.registry,
                as_of_utc=now,
            )
        self._require_admitted(orders)
        return False

    def submit(
        self, signals: tuple[TradingSignal, ...], now: datetime, prices: Mapping[str, Decimal]
    ) -> None:
        for signal in signals:
            leg = signal.legs[0]
            name = leg.instrument_id
            if leg.direction == SignalDirection.EXIT:
                self._liquidate(
                    name, signal, now, signal.earliest_executable_time_utc, "STRATEGY_EXIT"
                )
            elif (
                leg.direction == SignalDirection.LONG
                and name not in self.trades
                and not self._active(name)
            ):
                self._enter(signal, name, now, prices)

    def _enter(
        self, signal: TradingSignal, name: str, now: datetime, prices: Mapping[str, Decimal]
    ) -> None:
        if self.session is None or signal.valid_until_utc != self.session.entry_deadline:
            return
        if signal.earliest_executable_time_utc >= self.session.entry_deadline:
            return
        reference = Decimal(str(signal.metadata["reference_price"]))
        if reference != prices.get(name):
            return
        spec = self.registry.get(name).specification_on(now.astimezone(IST).date())
        tick = spec.tick_size
        distance = (Decimal(str(signal.metadata["stop_distance"])) / tick).to_integral_value(
            rounding=ROUND_CEILING
        ) * tick
        pending = sum(
            (
                Decimal(str(plan.signal.metadata["reference_price"])) * order.remaining_quantity
                for instrument, plan in self.trades.items()
                for order in self._active(instrument)
                if order.side == OrderSide.BUY
            ),
            Decimal("0"),
        )
        intent = self.accountant.propose_order_intent(
            intent_id=f"int_intraday_{signal.signal_id}",
            signal_id=signal.signal_id,
            strategy_id=signal.strategy_id,
            instrument_id=name,
            side=OrderSide.BUY,
            reference_price=reference,
            event_time_utc=signal.event_time_utc,
            processing_time_utc=now,
            earliest_executable_time_utc=signal.earliest_executable_time_utc,
            registry=self.registry,
            time_in_force=TimeInForce.IOC,
            product_type=ProductType.INTRADAY,
            stop_distance=distance,
            pending_buy_notional=pending,
        )
        if intent is None:
            return
        (entry,) = self.simulator.submit_intent(
            intent,
            registry=self.registry,
            as_of_utc=now,
            reference_prices=prices,
        )
        if entry.status != OrderStatus.REJECTED:
            if self.simulator.protection_audit is not None:
                self.simulator.protection_audit.track_entry(entry, distance)
            target = signal.metadata.get("target_price")
            self.trades[name] = _Trade(
                signal, entry, distance, Decimal(str(target)) if target is not None else None
            )
