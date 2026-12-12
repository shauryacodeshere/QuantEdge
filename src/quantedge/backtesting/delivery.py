"""Delivery admission, recognition and persistent synthetic exit management."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from quantedge.backtesting.contracts import BacktestConfig, CorporateActionCoverage, ResearchRunMode
from quantedge.backtesting.exceptions import BacktestConfigError
from quantedge.backtesting.execution_sim import OhlcExecutionSimulator, SimulationExecutionPolicy
from quantedge.backtesting.managed_orders import ManagedOrders
from quantedge.backtesting.orders import FillRecord, OrderStatus
from quantedge.features import RegimeScope, regime_id
from quantedge.market_data import IST, AdjustmentStatus, AvailabilitySource, ExchangeCalendar
from quantedge.market_data.registry import InstrumentRegistry
from quantedge.portfolio import (
    AccountingPolicy,
    HoldingIntent,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    PositionSizingPolicy,
    ProductType,
    SaleProceedsAvailabilityMode,
    SettlementCalendar,
    SettlementVerificationStatus,
    SizingMethod,
    TimeInForce,
    UnsupportedCorporateActionError,
)
from quantedge.reference_data import CorporateActionLedger
from quantedge.strategies import CandleObservation, SignalDirection, TradingSignal
from quantedge.strategies.delivery import (
    ActiveDeliveryConfig,
    DeliveryConfig,
    DeliveryStrategy,
    DeliveryView,
)


def validate_delivery_replay[ConfigT: DeliveryConfig](
    strategy: DeliveryStrategy[ConfigT],
    config: BacktestConfig,
    execution: SimulationExecutionPolicy | None,
    accounting: AccountingPolicy | None,
    sizing: PositionSizingPolicy | None,
    settlement: SettlementCalendar | None,
    actions: CorporateActionLedger | None,
    coverage: CorporateActionCoverage | None,
    *,
    external_proposer: bool,
    seeded: bool,
) -> None:
    requested = strategy.config
    if (
        config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
        or config.adjustment_status != AdjustmentStatus.RAW
        or external_proposer
        or seeded
        or execution is None
        or execution.execution_timeframe.minutes is None
        or execution.execution_timeframe not in config.timeframes
        or not execution.require_verified_calendar
        or execution.allow_post_close_execution
        or not execution.enforce_sell_inventory_reservation
        or not execution.liquidity_policy.respect_lot_size
        or accounting is None
        or accounting.default_product_type != ProductType.DELIVERY
        or accounting.holding_intent != HoldingIntent.POSITIONAL_DELIVERY
        or accounting.settlement_policy.sale_proceeds_mode
        != SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED
        or accounting.settlement_policy.settlement_lag_trading_days < 1
    ):
        raise BacktestConfigError(
            "Delivery baselines require exploratory raw replay, an intraday execution clock, "
            "inventory/lot controls, DELIVERY accounting with restricted settlement, "
            "and no external proposer or seeded holdings."
        )
    if requested.universe_known_at_utc > config.start_time_utc or (
        not set(requested.instruments) <= set(config.instrument_ids)
    ):
        raise BacktestConfigError("The fixed delivery universe must be known by replay start.")
    if isinstance(requested, ActiveDeliveryConfig):
        features = config.features
        if (
            sizing is None
            or sizing.method != SizingMethod.STOP_DISTANCE_RISK
            or features is None
            or features.session_policy != "carry_adjacent_sessions"
            or not set(strategy.required_features) <= set(features.specs)
        ):
            raise BacktestConfigError("Use stop-risk sizing and register the daily carry features.")
        if (
            requested.benchmark_id is not None
            and requested.benchmark_id not in config.instrument_ids
        ):
            raise BacktestConfigError("The analytical benchmark must be included in replay.")
        if requested.benchmark_regime_id is not None and not any(
            regime_id(item) == requested.benchmark_regime_id
            and item.instrument_id == requested.benchmark_id
            and item.scope == RegimeScope.BENCHMARK
            and item.timeframe in strategy.required_timeframes
            for item in features.regimes
        ):
            raise BacktestConfigError("Register the named daily benchmark regime.")

    if not requested.instruments:
        return
    start, end = (t.astimezone(IST).date() for t in (config.start_time_utc, config.end_time_utc))
    if (
        actions is None
        or coverage is None
        or (
            (not coverage.is_verified and not coverage.contains_synthetic)
            or (
                coverage.contains_synthetic
                and config.run_mode != ResearchRunMode.SYNTHETIC_EXPLORATORY
            )
            or coverage.covered_from_date > start
            or coverage.covered_to_date < end
            or not set(requested.instruments) <= set(coverage.covered_instrument_ids)
        )
    ):
        raise BacktestConfigError(
            "The delivery universe requires explicit corporate-action coverage."
        )
    for record in actions.latest_records():
        if record.instrument_id in requested.instruments and (
            start <= record.ex_date <= end or start <= record.effective_date <= end
        ):
            raise UnsupportedCorporateActionError(
                f"Delivery replay does not support {record.action_type.value} on "
                f"{record.instrument_id!r} at {record.ex_date}."
            )
    if (
        accounting.settlement_policy.verification_status != SettlementVerificationStatus.VERIFIED
        and (
            accounting.settlement_policy.verification_status
            != SettlementVerificationStatus.SYNTHETIC_TEST
            or config.run_mode != ResearchRunMode.SYNTHETIC_EXPLORATORY
        )
    ):
        raise BacktestConfigError("Supply dated delivery settlement policy evidence.")
    if settlement is None or (
        settlement.verification_status != SettlementVerificationStatus.VERIFIED
        and not (
            settlement.verification_status == SettlementVerificationStatus.SYNTHETIC_TEST
            and config.run_mode == ResearchRunMode.SYNTHETIC_EXPLORATORY
        )
    ):
        raise BacktestConfigError("Supply explicit covered settlement calendar evidence.")
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        if not settlement.is_covered(day) or not accounting.settlement_policy.covers(day):
            raise BacktestConfigError(f"Missing dated delivery settlement evidence for {day}.")


@dataclass(slots=True)
class _DeliveryPosition:
    signal: TradingSignal
    entry_order_id: str
    reference: Decimal
    distance: Decimal | None
    entry_day: date | None = None
    since: datetime | None = None
    stop: Decimal | None = None


class DeliveryOrderManager(ManagedOrders):
    """Queues one IOC entry and maintains an inventory-backed working exit."""

    def __init__(
        self,
        simulator: OhlcExecutionSimulator,
        accountant: PortfolioAccountant,
        registry: InstrumentRegistry,
        calendar: ExchangeCalendar,
        maximum_days: int | None,
        universe: tuple[str, ...],
    ):
        super().__init__(
            simulator, accountant, registry, ProductType.DELIVERY, TimeInForce.GTC, "delivery"
        )
        self.calendar = calendar
        self.maximum = timedelta(days=maximum_days) if maximum_days is not None else None
        self.universe = frozenset(universe)
        self.plans: dict[str, _DeliveryPosition] = {}
        self.last_marks: dict[str, CandleObservation] = {}
        self._view = DeliveryView(None, None, None, None, frozenset())

    def prepare(self, now: datetime, observations: tuple[CandleObservation, ...]) -> None:
        day = now.astimezone(IST).date()
        coverage = self.calendar.describe_date_as_of(day, known_as_of_utc=now)
        entry = coverage.entry
        self._view = DeliveryView(None, None, None, None, frozenset())
        if (
            entry is not None
            and entry.availability_source == "OBSERVED"
            and entry.session is not None
        ):
            opening, closing = entry.session.bounds_utc(day)
            self._view = DeliveryView(day, opening, closing, self._prior_day(day, now), frozenset())

        for name, plan in self.plans.items():
            if plan.since is None:
                deadline = plan.signal.valid_until_utc
                if (
                    deadline is None
                    or now >= deadline
                    or (plan.entry_day is not None and day > plan.entry_day)
                ):
                    self._cancel(
                        tuple(o for o in self._active(name) if o.side == OrderSide.BUY),
                        now,
                        "DELIVERY_ENTRY_EXPIRED",
                    )
                elif plan.entry_day is None and any(
                    bar.instrument_id == name
                    and bar.volume is not None
                    and bar.volume > 0
                    and self.is_mark(bar, now)
                    and bar.bar_open_time_utc >= plan.signal.earliest_executable_time_utc
                    for bar in observations
                ):
                    plan.entry_day = day

        for bar in observations:
            if bar.instrument_id in self.universe and self.is_mark(bar, now):
                prior = self.last_marks.get(bar.instrument_id)
                if prior is None or bar.bar_close_time_utc > prior.bar_close_time_utc:
                    self.last_marks[bar.instrument_id] = bar

    def _prior_day(self, day: date, now: datetime) -> date | None:
        current = day - timedelta(days=1)
        while True:
            coverage = self.calendar.describe_date_as_of(current, known_as_of_utc=now)
            if coverage.entry is None or coverage.entry.availability_source != "OBSERVED":
                return None
            if coverage.is_trading_day:
                return current
            current -= timedelta(days=1)

    def is_mark(self, bar: CandleObservation, now: datetime) -> bool:
        return (
            self._view.session_date is not None
            and self._view.session_open is not None
            and self._view.session_close is not None
            and bar.timeframe == self.simulator.policy.execution_timeframe
            and bar.is_complete
            and bar.adjustment_status == AdjustmentStatus.RAW
            and bar.availability_source == AvailabilitySource.OBSERVED
            and bar.availability_time_utc == bar.effective_availability_time_utc
            and self._view.session_open
            <= bar.bar_open_time_utc
            < bar.bar_close_time_utc
            <= bar.event_time_utc
            <= bar.effective_availability_time_utc
            <= now
            and now <= self._view.session_close
        )

    def is_latest_mark(self, bar: CandleObservation) -> bool:
        return self.last_marks.get(bar.instrument_id) is bar

    def reconcile(
        self, fills: tuple[FillRecord, ...], now: datetime, executable: datetime
    ) -> DeliveryView:
        for fill in fills:
            if fill.side != OrderSide.BUY:
                continue
            plan = self.plans.get(fill.instrument_id)
            if plan is None or plan.entry_order_id != fill.order_id or plan.since is not None:
                raise BacktestConfigError("Unexpected delivery entry fill.")
            plan.since = fill.fill_time_utc
            if plan.distance is not None:
                plan.stop = self._stop_price(
                    fill.instrument_id, fill.execution_price - plan.distance, now
                )
        pending = set()
        working_entries = set()
        for name, plan in tuple(self.plans.items()):
            active = self._active(name)
            held = self.accountant.position_for(name)
            working_buy = any(order.side == OrderSide.BUY for order in active)
            if held == 0:
                if working_buy:
                    pending.add(name)
                    working_entries.add(name)
                else:
                    self._cancel(active, now, "DELIVERY_POSITION_FLAT")
                    del self.plans[name]
                continue
            if plan.since is None or working_buy:
                raise BacktestConfigError("Delivery holdings lack a completed IOC entry lifecycle.")
            if self._view.session_date is None:
                raise BacktestConfigError("Delivery holdings lack point-in-time session evidence.")
            if self.maximum is not None and now - plan.since >= self.maximum:
                self._liquidate(name, plan.signal, now, executable, "DELIVERY_MAX_HOLD")
                pending.add(name)
            elif any(
                order.order_type == OrderType.MARKET or order.stop_triggered for order in active
            ):
                pending.add(name)
            elif plan.stop is not None:
                self._install_stop(name, plan, held, now, executable)
        return DeliveryView(
            self._view.session_date,
            self._view.session_open,
            self._view.session_close,
            self._view.previous_session_date,
            frozenset(pending),
            frozenset(working_entries),
        )

    def _stop_price(self, name: str, proposed: Decimal, now: datetime) -> Decimal:
        tick = self.registry.get(name).specification_on(now.astimezone(IST).date()).tick_size
        price = (proposed / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
        if price <= 0:
            raise BacktestConfigError(
                "Cannot establish a positive delivery stop after recognition."
            )
        return price

    def _install_stop(
        self,
        name: str,
        plan: _DeliveryPosition,
        held: int,
        now: datetime,
        executable: datetime,
    ) -> None:
        active = self._active(name)
        if (
            len(active) == 1
            and active[0].order_type == OrderType.STOP_MARKET
            and active[0].stop_price == plan.stop
            and active[0].remaining_quantity == held
        ):
            return
        self._cancel(active, now, "DELIVERY_REPLACE_PROTECTION")
        self._require_admitted(
            self.simulator.submit_intent(
                self._exit_intent(
                    name, plan.signal, held, now, executable, OrderType.STOP_MARKET, plan.stop
                ),
                registry=self.registry,
                as_of_utc=now,
            )
        )

    def submit(self, signals: tuple[TradingSignal, ...], now: datetime) -> None:
        for signal in signals:
            leg = signal.legs[0]
            name = leg.instrument_id
            plan = self.plans.get(name)
            held = self.accountant.position_for(name)
            if leg.direction == SignalDirection.LONG and plan is None and held == 0:
                self._enter(signal, name, now)
            elif leg.direction == SignalDirection.EXIT and held > 0:
                self._liquidate(
                    name, signal, now, signal.earliest_executable_time_utc, "DELIVERY_SIGNAL_EXIT"
                )
            elif leg.direction == SignalDirection.FLAT and plan is not None:
                if held == 0 and signal.metadata.get("reason") == "rank_cancel_pending_entry":
                    self._cancel(self._active(name), now, "DELIVERY_RANK_CANCEL_ENTRY")
                elif held > 0:
                    self._trail(signal, name, plan, held, now)

    def _trail(
        self,
        signal: TradingSignal,
        name: str,
        plan: _DeliveryPosition,
        held: int,
        now: datetime,
    ) -> None:
        if (
            plan.stop is None
            or "trailing_stop" not in signal.metadata
            or any(
                order.stop_triggered or order.order_type == OrderType.MARKET
                for order in self._active(name)
            )
        ):
            return
        proposed = Decimal(str(signal.metadata["trailing_stop"]))
        # A sub-tick candidate cannot tighten an already-positive stop.
        if proposed <= plan.stop:
            return
        tightened = self._stop_price(name, proposed, now)
        if tightened > plan.stop:
            plan.stop = tightened
            self._install_stop(name, plan, held, now, signal.earliest_executable_time_utc)

    def _enter(self, signal: TradingSignal, name: str, now: datetime) -> None:
        reference = Decimal(str(signal.metadata["reference_price"]))
        tick = self.registry.get(name).specification_on(now.astimezone(IST).date()).tick_size
        raw_distance = signal.metadata.get("stop_distance")
        distance = (
            (Decimal(str(raw_distance)) / tick).to_integral_value(rounding=ROUND_CEILING) * tick
            if raw_distance is not None
            else None
        )
        budget = signal.metadata.get("cash_budget")
        pending = sum(
            (
                other.reference * order.remaining_quantity
                for instrument, other in self.plans.items()
                for order in self._active(instrument)
                if order.side == OrderSide.BUY
            ),
            Decimal("0"),
        )
        intent = self.accountant.propose_order_intent(
            intent_id=f"int_delivery_{signal.signal_id}",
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
            product_type=ProductType.DELIVERY,
            stop_distance=distance,
            pending_buy_notional=pending,
            entry_cash_budget=Decimal(str(budget)) if budget is not None else None,
        )
        if intent is None:
            return
        (order,) = self.simulator.submit_intent(
            intent,
            registry=self.registry,
            as_of_utc=now,
            reference_prices={name: reference},
        )
        if order.status != OrderStatus.REJECTED:
            if self.simulator.protection_audit is not None and distance is not None:
                self.simulator.protection_audit.track_entry(order, distance)
            self.plans[name] = _DeliveryPosition(signal, order.order_id, reference, distance)

    def finalize(self, end: datetime, decision: datetime, max_age: int) -> None:
        terminal_day = end.astimezone(IST).date()
        coverage = self.calendar.describe_date_as_of(terminal_day, known_as_of_utc=end)
        close = (
            coverage.entry.session.bounds_utc(terminal_day)[1]
            if (
                coverage.entry is not None
                and coverage.entry.availability_source == "OBSERVED"
                and coverage.entry.session is not None
            )
            else None
        )
        for name in self.plans:
            if self.accountant.position_for(name):
                mark = self.last_marks.get(name)
                if (
                    mark is None
                    or name in self.accountant.latest_equity_snapshot.stale_instrument_ids
                    or close is None
                    or mark.bar_close_time_utc != close
                    or not timedelta(0) <= end - close <= timedelta(seconds=max_age)
                ):
                    raise BacktestConfigError(
                        f"Missing observed terminal session close for {name!r}."
                    )
            self._cancel(self._active(name), decision, "DELIVERY_REPLAY_ENDED")
