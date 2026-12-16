"""Conservative causal OHLC-based execution simulator for cash equities."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, DecimalException
from enum import StrEnum
from functools import partial, wraps
from threading import RLock
from typing import Concatenate, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.backtesting.liquidity import (
    BarLiquidityAllocator,
    LiquidityPolicy,
    compute_bar_share_budget,
)
from quantedge.backtesting.orders import (
    TERMINAL_ORDER_STATUSES,
    ExecutionDiagnostics,
    ExecutionProfile,
    ExecutionReport,
    FillRecord,
    OrderAuditEvent,
    OrderExecutionError,
    OrderStateMachine,
    OrderStatus,
    ProtectionFailureEvidence,
    SimulatedOrder,
    compute_deterministic_fill_id,
    compute_deterministic_order_id,
)
from quantedge.backtesting.protection import ProtectionAudit, _microseconds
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
    Instrument,
    InstrumentNotFoundError,
    InstrumentRegistry,
    InstrumentTradingStatus,
    InstrumentType,
    SessionClassification,
    SessionType,
    Timeframe,
)
from quantedge.portfolio import (
    AcquisitionLot,
    ExecutionAtomicity,
    MarketValuationQuote,
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    PortfolioError,
    ProductType,
    TimeInForce,
)
from quantedge.portfolio.contracts import PortfolioEquitySnapshot, round_inr
from quantedge.risk import (
    AccountState,
    AllocationEvidence,
    BuyReservation,
    CheckStatus,
    ConcentrationEvidence,
    DecisionStatus,
    ExposureState,
    InstrumentEvidence,
    LossAdmission,
    LossControlError,
    LossMonitor,
    LossState,
    MarketEvidence,
    PendingBuyRisk,
    PositionRiskEvidence,
    Reason,
    RiskCheck,
    RiskContext,
    RiskDecision,
    RiskPolicy,
    StrategyHolding,
    StrategyPendingBuy,
    TradeProposal,
    WorkingOrder,
    evaluate_pretrade,
    fingerprint,
)
from quantedge.risk.loss import valuation_fingerprint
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


@dataclass(frozen=True, slots=True)
class _GovernedEntry:
    approval: RiskDecision
    market: MarketEvidence
    loss_sha256: str
    economics: tuple[object, ...]
    bound: Decimal
    stop: Decimal
    reservation: Decimal
    proposal: TradeProposal
    instrument: InstrumentEvidence
    concentration: ConcentrationEvidence | None
    position_risk: tuple[PositionRiskEvidence, ...]


@dataclass(frozen=True, slots=True)
class _MatchingEvidence:
    initial_state: tuple[object, ...]
    current_state: tuple[object, ...]
    marks: Mapping[str, MarketEvidence]


@dataclass(slots=True)
class _ProtectionFailure:
    fill: FillRecord
    strategy_id: str
    intended_stop: Decimal
    reason: str
    held_at_failure: int
    protected_at_failure: int
    halt_state_sha256: str | None = None
    halt_retry_attempted: bool = False
    recovery_attempted_at: datetime | None = None
    recovery_order_id: str | None = None
    recovery_reason: str | None = None
    recovery_failed: bool = False
    resolved_at: datetime | None = None

    @property
    def at(self) -> datetime:
        return self.fill.visible_to_strategy_at_utc


def _instrument_as_known(instrument: Instrument, at: datetime) -> Instrument:
    return instrument.model_copy(
        update={
            "lifecycle_events": tuple(
                event
                for event in instrument.lifecycle_events
                if event.availability_time_utc is not None and event.availability_time_utc <= at
            )
        }
    )


def _governed_instrument_tradable(instrument: Instrument, at: datetime) -> bool:
    day = at.astimezone(IST).date()
    if instrument.trading_status_on(day, known_as_of_utc=at) != InstrumentTradingStatus.ACTIVE:
        return False
    try:
        return instrument.specification_on(day, known_as_of_utc=at).is_tradable
    except InstrumentNotFoundError:
        return False


def _serialized[**P, R](
    method: Callable[Concatenate[OhlcExecutionSimulator, P], R],
) -> Callable[Concatenate[OhlcExecutionSimulator, P], R]:
    @wraps(method)
    def locked(self: OhlcExecutionSimulator, /, *args: P.args, **kwargs: P.kwargs) -> R:
        with self._mutation_lock:
            return method(self, *args, **kwargs)

    return locked


class OhlcExecutionSimulator:
    """Deterministic, causal OHLC simulator enforcing order lifecycle & ambiguity controls."""

    def __init__(
        self,
        *,
        policy: SimulationExecutionPolicy | None = None,
        accountant: PortfolioAccountant | None = None,
        allow_delivery_carry: bool = False,
        audit_protection: bool = False,
        loss_monitor: LossMonitor | None = None,
        governed_policy: RiskPolicy | None = None,
        _commit_fault_hook: Callable[[str], None] | None = None,
    ) -> None:
        self._policy = policy or SimulationExecutionPolicy()
        self._accountant = accountant
        if loss_monitor is not None and (
            accountant is None or loss_monitor.portfolio_id != accountant.policy.portfolio_id
        ):
            raise OrderExecutionError("Loss monitor must match the simulator accounting portfolio.")
        self._loss_monitor = loss_monitor
        self._mutation_lock = RLock()
        self._governed_policy = governed_policy
        self._governed_entries: dict[str, _GovernedEntry] = {}
        self._entry_controls_faulted = False
        self._protection_failures: dict[str, _ProtectionFailure] = {}
        self._failed_protection_cancellations: set[str] = set()
        self._used_pretrade_checks = False
        self._governed_cutoff: datetime | None = None
        if governed_policy is not None:
            if (
                accountant is None
                or loss_monitor is None
                or governed_policy.loss is None
                or governed_policy.concentration is None
                or governed_policy.concentration.sector is None
                or governed_policy.concentration.correlation is None
                or governed_policy.allocation is None
                or governed_policy.sizing is None
                or loss_monitor.policy_sha256 != fingerprint(governed_policy)
                or not self._policy.enforce_sell_inventory_reservation
                or not self._policy.require_verified_calendar
                or self._policy.allow_post_close_execution
                or self._policy.allow_limit_touch_fill
                or self._policy.ambiguity_policy
                != AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST
                or accountant.policy.default_product_type != ProductType.DELIVERY
                or accountant.position_ledger.open_positions()
            ):
                raise OrderExecutionError(
                    "Governed simulation requires full policy and flat delivery accounting."
                )
            checkpoint = loss_monitor.state()
            restored = accountant.risk_valuation(
                as_of_utc=checkpoint.last_good.marked_at_utc,
                max_quote_age_seconds=loss_monitor.limits.max_valuation_age_seconds,
            )
            self._entry_controls_faulted = (
                restored is None
                or valuation_fingerprint(restored) != checkpoint.last_good.valuation_sha256
                or accountant.cash_ledger.reserved_cash > 0
            )
            allow_delivery_carry = audit_protection = True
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
        # Retain only active 5A.2 buy plans. Remaining shares and cash come from the ledgers.
        self._pretrade_buy_plans: dict[str, tuple[Decimal, Decimal]] = {}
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
    def governed_policy(self) -> RiskPolicy | None:
        return self._governed_policy

    @property
    def accountant(self) -> PortfolioAccountant | None:
        """Return attached authoritative `PortfolioAccountant`, or None in standalone mode."""
        return self._accountant

    @_serialized
    def seed_position(self, instrument_id: str, quantity: int) -> None:
        """Initialize an existing long cash-equity share balance prior to order submission."""
        if self._governed_policy is not None:
            raise OrderExecutionError("Governed inventory must originate from recognized buys.")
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

    @_serialized
    def visible_fills_as_of(self, as_of_utc: datetime) -> tuple[FillRecord, ...]:
        """Return only fills whose strategy visibility time is `<= as_of_utc`."""
        cutoff = as_of_utc.astimezone(UTC)
        return tuple(f for f in self._fills if f.visible_to_strategy_at_utc <= cutoff)

    @_serialized
    def visible_events_as_of(self, as_of_utc: datetime) -> tuple[OrderAuditEvent, ...]:
        """Return ordered audit events visible to strategies as of `as_of_utc`."""
        cutoff = as_of_utc.astimezone(UTC)
        out: list[OrderAuditEvent] = []
        for oid in sorted(self._machines, key=lambda item: self._submission_seq[item]):
            for ev in self._machines[oid].events:
                if ev.visible_to_strategy_at_utc <= cutoff:
                    out.append(ev)
        return tuple(out)

    @_serialized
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
        if self._governed_policy is not None and (
            as_of_utc is not None
            and (as_of_utc.utcoffset() is None or as_of_utc < intent.processing_time_utc)
        ):
            raise OrderExecutionError("Governed admission requires a causal, aware cutoff.")
        check_utc = (as_of_utc or intent.processing_time_utc).astimezone(UTC)
        as_of_date = check_utc.astimezone(IST).date()

        if self._governed_policy is not None and any(
            leg.side == OrderSide.BUY for leg in intent.legs
        ):
            raise OrderExecutionError("Governed buys require complete risk admission.")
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

        admission = partial(
            self._submit_intent_internal,
            intent=intent,
            registry=registry,
            check_utc=check_utc,
            as_of_date=as_of_date,
            exit_coordination_group=None,
            reference_prices=reference_prices,
        )
        if self._governed_policy is None:
            return admission()
        with self._admission_transaction(intent.legs[0].instrument_id):
            return admission()

    @_serialized
    def submit_pretrade_checked(
        self,
        proposal: TradeProposal,
        *,
        policy: RiskPolicy,
        registry: InstrumentRegistry,
        as_of_utc: datetime,
        instrument_evidence: InstrumentEvidence | None,
        market: MarketEvidence | None = None,
        position_risk: tuple[PositionRiskEvidence, ...] = (),
        concentration: ConcentrationEvidence | None = None,
    ) -> tuple[RiskDecision, tuple[SimulatedOrder, ...]]:
        """Opt-in synchronous risk admission before existing simulator reservations."""
        if as_of_utc.utcoffset() is None:
            raise OrderExecutionError("Risk admission requires an aware decision timestamp.")
        if self._governed_policy is not None and policy != self._governed_policy:
            raise OrderExecutionError("Select the complete policy bound to this simulator.")
        self._used_pretrade_checks = True
        intent = proposal.intent
        leg = intent.legs[0]
        inst = registry.find(leg.instrument_id)
        if instrument_evidence is not None and instrument_evidence.instrument != inst:
            raise OrderExecutionError("Instrument evidence differs from the simulator registry.")
        loss = None
        if leg.side == OrderSide.BUY:
            if self._loss_monitor is not None and policy.loss is None:
                raise OrderExecutionError(
                    "An attached loss monitor requires the bound loss policy."
                )
            if policy.loss is not None:
                loss = self._loss_admission(as_of_utc)
        account = self._pretrade_account(proposal, as_of_utc)
        accountant = self._accountant
        reference = None
        bound = None
        reservation = None
        exposure = None
        allocation = None
        quote = None
        if (
            accountant is not None
            and account is not None
            and account.observed_at_utc <= as_of_utc
            and leg.side == OrderSide.BUY
            and market is not None
            and market.instrument_id == leg.instrument_id
            and max(market.available_at_utc, market.event_at_utc) <= as_of_utc
            and intent.execution_mode == ExecutionMode.BACKTEST
        ):
            reference = leg.limit_price if leg.limit_price is not None else market.price
            if policy.sizing is not None:
                bound = accountant.buy_reservation_price(
                    reference_price=reference,
                    order_type=leg.order_type,
                    limit_price=leg.limit_price,
                )
                if self._governed_policy is not None and (
                    not accountant.matches_valuation_quote(
                        market.instrument_id, market.price, market.available_at_utc
                    )
                ):
                    exposure = None
                else:
                    exposure = self._pretrade_exposure(accountant, account, position_risk)
                if exposure is not None and policy.allocation is not None:
                    allocation = self._pretrade_allocation(accountant, exposure)
                quote = partial(
                    self._estimate_pretrade_buy_cash,
                    accountant,
                    intent,
                    reference=reference,
                    at=as_of_utc,
                )
            else:
                reservation = self._pretrade_reservation(accountant, intent, reference, as_of_utc)
        context = RiskContext(
            schema_version=policy.schema_version,
            decision_at_utc=as_of_utc,
            instrument=instrument_evidence,
            market=market,
            account=account,
            buy_reservation=reservation,
            exposure=exposure,
            entry_bound=bound,
            allocation=allocation,
            loss=loss,
            concentration=concentration
            if policy.concentration is not None and leg.side == OrderSide.BUY
            else None,
        )
        decision = evaluate_pretrade(proposal, policy, context, quote_buy_cash=quote)
        guarded_reason = None
        if decision.status != DecisionStatus.REJECTED:
            if leg.side == OrderSide.BUY and self._entry_controls_faulted:
                guarded_reason = Reason.LOSS_SYSTEM_HALT
            elif leg.side == OrderSide.BUY and not self._verified_position_protection(
                position_risk,
                at=as_of_utc,
                max_age_seconds=policy.max_market_age_seconds,
            ):
                guarded_reason = Reason.UNVERIFIED_PROTECTION
            elif self._governed_policy is not None:
                guarded_reason = self._governed_submission_reason(intent, policy)
        if guarded_reason is not None:
            decision = decision.model_copy(
                update={
                    "status": DecisionStatus.REJECTED,
                    "quantity": 0,
                    "checks": (
                        *decision.checks,
                        RiskCheck(
                            check="execution_boundary",
                            status=CheckStatus.FAIL,
                            reason=guarded_reason,
                        ),
                    ),
                }
            )
        if decision.status == DecisionStatus.REJECTED:
            return decision, ()
        if decision.status == DecisionStatus.REDUCED:
            effective_notional = intent.estimated_notional
            if reference is not None:
                effective_notional = round_inr(reference * decision.quantity)
            intent = intent.model_copy(
                update={
                    "legs": (leg.model_copy(update={"quantity": decision.quantity}),),
                    "estimated_notional": effective_notional,
                }
            )
        reference_prices = (
            {leg.instrument_id: market.price}
            if market is not None and leg.side == OrderSide.BUY
            else None
        )
        if self._governed_policy is not None and leg.side == OrderSide.BUY:
            if (
                accountant is None
                or loss is None
                or market is None
                or bound is None
                or proposal.protective_stop is None
            ):
                raise OrderExecutionError("Governed entry is missing approved execution evidence.")
            with self._admission_transaction(leg.instrument_id):
                orders = self._submit_intent_internal(
                    intent=intent,
                    registry=registry,
                    check_utc=as_of_utc,
                    as_of_date=as_of_utc.astimezone(IST).date(),
                    exit_coordination_group=None,
                    reference_prices=reference_prices,
                    authorization=decision,
                )
                for order in orders:
                    if order.status not in TERMINAL_ORDER_STATUSES:
                        if self._commit_fault_hook is not None:
                            self._commit_fault_hook("after_governed_reservation")
                        current = self._loss_admission(as_of_utc)
                        if current != loss:
                            raise OrderExecutionError("Loss checkpoint changed during admission.")
                        if instrument_evidence is None:
                            raise OrderExecutionError(
                                "Governed entry requires instrument evidence."
                            )
                        self._governed_entries[order.order_id] = _GovernedEntry(
                            decision,
                            market,
                            loss.state_sha256,
                            accountant.entry_risk_state(),
                            bound,
                            proposal.protective_stop,
                            accountant.cash_ledger.reserved_for_order(order.order_id),
                            proposal.model_copy(update={"intent": intent}),
                            instrument_evidence,
                            context.concentration,
                            position_risk,
                        )
                        if self.protection_audit is not None:
                            self.protection_audit.track_entry(
                                order,
                                bound - proposal.protective_stop,
                                absolute_stop=proposal.protective_stop,
                            )
        else:
            orders = self.submit_intent(
                intent, registry=registry, as_of_utc=as_of_utc, reference_prices=reference_prices
            )
        if bound is not None and proposal.protective_stop is not None:
            for order in orders:
                if order.status not in TERMINAL_ORDER_STATUSES:
                    self._pretrade_buy_plans[order.order_id] = (bound, proposal.protective_stop)
        return decision, orders

    @_serialized
    def submit_pretrade_batch(
        self,
        proposals: tuple[TradeProposal, ...],
        *,
        policy: RiskPolicy,
        registry: InstrumentRegistry,
        as_of_utc: datetime,
        instruments: Mapping[str, InstrumentEvidence],
        markets: Mapping[str, MarketEvidence],
        position_risk: tuple[PositionRiskEvidence, ...] = (),
        concentration: ConcentrationEvidence | None = None,
    ) -> tuple[tuple[RiskDecision, tuple[SimulatedOrder, ...]], ...]:
        """Run one same-cutoff research batch sequentially against evolving reservations."""
        if policy.allocation is None:
            raise OrderExecutionError("A competing batch requires an explicit allocation policy.")
        if len({row.intent.intent_id for row in proposals}) != len(proposals) or len(
            {row.intent.idempotency_key for row in proposals}
        ) != len(proposals):
            raise OrderExecutionError("A competing batch requires unique intent IDs and keys.")
        if as_of_utc.utcoffset() is None:
            raise OrderExecutionError("A competing batch requires an aware decision timestamp.")
        # Validate registry bindings before the first submission mutates the simulator.
        if any(
            key != row.instrument.instrument_id or row.instrument != registry.find(key)
            for key, row in instruments.items()
        ):
            raise OrderExecutionError(
                "Batch instrument evidence differs from the simulator registry."
            )

        priorities = {row.strategy_id: row.priority for row in policy.allocation.strategies}
        ordered = sorted(
            proposals,
            key=lambda row: (
                row.intent.legs[0].side != OrderSide.SELL,
                priorities.get(row.intent.strategy_id, 2**31),
                row.intent.strategy_id,
                row.intent.intent_id,
            ),
        )
        results = []
        for proposal in ordered:
            instrument_id = proposal.intent.legs[0].instrument_id
            results.append(
                self.submit_pretrade_checked(
                    proposal,
                    policy=policy,
                    registry=registry,
                    as_of_utc=as_of_utc,
                    instrument_evidence=instruments.get(instrument_id),
                    market=markets.get(instrument_id),
                    position_risk=position_risk,
                    concentration=concentration,
                )
            )
        return tuple(results)

    def _verified_position_protection(
        self,
        evidence: tuple[PositionRiskEvidence, ...],
        *,
        at: datetime,
        max_age_seconds: int,
    ) -> bool:
        if self._accountant is None:
            return False
        ledger = self._accountant.position_ledger
        held = {position.instrument_id: position.quantity for position in ledger.open_positions()}
        supplied = {row.market.instrument_id: row.quantity for row in evidence}
        if held != supplied or len(evidence) != len(supplied):
            return False
        for row in evidence:
            mark = row.market
            if (
                not mark.event_at_utc <= mark.available_at_utc <= at
                or at - mark.event_at_utc > timedelta(seconds=max_age_seconds)
                or mark.adjustment_status != AdjustmentStatus.RAW
                or mark.availability_source != AvailabilitySource.OBSERVED
                or not self._accountant.matches_valuation_quote(
                    mark.instrument_id,
                    mark.price,
                    mark.available_at_utc,
                )
            ):
                return False
            if not any(
                order.side == OrderSide.SELL
                and order.order_type == OrderType.STOP_MARKET
                and order.status == OrderStatus.TRIGGER_PENDING
                and not order.stop_triggered
                and order.remaining_quantity == row.quantity
                and order.stop_price == row.protective_stop
                and order.accepted_at_utc == row.stop_available_at_utc
                and order.earliest_executable_time_utc <= at
                and order.updated_at_utc <= at
                and ledger.sell_reservation_quantity(
                    order.instrument_id,
                    order.exit_coordination_group or order.order_id,
                )
                == row.quantity
                for order in self.active_orders_snapshot(mark.instrument_id)
            ):
                return False
        return True

    def _governed_submission_reason(self, intent: OrderIntent, policy: RiskPolicy) -> Reason | None:
        if policy != self._governed_policy:
            return Reason.LOSS_POLICY_MISMATCH
        leg = intent.legs[0]
        if any(
            machine.order.idempotency_key == f"{intent.idempotency_key}:leg_0"
            for machine in self._machines.values()
        ):
            return Reason.DUPLICATE_ORDER
        if leg.side == OrderSide.SELL:
            return None if self._governed_owns(intent) else Reason.STRATEGY_OWNERSHIP_CONFLICT
        if self._entry_controls_faulted:
            return Reason.LOSS_SYSTEM_HALT
        if intent.product_type != ProductType.DELIVERY or leg.time_in_force != TimeInForce.IOC:
            return Reason.UNSUPPORTED_INTENT
        if not self._governed_entry_ownership_clear(leg.instrument_id):
            return Reason.STRATEGY_OWNERSHIP_CONFLICT
        return None

    def _acquisition_order(self, lot: AcquisitionLot, instrument_id: str) -> SimulatedOrder | None:
        accountant = self._accountant
        machine = self._machines.get(lot.order_id)
        if accountant is None or machine is None:
            return None
        order = machine.order
        if (
            order.instrument_id != instrument_id
            or lot.instrument_id != instrument_id
            or order.side != OrderSide.BUY
            or lot.fill_id not in order.processed_fill_ids
            or not 0 < lot.remaining_qty <= lot.original_qty <= order.filled_quantity
            or accountant.admitted_order_product(order.order_id) != lot.product_type
        ):
            return None
        return order

    def _governed_owner(self, instrument_id: str) -> tuple[bool, str | None]:
        """Reconcile an instrument's surviving lots and working orders with their reserves."""
        accountant = self._accountant
        if accountant is None:
            return False, None
        ledger = accountant.position_ledger
        position = ledger.get_position(instrument_id)
        lots = position.open_lots
        if sum(lot.remaining_qty for lot in lots) != position.quantity or len(
            {lot.fill_id for lot in lots}
        ) != len(lots):
            return False, None
        owners = set()
        for lot in lots:
            order = self._acquisition_order(lot, instrument_id)
            if (
                order is None
                or lot.product_type != position.product_type
                or (lot.product_type != ProductType.DELIVERY)
            ):
                return False, None
            owners.add(order.strategy_id)
        held_owners = owners.copy()
        reserved_shares = 0
        for order in self.active_orders_snapshot(instrument_id):
            if accountant.admitted_order_product(order.order_id) != ProductType.DELIVERY:
                return False, None
            if order.side == OrderSide.BUY:
                plan = self._governed_entries.get(order.order_id)
                if (
                    plan is None
                    or plan.proposal.intent.strategy_id != order.strategy_id
                    or plan.proposal.intent.legs[0].instrument_id != instrument_id
                    or accountant.cash_ledger.reserved_for_order(order.order_id) <= 0
                ):
                    return False, None
            else:
                reserved = ledger.sell_reservation_quantity(instrument_id, order.order_id)
                if (
                    order.strategy_id not in held_owners
                    or order.exit_coordination_group is not None
                    or reserved != order.remaining_quantity
                ):
                    return False, None
                reserved_shares += reserved
            owners.add(order.strategy_id)
        if (
            len(owners) > 1
            or reserved_shares > position.quantity
            or reserved_shares != ledger.reserved_sell_for(instrument_id)
        ):
            return False, None
        return True, next(iter(owners), None)

    def _governed_entry_ownership_clear(self, instrument_id: str) -> bool:
        accountant = self._accountant
        return (
            accountant is not None
            and self._governed_owner(instrument_id) == (True, None)
            and all(
                plan.proposal.intent.legs[0].instrument_id != instrument_id
                for plan in self._governed_entries.values()
            )
            and all(
                self._governed_owner(position.instrument_id)[0]
                for position in accountant.position_ledger.open_positions()
            )
            and accountant.cash_ledger.reserved_cash
            == sum(
                accountant.cash_ledger.reserved_for_order(order_id)
                for order_id in self._governed_entries
            )
        )

    def _governed_owns(self, intent: OrderIntent) -> bool:
        if len(intent.legs) != 1 or intent.product_type != ProductType.DELIVERY:
            return False
        instrument_id = intent.legs[0].instrument_id
        return self.position_for(instrument_id) > 0 and self._governed_owner(instrument_id) == (
            True,
            intent.strategy_id,
        )

    @contextmanager
    def _admission_transaction(self, instrument_id: str) -> Iterator[None]:
        if self._accountant is None:
            raise OrderExecutionError("Governed admission requires accounting.")
        book = self._accountant.snapshot_state()
        sequence = self._order_sequence
        counters = self._orders_submitted, self._orders_accepted, self._orders_rejected
        active = list(self._active_order_ids_by_inst.get(instrument_id, ()))
        try:
            yield
        except Exception:
            self._accountant.restore_state(book)
            for order_id in tuple(self._machines):
                if self._submission_seq.get(order_id, 0) > sequence:
                    del self._machines[order_id]
                    del self._submission_seq[order_id]
                    self._governed_entries.pop(order_id, None)
            self._order_sequence = sequence
            self._orders_submitted, self._orders_accepted, self._orders_rejected = counters
            if active:
                self._active_order_ids_by_inst[instrument_id] = active
            else:
                self._active_order_ids_by_inst.pop(instrument_id, None)
            raise

    def _governed_revalidation(
        self,
        order: SimulatedOrder,
        entry: _GovernedEntry | None,
        execution_at: datetime,
        bar: CandleObservation,
        matching: _MatchingEvidence | None,
        calendar: ExchangeCalendar,
        registry: InstrumentRegistry,
    ) -> tuple[int, str]:
        policy, accountant, monitor = self._governed_policy, self._accountant, self._loss_monitor
        if (
            policy is None
            or accountant is None
            or monitor is None
            or entry is None
            or matching is None
            or self._entry_controls_faulted
        ):
            return 0, "GOVERNED_APPROVAL_INVALIDATED"
        if self._governed_owner(order.instrument_id) != (True, order.strategy_id):
            return 0, "GOVERNED_REVALIDATION:strategy_ownership_conflict"
        opened, at = bar.bar_open_time_utc, bar.effective_availability_time_utc
        ledger = accountant.cash_ledger
        current_instrument = registry.find(order.instrument_id)
        admitted_reference = _instrument_as_known(entry.instrument.instrument, execution_at)
        if (
            opened.astimezone(IST).date() != entry.approval.decided_at_utc.astimezone(IST).date()
            or opened < entry.approval.decided_at_utc
            or at - entry.market.event_at_utc > timedelta(seconds=policy.max_market_age_seconds)
            or current_instrument is None
            or _instrument_as_known(current_instrument, execution_at) != admitted_reference
            or matching.initial_state != entry.economics
            or matching.current_state != accountant.entry_risk_state()
            or ledger.reserved_cash
            != sum(plan.reservation for plan in self._governed_entries.values())
            or any(
                ledger.reserved_for_order(order_id) != plan.reservation
                for order_id, plan in self._governed_entries.items()
            )
        ):
            return 0, "GOVERNED_APPROVAL_INVALIDATED"
        try:
            loss = monitor.state()
        except LossControlError:
            return 0, "GOVERNED_LOSS_EVIDENCE_UNAVAILABLE"
        if loss.admission.blocks_entries:
            return 0, f"PORTFOLIO_LOSS:{loss.reason.value}"
        if (
            loss.admission.state_sha256 != entry.loss_sha256
            or loss.evaluated_at_utc > opened
            or at - loss.evaluated_at_utc
            > timedelta(seconds=monitor.limits.max_valuation_age_seconds)
        ):
            return 0, "GOVERNED_APPROVAL_INVALIDATED"
        valuation = self._loss_valuation(at)
        projected = monitor.preview(loss, valuation, at=at, calendar=calendar)
        if projected.admission.blocks_entries:
            if projected.valuation_valid:
                monitor.latch_projection(projected)
            return 0, f"PORTFOLIO_LOSS:{projected.reason.value}"

        positions = []
        for position in accountant.position_ledger.open_positions():
            if not self._governed_owner(position.instrument_id)[0]:
                return 0, "GOVERNED_REVALIDATION:strategy_ownership_conflict"
            mark = matching.marks.get(position.instrument_id)
            stop = next(
                (
                    active
                    for active in self.active_orders_snapshot(position.instrument_id)
                    if active.side == OrderSide.SELL
                    and active.order_type == OrderType.STOP_MARKET
                    and active.status == OrderStatus.TRIGGER_PENDING
                ),
                None,
            )
            if mark is None or stop is None:
                return 0, "GOVERNED_REVALIDATION:unverified_protection"
            positions.append(
                PositionRiskEvidence(
                    market=mark,
                    quantity=position.quantity,
                    protective_stop=stop.stop_price,
                    stop_available_at_utc=stop.accepted_at_utc,
                )
            )
        position_risk = tuple(positions)
        if not self._verified_position_protection(
            position_risk, at=at, max_age_seconds=policy.max_market_age_seconds
        ):
            return 0, "GOVERNED_REVALIDATION:unverified_protection"
        proposal = entry.proposal
        account = self._pretrade_account(proposal, at)
        if account is None:
            return 0, "GOVERNED_APPROVAL_INVALIDATED"
        # Put the candidate's own reserve back into the evaluation budget once.
        # The real ledger reservation remains in place throughout matching.
        account = account.model_copy(
            update={
                "available_cash": ledger.available_cash + entry.reservation,
                "working_orders": tuple(
                    row for row in account.working_orders or () if row.order_id != order.order_id
                ),
            }
        )
        exposure = self._pretrade_exposure(
            accountant, account, position_risk, candidate_reserve=entry.reservation
        )
        if exposure is None:
            return 0, "GOVERNED_APPROVAL_INVALIDATED"
        context = RiskContext(
            schema_version=policy.schema_version,
            decision_at_utc=at,
            instrument=entry.instrument.model_copy(update={"instrument": admitted_reference}),
            market=entry.market,
            account=account,
            exposure=exposure,
            entry_bound=entry.bound,
            allocation=self._pretrade_allocation(accountant, exposure),
            concentration=entry.concentration,
            loss=projected.admission,
        )
        leg = proposal.intent.legs[0]
        quote = partial(
            self._estimate_pretrade_buy_cash,
            accountant,
            proposal.intent,
            reference=leg.limit_price or entry.market.price,
            at=at,
        )
        decision = evaluate_pretrade(proposal, policy, context, quote_buy_cash=quote)
        if decision.status == DecisionStatus.REJECTED:
            return 0, f"GOVERNED_REVALIDATION:{decision.checks[-1].reason.value}"
        return min(order.remaining_quantity, decision.quantity), ""

    def _fill_fault_hook(self, stage: str) -> None:
        if self._commit_fault_hook is None:
            return
        accountant = self._accountant
        if self._governed_policy is None or accountant is None:
            self._commit_fault_hook(stage)
            return

        def state() -> tuple[object, ...]:
            ledger = accountant.cash_ledger
            return (
                accountant.entry_risk_state(),
                ledger.reserved_cash,
                tuple(ledger.reserved_for_order(key) for key in self._governed_entries),
            )

        before = state()
        self._commit_fault_hook(stage)
        if before != state():
            raise OrderExecutionError("Unexpected account mutation during governed fill.")

    def _governed_bar_priority(
        self,
        bar: CandleObservation,
        calendar: ExchangeCalendar,
    ) -> tuple[date, datetime, bool, int, str]:
        """Resolve modeled time first, followed by exits and local admission sequence."""
        opportunities = []
        active = (
            self._active_orders_for(bar.instrument_id)
            if self.accepts_governed_mark(bar, calendar)
            else ()
        )
        for machine in active:
            order = machine.order
            if order.earliest_executable_time_utc <= bar.bar_open_time_utc:
                candidate, _ = self._inspect_order_on_bar(
                    machine=machine, bar=bar, managed_exits=True
                )
                if candidate is not None:
                    opportunities.append(
                        (
                            candidate.fill_time_utc,
                            order.side == OrderSide.BUY,
                            self._submission_seq[order.order_id],
                        )
                    )
        at, entering, priority = min(opportunities, default=(bar.bar_close_time_utc, True, 2**63))
        return (
            bar.bar_open_time_utc.astimezone(IST).date(),
            at,
            entering,
            priority,
            bar.instrument_id,
        )

    def _protected_quantity(self, instrument_id: str) -> int:
        """Count working stop quantities that have a matching inventory reservation."""
        if self._accountant is None:
            return 0
        ledger = self._accountant.position_ledger
        protected = sum(
            order.remaining_quantity
            for order in self.active_orders_snapshot(instrument_id)
            if order.side == OrderSide.SELL
            and order.order_type == OrderType.STOP_MARKET
            and order.exit_coordination_group is None
            and ledger.sell_reservation_quantity(instrument_id, order.order_id)
            == order.remaining_quantity
        )
        return min(protected, self.position_for(instrument_id))

    def _submit_protection_exit(
        self,
        fill: FillRecord,
        *,
        quantity: int,
        stop_price: Decimal | None,
        at: datetime,
        registry: InstrumentRegistry,
    ) -> SimulatedOrder:
        source = self._machines[fill.order_id].order
        action = "protect" if stop_price is not None else "recover"
        identity = f"{action}_{fill.fill_id}"
        intent = OrderIntent(
            intent_id=identity,
            idempotency_key=identity,
            signal_id=identity,
            strategy_id=source.strategy_id,
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=at,
            processing_time_utc=at,
            earliest_executable_time_utc=at,
            product_type=ProductType.DELIVERY,
            legs=(
                OrderIntentLeg(
                    instrument_id=fill.instrument_id,
                    side=OrderSide.SELL,
                    quantity=quantity,
                    order_type=OrderType.STOP_MARKET
                    if stop_price is not None
                    else OrderType.MARKET,
                    stop_price=stop_price,
                    time_in_force=TimeInForce.GTC,
                ),
            ),
            estimated_notional=fill.execution_price * quantity,
            estimated_margin_required=Decimal(0),
        )
        with self._admission_transaction(fill.instrument_id):
            (exit_order,) = self.submit_intent(intent, registry=registry, as_of_utc=at)
            if exit_order.status != OrderStatus.REJECTED:
                self._fill_fault_hook(f"after_governed_{action}_reservation")
            return exit_order

    def _install_governed_protection(
        self,
        fill: FillRecord,
        entry: _GovernedEntry,
        registry: InstrumentRegistry,
    ) -> None:
        name, at = fill.instrument_id, fill.visible_to_strategy_at_utc
        held = self.position_for(name)
        uncovered = held - self._protected_quantity(name)
        quantity = min(uncovered, self.available_to_sell_for(name))
        reason = "PROTECTION_INVENTORY_ENCUMBERED"
        if quantity:
            try:
                stop = self._submit_protection_exit(
                    fill, quantity=quantity, stop_price=entry.stop, at=at, registry=registry
                )
            except Exception:
                reason = "PROTECTION_INSTALLATION_ERROR"
            else:
                if stop.status == OrderStatus.REJECTED:
                    reason = stop.rejection_reason or "PROTECTION_REJECTED"
                elif self._protected_quantity(name) == held:
                    return
                else:
                    reason = "PROTECTION_PARTIAL_COVERAGE"
        elif not uncovered:
            return

        # The fill transaction already committed. Rollback is limited to exit installation.
        failure = _ProtectionFailure(
            fill,
            self._machines[fill.order_id].order.strategy_id,
            entry.stop,
            reason,
            held,
            self._protected_quantity(name),
        )
        self._protection_failures[name] = failure
        self._entry_controls_faulted = True
        self._persist_protection_halt(failure, at)
        self._cancel_protection_failure_buys(at)

    def _persist_protection_halt(self, failure: _ProtectionFailure, at: datetime) -> None:
        monitor = self._loss_monitor
        if monitor is None:
            return
        try:
            state = monitor.state()
            if state.emergency is None:
                state = monitor.emergency_halt(
                    at=at, detail=f"Protection failed for {failure.fill.fill_id}: {failure.reason}"
                )
        except LossControlError:
            # The report retains the missing durable receipt and the local latch stays set.
            return
        failure.halt_state_sha256 = fingerprint(state)

    def _cancel_protection_failure_buys(self, at: datetime) -> None:
        for order_id in self._pending_buy_ids():
            if order_id in self._failed_protection_cancellations:
                continue
            try:
                self.cancel_order(order_id, at_utc=at, reason="PROTECTION_FAILURE_HALT")
            except Exception:
                # The lifecycle transaction preserves the original working order and reserve.
                self._failed_protection_cancellations.add(order_id)

    def _recover_unprotected_exposure(
        self, bar: CandleObservation, registry: InstrumentRegistry
    ) -> None:
        name, at = bar.instrument_id, bar.effective_availability_time_utc
        failure = self._protection_failures.get(name)
        if failure is None:
            return
        held = self.position_for(name)
        uncovered = held - self._protected_quantity(name)
        if uncovered == 0:
            if failure.resolved_at is None:
                failure.resolved_at = at
            if not failure.recovery_failed:
                failure.recovery_reason = None
            return
        failure.resolved_at = None
        if failure.recovery_failed or at <= failure.at:
            return
        if self._governed_owner(name) != (True, failure.strategy_id):
            failure.recovery_reason = "RECOVERY_UNVERIFIED_OWNERSHIP"
            return
        instrument = registry.find(name)
        if instrument is None or not _governed_instrument_tradable(instrument, at):
            failure.recovery_reason = "RECOVERY_INSTRUMENT_NOT_TRADABLE"
            return
        lot = instrument.specification_on(at.astimezone(IST).date(), known_as_of_utc=at).lot_size
        if (
            compute_bar_share_budget(
                bar_volume=bar.volume,
                is_complete=bar.is_complete,
                policy=self._policy.liquidity_policy,
            )
            < lot
        ):
            failure.recovery_reason = "RECOVERY_NO_OBSERVED_LIQUIDITY"
            return
        if failure.recovery_attempted_at is not None:
            failure.recovery_reason = None
            return
        quantity = min(uncovered, self.available_to_sell_for(name))
        quantity -= quantity % lot
        if not quantity:
            failure.recovery_reason = "RECOVERY_NO_UNRESERVED_LOT"
            return
        # Submit at availability, after matching this candle. The next full bar still needs
        # independent tradability, inventory and actual simulated liquidity checks.
        failure.recovery_attempted_at = at
        try:
            recovery = self._submit_protection_exit(
                failure.fill, quantity=quantity, stop_price=None, at=at, registry=registry
            )
        except Exception:
            failure.recovery_failed = True
            failure.recovery_reason = "RECOVERY_INSTALLATION_ERROR"
            return
        failure.recovery_order_id = recovery.order_id
        failure.recovery_failed = recovery.status == OrderStatus.REJECTED
        failure.recovery_reason = recovery.rejection_reason

    def _abort_recovery_fill(
        self, failure: _ProtectionFailure, order: SimulatedOrder, at: datetime
    ) -> None:
        """Keep an aborted recovery from automatically matching or resubmitting."""
        failure.recovery_failed = True
        failure.recovery_reason = "RECOVERY_FILL_TRANSACTION_FAILED"
        try:
            self._cancel_order(order.order_id, at_utc=at, reason=failure.recovery_reason)
        except Exception:
            failure.recovery_reason = "RECOVERY_FILL_AND_CANCELLATION_FAILED"

    def _protection_failure_evidence(
        self, observed_through: datetime | None
    ) -> tuple[ProtectionFailureEvidence, ...]:
        output = []
        for name, failure in self._protection_failures.items():
            held = self.position_for(name)
            protected = self._protected_quantity(name)
            uncovered = held - protected
            terminal = failure.resolved_at if not uncovered else None
            through = terminal or max(
                failure.at, observed_through or self._governed_cutoff or failure.at
            )
            recovery = (
                None
                if failure.recovery_order_id is None
                else self._machines[failure.recovery_order_id].order
            )
            recovery_status: Literal["waiting", "working", "filled", "failed", "unnecessary"]
            if failure.recovery_failed:
                recovery_status = "failed"
            elif recovery is not None:
                recovery_status = "filled" if recovery.status == OrderStatus.FILLED else "working"
            else:
                recovery_status = "waiting" if uncovered else "unnecessary"
            output.append(
                ProtectionFailureEvidence(
                    entry_fill_id=failure.fill.fill_id,
                    instrument_id=name,
                    strategy_id=failure.strategy_id,
                    fill_quantity=failure.fill.quantity,
                    intended_stop=failure.intended_stop,
                    fill_at_utc=failure.fill.fill_time_utc,
                    failed_at_utc=failure.at,
                    failure_reason=failure.reason,
                    initial_held_quantity=failure.held_at_failure,
                    initial_protected_quantity=failure.protected_at_failure,
                    initial_unprotected_quantity=failure.held_at_failure
                    - failure.protected_at_failure,
                    held_quantity=held,
                    protected_quantity=protected,
                    unprotected_quantity=uncovered,
                    uncovered_through_utc=through,
                    uncovered_duration_microseconds=_microseconds(failure.at, through),
                    exposure_resolution="unresolved"
                    if uncovered
                    else "protected"
                    if held
                    else "closed",
                    halt_state_sha256=failure.halt_state_sha256,
                    buy_cancellation_failures=tuple(sorted(self._failed_protection_cancellations)),
                    recovery_attempted_at_utc=failure.recovery_attempted_at,
                    recovery_order_id=failure.recovery_order_id,
                    recovery_filled_quantity=0 if recovery is None else recovery.filled_quantity,
                    recovery_status=recovery_status,
                    recovery_reason=failure.recovery_reason,
                )
            )
        return tuple(output)

    def _loss_valuation(self, at: datetime) -> PortfolioEquitySnapshot | None:
        if self._loss_monitor is None or self._accountant is None:
            return None
        try:
            return self._accountant.risk_valuation(
                as_of_utc=at,
                max_quote_age_seconds=self._loss_monitor.limits.max_valuation_age_seconds,
            )
        except PortfolioError:
            return None

    def _loss_admission(self, at: datetime) -> LossAdmission | None:
        if self._loss_monitor is None:
            return None
        try:
            state = self._loss_monitor.state()
        except LossControlError:
            return None
        receipt = state.admission
        if receipt.blocks_entries or receipt.evaluated_at_utc != at:
            return receipt
        valuation = self._loss_valuation(at)
        if (
            valuation is None
            or valuation_fingerprint(valuation) != state.last_good.valuation_sha256
        ):
            return None
        return receipt

    def _loss_entry_denial(self, at: datetime, *, exact: bool) -> Reason | None:
        monitor = self._loss_monitor
        if monitor is None:
            return None
        if self._entry_controls_faulted:
            return Reason.LOSS_SYSTEM_HALT
        try:
            state = monitor.state()
        except LossControlError:
            return Reason.LOSS_EVIDENCE_MISSING
        receipt = state.admission
        if receipt.evaluated_at_utc > at:
            return Reason.LOSS_EVIDENCE_STALE
        if receipt.blocks_entries:
            return receipt.reason
        age = at - receipt.evaluated_at_utc
        if (exact and age != timedelta(0)) or age > timedelta(
            seconds=monitor.limits.max_valuation_age_seconds
        ):
            return Reason.LOSS_EVIDENCE_STALE
        valuation = self._loss_valuation(receipt.evaluated_at_utc)
        if (
            valuation is None
            or valuation_fingerprint(valuation) != state.last_good.valuation_sha256
        ):
            return Reason.LOSS_EVIDENCE_INVALID
        return None

    def _cancel_blocked_entry(self, order: SimulatedOrder, at: datetime, reason: Reason) -> None:
        if order.updated_at_utc <= at:
            try:
                self.cancel_order(
                    order.order_id, at_utc=at, reason=f"PORTFOLIO_LOSS:{reason.value}"
                )
            except Exception:
                # Rollback in _cancel_order restored the reservation. Continue to process exits.
                self._entry_controls_faulted = True

    @_serialized
    def observe_portfolio_loss(self, *, at: datetime, calendar: ExchangeCalendar) -> LossState:
        """Record a loss observation at a simulator valuation boundary."""
        if self._loss_monitor is None:
            raise OrderExecutionError("No loss monitor is attached.")
        return self._loss_monitor.observe(self._loss_valuation(at), at=at, calendar=calendar)

    def _pending_buy_ids(self) -> tuple[str, ...]:
        return tuple(
            order_id
            for order_id in self._machines
            if self._machines[order_id].order.side == OrderSide.BUY
            and self._machines[order_id].order.status not in TERMINAL_ORDER_STATUSES
        )

    @_serialized
    def cancel_loss_halt_buys(self, *, at: datetime) -> tuple[SimulatedOrder, ...]:
        """Explicitly cancel active buys after a persisted halt, leaving sells intact."""
        if self._loss_monitor is None or at.utcoffset() is None:
            raise OrderExecutionError("Halt cancellation requires a monitor and aware timestamp.")
        state = self._loss_monitor.state()
        ids = self._pending_buy_ids()
        if (
            not state.admission.blocks_entries
            or at < state.evaluated_at_utc
            or any(machine.order.updated_at_utc > at for machine in self._machines.values())
        ):
            raise OrderExecutionError("Cancellation requires a current portfolio halt.")
        return tuple(
            self.cancel_order(order_id, at_utc=at, reason="PORTFOLIO_LOSS_HALT") for order_id in ids
        )

    @_serialized
    def reset_portfolio_loss(self, *, at: datetime, operator_id: str, detail: str) -> LossState:
        """Reset a recovered halt using simulator-verified pending orders and valuation."""
        if self._loss_monitor is None:
            raise OrderExecutionError("No loss monitor is attached.")
        if self._protection_failures and any(
            self.position_for(name) > self._protected_quantity(name)
            for name in self._protection_failures
        ):
            raise OrderExecutionError("Reset requires resolution of unprotected exposure.")
        state = self._loss_monitor.state()
        valuation = self._loss_valuation(at)
        if (
            valuation is None
            or valuation_fingerprint(valuation) != state.last_good.valuation_sha256
        ):
            raise OrderExecutionError("Reset requires a current simulator valuation.")
        return self._loss_monitor.reset(
            at=at, operator_id=operator_id, detail=detail, pending_buy_ids=self._pending_buy_ids()
        )

    def _pretrade_allocation(
        self, accountant: PortfolioAccountant, exposure: ExposureState
    ) -> AllocationEvidence:
        holdings = []
        for position in accountant.position_ledger.open_positions():
            lots_by_owner: dict[tuple[str, ProductType], list[tuple[int, str]]] = {}
            for lot in position.open_lots:
                order = self._acquisition_order(lot, position.instrument_id)
                if order is None:
                    continue
                bucket = lots_by_owner.setdefault((order.strategy_id, lot.product_type), [])
                bucket.append((lot.remaining_qty, fingerprint(lot)))
            for (strategy, product), lots in lots_by_owner.items():
                holdings.append(
                    StrategyHolding(
                        instrument_id=position.instrument_id,
                        strategy_id=strategy,
                        product_type=product,
                        quantity=sum(quantity for quantity, _ in lots),
                        acquisition_sha256=hashlib.sha256(
                            "".join(sorted(digest for _, digest in lots)).encode()
                        ).hexdigest(),
                    )
                )
        pending = []
        for row in exposure.pending_buys:
            pending_product = accountant.admitted_order_product(row.order_id)
            if pending_product is not None:
                pending.append(
                    StrategyPendingBuy(
                        order_id=row.order_id,
                        strategy_id=self._machines[row.order_id].order.strategy_id,
                        product_type=pending_product,
                    )
                )
        return AllocationEvidence(holdings=tuple(holdings), pending_buys=tuple(pending))

    def _pretrade_account(self, proposal: TradeProposal, at: datetime) -> AccountState | None:
        accountant = self._accountant
        if accountant is None:
            return None
        intent = proposal.intent
        leg = intent.legs[0]
        position = accountant.position_ledger.get_position(leg.instrument_id)
        orders = (
            machine.order
            for ids in self._active_order_ids_by_inst.values()
            for order_id in ids
            if (machine := self._machines[order_id]).order.status not in TERMINAL_ORDER_STATUSES
        )
        account_id = accountant.policy.portfolio_id
        # A retroactive caller must not attest current (potentially future) ledger state.
        state_at = max(
            at,
            accountant.latest_equity_snapshot.snapshot_time_utc,
            max((entry.timestamp_utc for entry in accountant.cash_ledger.entries), default=at),
            max((entry.timestamp_utc for entry in accountant.position_ledger.entries), default=at),
            max((machine.order.updated_at_utc for machine in self._machines.values()), default=at),
        )
        return AccountState(
            account_id=account_id,
            portfolio_id=account_id,
            snapshot_id=f"simulation:{self._order_sequence}:{at.astimezone(UTC).isoformat()}",
            observed_at_utc=state_at,
            available_at_utc=state_at,
            instrument_id=leg.instrument_id,
            available_cash=accountant.cash_ledger.available_cash,
            held_quantity=position.quantity,
            reserved_sell_quantity=position.reserved_sell_quantity,
            available_to_sell=position.available_sell_quantity,
            working_orders=tuple(
                WorkingOrder(
                    instrument_id=order.instrument_id,
                    order_id=order.order_id,
                    idempotency_key=order.idempotency_key.rsplit(":leg_", 1)[0],
                    side=order.side,
                    remaining_quantity=order.remaining_quantity,
                    reservation_group=order.exit_coordination_group,
                )
                for order in orders
            ),
        )

    def _pretrade_exposure(
        self,
        accountant: PortfolioAccountant,
        account: AccountState,
        position_risk: tuple[PositionRiskEvidence, ...],
        *,
        candidate_reserve: Decimal = Decimal(0),
    ) -> ExposureState | None:
        held = {
            pos.instrument_id: pos.quantity for pos in accountant.position_ledger.open_positions()
        }
        supplied = {row.market.instrument_id: row.quantity for row in position_risk}
        if supplied != held or len(supplied) != len(position_risk):
            return None
        cash = accountant.cash_ledger
        pending = []
        for order in account.working_orders or ():
            plan = self._pretrade_buy_plans.get(order.order_id)
            if plan is not None:
                bound, stop = plan
                pending.append(
                    PendingBuyRisk(
                        order_id=order.order_id,
                        entry_bound=bound,
                        protective_stop=stop,
                        reserved_cash=cash.reserved_for_order(order.order_id),
                    )
                )
        return ExposureState(
            cash_balance=cash.total_cash,
            unsettled_cash=cash.unsettled_cash,
            reserved_cash=cash.reserved_cash - candidate_reserve,
            positions=position_risk,
            pending_buys=tuple(pending),
        )

    def _pretrade_reservation(
        self, accountant: PortfolioAccountant, intent: OrderIntent, reference: Decimal, at: datetime
    ) -> BuyReservation | None:
        required = self._estimate_pretrade_buy_cash(
            accountant, intent, intent.legs[0].quantity, reference, at
        )
        if required is None:
            return None
        try:
            return BuyReservation(
                intent_sha256=fingerprint(intent), reference_price=reference, required_cash=required
            )
        except ValueError:
            return None

    @staticmethod
    def _estimate_pretrade_buy_cash(
        accountant: PortfolioAccountant,
        intent: OrderIntent,
        quantity: int,
        reference: Decimal,
        at: datetime,
    ) -> Decimal | None:
        leg = intent.legs[0]
        try:
            return accountant.estimate_buy_reservation(
                instrument_id=leg.instrument_id,
                quantity=quantity,
                reference_price=reference,
                order_type=leg.order_type,
                limit_price=leg.limit_price,
                trading_date=at.astimezone(IST).date(),
                product_type=intent.product_type or accountant.policy.default_product_type,
            )
        except (PortfolioError, DecimalException, ValueError):
            return None

    @_serialized
    def replace_governed_stop(
        self,
        intent: OrderIntent,
        *,
        registry: InstrumentRegistry,
        at: datetime,
    ) -> SimulatedOrder:
        """Replace a full-position stop with a same-owner protected or market exit."""
        if (
            self._governed_policy is None
            or at.utcoffset() is None
            or intent.processing_time_utc > at
            or not self._governed_owns(intent)
        ):
            raise OrderExecutionError("Replacement requires a current, governed owner intent.")
        leg = intent.legs[0]
        if (
            leg.side != OrderSide.SELL
            or leg.quantity != self.position_for(leg.instrument_id)
            or leg.time_in_force != TimeInForce.GTC
            or leg.order_type not in (OrderType.STOP_MARKET, OrderType.MARKET)
        ):
            raise OrderExecutionError("Replacement requires a full-position carried exit.")
        stops = self.active_orders_snapshot(leg.instrument_id)
        if (
            len(stops) != 1
            or stops[0].side != OrderSide.SELL
            or stops[0].order_type != OrderType.STOP_MARKET
            or stops[0].updated_at_utc > at
        ):
            raise OrderExecutionError("Replacement requires one current protective stop.")
        old = stops[0]
        if old.stop_triggered:
            raise OrderExecutionError("A triggered stop cannot be replaced.")
        if (
            leg.stop_price is not None
            and old.stop_price is not None
            and leg.stop_price < old.stop_price
        ):
            raise OrderExecutionError("Replacement cannot loosen the protective stop.")
        machine = self._machines[old.order_id]
        snapshot = machine.snapshot_state()
        with self._admission_transaction(leg.instrument_id):
            try:
                self._cancel_order(old.order_id, at_utc=at, reason="GOVERNED_EXIT_REPLACEMENT")
                (order,) = self.submit_intent(intent, registry=registry, as_of_utc=at)
                if order.status == OrderStatus.REJECTED:
                    raise OrderExecutionError("Replacement rejected. Existing stop retained.")
                return order
            except Exception:
                machine.restore_state(snapshot)
                raise

    @_serialized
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
        if self._governed_policy is not None:
            raise OrderExecutionError("Governed protection uses a single reserved stop.")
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
        authorization: RiskDecision | None = None,
    ) -> tuple[SimulatedOrder, ...]:
        if self._governed_policy is not None:
            if any(leg.side == OrderSide.BUY for leg in intent.legs):
                if (
                    authorization is None
                    or authorization.status == DecisionStatus.REJECTED
                    or authorization.policy_sha256 != fingerprint(self._governed_policy)
                    or authorization.decided_at_utc != check_utc
                    or len(intent.legs) != 1
                    or authorization.quantity != intent.legs[0].quantity
                ):
                    raise OrderExecutionError("Missing current governed entry authorization.")
                if not self._governed_entry_ownership_clear(intent.legs[0].instrument_id):
                    raise OrderExecutionError("Governed entry requires verified flat ownership.")
            elif (
                not self._governed_owns(intent)
                or intent.legs[0].time_in_force != TimeInForce.GTC
                or intent.legs[0].order_type not in (OrderType.MARKET, OrderType.STOP_MARKET)
            ):
                raise OrderExecutionError(
                    "Governed exit requires verified ownership and a carried exit."
                )
        if self._loss_monitor is not None and any(leg.side == OrderSide.BUY for leg in intent.legs):
            reason = self._loss_entry_denial(check_utc, exact=True)
            if reason is not None:
                raise OrderExecutionError(f"Portfolio loss admission blocked: {reason.value}")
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
                elif not (
                    inst.is_tradable_on(as_of_date)
                    if self._governed_policy is None
                    else inst.trading_status_on(as_of_date, known_as_of_utc=check_utc)
                    == InstrumentTradingStatus.ACTIVE
                ):
                    status = inst.trading_status_on(
                        as_of_date,
                        known_as_of_utc=check_utc if self._governed_policy is not None else None,
                    )
                    rejection_reason = f"INSTRUMENT_NOT_TRADABLE:{status.value}"
                else:
                    try:
                        spec = inst.specification_on(
                            as_of_date,
                            known_as_of_utc=check_utc
                            if self._governed_policy is not None
                            else None,
                        )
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
        self._pretrade_buy_plans.pop(order.order_id, None)
        self._governed_entries.pop(order.order_id, None)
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

    @_serialized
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
        if (
            self._governed_policy is not None
            and machine is not None
            and machine.order.side == OrderSide.SELL
        ):
            raise OrderExecutionError("Governed sells require an atomic replacement.")
        return self._cancel_order(
            order_id,
            at_utc=at_utc,
            visible_at_utc=visible_at_utc,
            reason=reason,
        )

    def _cancel_order(
        self,
        order_id: str,
        *,
        at_utc: datetime,
        visible_at_utc: datetime | None = None,
        reason: str,
    ) -> SimulatedOrder:
        machine = self._machines.get(order_id)
        if machine is None:
            raise OrderExecutionError(f"Unknown order_id {order_id!r}.")
        vis = visible_at_utc or at_utc
        if self._loss_monitor is not None and self._accountant is not None:
            if min(at_utc, vis) < machine.order.updated_at_utc:
                raise OrderExecutionError(
                    "Governed cancellation cannot backdate an order transition."
                )
            book = self._accountant.snapshot_state()
            order_state = machine.snapshot_state()
            entry = self._governed_entries.get(order_id)
            plan = self._pretrade_buy_plans.get(order_id)
            try:
                cancelled = machine.cancel(at_utc=at_utc, visible_at_utc=vis, reason=reason)
                self._release_accountant_reservations_on_terminal(order=cancelled, at_utc=vis)
                if self._commit_fault_hook is not None:
                    self._fill_fault_hook("after_governed_cancellation")
            except Exception:
                self._accountant.restore_state(book)
                machine.restore_state(order_state)
                if entry is not None:
                    self._governed_entries[order_id] = entry
                if plan is not None:
                    self._pretrade_buy_plans[order_id] = plan
                self._entry_controls_faulted = True
                raise
        else:
            cancelled = machine.cancel(at_utc=at_utc, visible_at_utc=vis, reason=reason)
            self._release_accountant_reservations_on_terminal(order=cancelled, at_utc=vis)
        return cancelled

    @_serialized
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

    @_serialized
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
        if self._governed_policy is not None:
            at = batch.decision_time_utc
            if (
                (self._governed_cutoff is not None and at <= self._governed_cutoff)
                or any(bar.effective_availability_time_utc != at for bar in exec_bars)
                or len({bar.instrument_id for bar in exec_bars}) != len(exec_bars)
                or not exec_bars
            ):
                raise OrderExecutionError(
                    "Governed batches require a fresh common execution cutoff."
                )
            self._governed_cutoff = at
            observed_intraday_only = True

        if self._loss_monitor is not None and self._pending_buy_ids():
            at = batch.decision_time_utc
            reason = self._loss_entry_denial(at, exact=False)
            if self._protection_failures:
                self._cancel_protection_failure_buys(at)
            elif reason is not None:
                for order_id in self._pending_buy_ids():
                    self._cancel_blocked_entry(self._machines[order_id].order, at, reason)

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

        matching = None
        if self._governed_policy is not None and self._accountant is not None:
            ordered_bars = sorted(
                exec_bars, key=lambda bar: self._governed_bar_priority(bar, calendar)
            )
            marks: dict[str, MarketEvidence] = {}
            for entry in self._governed_entries.values():
                marks.update((row.market.instrument_id, row.market) for row in entry.position_risk)
                marks[entry.market.instrument_id] = entry.market
            initial = self._accountant.entry_risk_state()
            matching = _MatchingEvidence(initial, initial, marks)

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

            if self._governed_policy is not None and not self.accepts_governed_mark(bar, calendar):
                continue
            observe = self.protection_audit is not None and self.protection_audit.tracks(
                instrument_id
            )
            prior_orders = self.active_orders_snapshot(instrument_id) if observe else ()
            try:
                fills_on_bar = self._evaluate_instrument_bar(
                    instrument_id=instrument_id,
                    bar=bar,
                    calendar=calendar,
                    registry=registry,
                    observed_intraday_only=observed_intraday_only,
                    matching=matching,
                )
            except Exception:
                if self._governed_policy is not None:
                    self._entry_controls_faulted = True
                raise
            if observe and self.protection_audit is not None:
                instrument = registry.find(instrument_id)
                self.protection_audit.observe(
                    bar,
                    prior_orders,
                    fills_on_bar,
                    price_evidence=(
                        bar.is_complete
                        and instrument is not None
                        and (
                            instrument.is_tradable_on(bar_ist_date)
                            if self._governed_policy is None
                            else _governed_instrument_tradable(instrument, bar.bar_open_time_utc)
                        )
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
            if matching is not None and fills_on_bar and self._accountant is not None:
                matching = _MatchingEvidence(
                    matching.initial_state,
                    self._accountant.entry_risk_state(),
                    matching.marks,
                )
            batch_fills.extend(fills_on_bar)
            if self._protection_failures:
                self._recover_unprotected_exposure(bar, registry)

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

        if self._governed_policy is not None:
            self._record_governed_valuation(batch.decision_time_utc, exec_bars, calendar, registry)
        return tuple(batch_fills)

    def uses_loss_monitor(self, monitor: LossMonitor) -> bool:
        return self._loss_monitor is monitor

    def accepts_governed_mark(
        self,
        bar: CandleObservation,
        calendar: ExchangeCalendar,
        registry: InstrumentRegistry | None = None,
    ) -> bool:
        """Use the same verified raw interval for signal and accounting marks."""
        if registry is not None:
            instrument = registry.find(bar.instrument_id)
            if instrument is None or not _governed_instrument_tradable(
                instrument, bar.bar_open_time_utc
            ):
                return False
        day = bar.effective_availability_time_utc.astimezone(IST).date()
        limits = None if self._loss_monitor is None else self._loss_monitor.limits
        lag = bar.effective_availability_time_utc - bar.bar_close_time_utc
        return (
            limits is not None
            and timedelta(0) <= lag <= timedelta(seconds=limits.max_valuation_age_seconds)
            and bar.timeframe == self._policy.execution_timeframe
            and bar.adjustment_status == AdjustmentStatus.RAW
            and bar.is_complete
            and self._is_observed_replay_interval(bar, calendar, day)
            and 0
            < bar.low_scaled
            <= min(bar.open_scaled, bar.close_scaled)
            <= max(bar.open_scaled, bar.close_scaled)
            <= bar.high_scaled
        )

    @_serialized
    def finish_governed_entries(self, *, at: datetime) -> None:
        if self._governed_policy is None:
            raise OrderExecutionError("This simulator has no governed replay.")
        if self._protection_failures:
            self._cancel_protection_failure_buys(at)
        else:
            for order_id in self._pending_buy_ids():
                self.cancel_order(order_id, at_utc=at, reason="GOVERNED_REPLAY_ENDED")

    def _record_governed_valuation(
        self,
        at: datetime,
        bars: list[CandleObservation],
        calendar: ExchangeCalendar,
        registry: InstrumentRegistry,
    ) -> None:
        if self._accountant is None or self._loss_monitor is None:
            raise OrderExecutionError("Governed valuation requires the bound loss journal.")
        day = at.astimezone(IST).date()
        eligible = {
            bar.instrument_id: bar
            for bar in bars
            if self.accepts_governed_mark(bar, calendar, registry)
        }
        try:
            self._accountant.update_market_quotes(
                MarketValuationQuote(
                    instrument_id=name,
                    price=bar.close_decimal(),
                    observed_at_utc=at,
                )
                for name, bar in eligible.items()
            )
            entry = calendar.describe_date_as_of(day, known_as_of_utc=at).entry
            closing = (
                entry is not None
                and entry.session is not None
                and (entry.session.bounds_utc(day)[1] == at)
            )
            complete_close = all(
                position.instrument_id in eligible
                and eligible[position.instrument_id].bar_close_time_utc == at
                for position in self._accountant.position_ledger.open_positions()
            )
            snapshot = None if closing and not complete_close else self._loss_valuation(at)
            for failure in self._protection_failures.values():
                if failure.halt_state_sha256 is None and not failure.halt_retry_attempted:
                    failure.halt_retry_attempted = True
                    self._persist_protection_halt(failure, at)
            state = self._loss_monitor.observe(snapshot, at=at, calendar=calendar)
            if self._protection_failures:
                self._cancel_protection_failure_buys(at)
            elif state.admission.blocks_entries:
                self.cancel_loss_halt_buys(at=at)
            else:
                for order_id in self._pending_buy_ids():
                    self.cancel_order(order_id, at_utc=at, reason="GOVERNED_IOC_CUTOFF_ELAPSED")
        except Exception:
            self._entry_controls_faulted = True
            raise

    @_serialized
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
        profile = ExecutionProfile.LEGACY_EXPLORATORY
        if self._governed_policy is not None:
            profile = ExecutionProfile.FULLY_GOVERNED
        elif self._loss_monitor is not None or self._used_pretrade_checks:
            profile = ExecutionProfile.PARTIAL_RISK
        return ExecutionReport(
            schema_version="1.2.0" if self._protection_failures else "1.1.0",
            execution_profile=profile,
            protection_failures=self._protection_failure_evidence(observed_through_utc),
            entry_controls_faulted=self._entry_controls_faulted,
            final_orders=final_orders,
            fills=tuple(self._fills),
            audit_events=tuple(audit_events),
            diagnostics=diagnostics,
            protection=self.protection_audit.finalize(observed_through_utc)
            if self.protection_audit is not None and observed_through_utc is not None
            else None,
        )

    @_serialized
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
            or not (
                inst.is_tradable_on(bar_date)
                if self._governed_policy is None
                else _governed_instrument_tradable(inst, bar.bar_open_time_utc)
            )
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
        matching: _MatchingEvidence | None = None,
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
        failure = self._protection_failures.get(instrument_id)
        for machine in eligible:
            is_recovery = (
                failure is not None and failure.recovery_order_id == machine.order.order_id
            )
            if is_recovery and failure is not None and failure.recovery_failed:
                continue
            if machine.order.time_in_force == TimeInForce.GTC:
                specification = registry.get(instrument_id).specification_on(
                    bar.bar_open_time_utc.astimezone(IST).date(),
                    known_as_of_utc=bar.bar_open_time_utc
                    if self._governed_policy is not None
                    else None,
                )
                if (
                    specification.lot_size != machine.order.lot_size
                    or specification.tick_size != machine.order.tick_size
                ):
                    if is_recovery and failure is not None:
                        self._abort_recovery_fill(
                            failure, machine.order, bar.effective_availability_time_utc
                        )
                        continue
                    raise OrderExecutionError("Delivery carry order crossed a lot/tick revision.")
            cand, deferred = self._inspect_order_on_bar(
                machine=machine,
                bar=bar,
                managed_exits=observed_intraday_only,
            )
            if deferred:
                deferred_stop_limit_ids.add(machine.order.order_id)
            if cand is not None and (
                self._governed_policy is None
                or _governed_instrument_tradable(registry.get(instrument_id), cand.fill_time_utc)
            ):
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
            if order.status in TERMINAL_ORDER_STATUSES or (
                self._protection_failures and order.side == OrderSide.BUY
            ):
                continue
            recovery = (
                failure
                if failure is not None and failure.recovery_order_id == order.order_id
                else None
            )
            cand = candidates.get(order.order_id)
            if cand is None:
                continue
            if (
                self._governed_policy is not None
                and order.side == OrderSide.SELL
                and self._governed_owner(instrument_id) != (True, order.strategy_id)
            ):
                continue

            if self._accountant is not None and (
                cand.fill_time_utc.astimezone(IST).date()
                != bar.effective_availability_time_utc.astimezone(IST).date()
            ):
                raise OrderExecutionError(
                    "Cross-date fill recognition requires historical fee and settlement handling."
                )
            if (
                order.side == OrderSide.BUY
                and self._loss_monitor is not None
                and self._governed_policy is None
            ):
                if self._entry_controls_faulted:
                    continue
                loss_denial = self._loss_entry_denial(bar.bar_open_time_utc, exact=False)
                if loss_denial is not None:
                    self._cancel_blocked_entry(
                        order, bar.effective_availability_time_utc, loss_denial
                    )
                    continue

            governed_entry = self._governed_entries.get(order.order_id)
            authorized_qty = order.remaining_quantity
            if self._governed_policy is not None and order.side == OrderSide.BUY:
                authorized_qty, denial = self._governed_revalidation(
                    order,
                    governed_entry,
                    cand.fill_time_utc,
                    bar,
                    matching,
                    calendar,
                    registry,
                )
                if authorized_qty == 0:
                    self.cancel_order(
                        order.order_id, at_utc=bar.effective_availability_time_utc, reason=denial
                    )
                    continue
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

            desired_qty = authorized_qty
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
            if authorized_qty < order.remaining_quantity:
                note += "; governed revalidation reduced the eligible quantity"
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

            if (
                governed_entry is not None
                and not governed_entry.stop < exec_px <= governed_entry.bound
            ):
                self.cancel_order(
                    order.order_id,
                    at_utc=bar.effective_availability_time_utc,
                    reason="GOVERNED_ENTRY_PRICE_OUTSIDE_APPROVAL",
                )
                continue
            if self._accountant is not None and order.side == OrderSide.BUY:
                bar_date = bar.bar_open_time_utc.astimezone(IST).date()
                affordable = self._accountant.affordable_buy_quantity(
                    order_id=order.order_id,
                    instrument_id=instrument_id,
                    desired_quantity=desired_qty,
                    execution_price=exec_px,
                    lot_size=order.lot_size,
                    trading_date=bar_date,
                    reservation_only=governed_entry is not None,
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
                        reservation_only=governed_entry is not None,
                        _fault_injection_hook=self._fill_fault_hook,
                    )
                    if not outcome.accepted:
                        self._allocator.restore_budget(
                            instrument_id=instrument_id,
                            bar_open_time_utc=bar.bar_open_time_utc,
                            budget_remaining=alloc.bar_budget_before,
                        )
                        self._fill_seq_by_order[order.order_id] = next_seq - 1
                        if recovery is not None:
                            self._abort_recovery_fill(recovery, order, recognized_at)
                        continue
                    if self._commit_fault_hook is not None:
                        self._fill_fault_hook("before_machine_fill")
                    machine.apply_fill(fill)
                    if self._commit_fault_hook is not None:
                        self._fill_fault_hook("after_machine_fill")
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
                    if recovery is not None:
                        self._abort_recovery_fill(recovery, order, recognized_at)
                        continue
                    raise
            else:
                try:
                    if self._commit_fault_hook is not None:
                        self._fill_fault_hook("before_machine_fill")
                    machine.apply_fill(fill)
                    if self._commit_fault_hook is not None:
                        self._fill_fault_hook("after_machine_fill")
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
            if governed_entry is not None:
                self._install_governed_protection(fill, governed_entry, registry)
                if machine.order.status == OrderStatus.FILLED:
                    self._governed_entries.pop(order.order_id, None)
            if machine.order.status == OrderStatus.FILLED:
                self._pretrade_buy_plans.pop(order.order_id, None)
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
                and not (
                    self._loss_monitor is not None
                    and self._entry_controls_faulted
                    and order.side == OrderSide.BUY
                )
            ):
                reason = (
                    "IOC_STOP_LIMIT_DEFERRED_CANCELLED"
                    if order.order_id in deferred_stop_limit_ids
                    else "IOC_UNFILLED_REMAINDER_CANCELLED"
                )
                self.cancel_order(
                    order.order_id,
                    at_utc=bar.bar_close_time_utc,
                    visible_at_utc=bar.effective_availability_time_utc,
                    reason=reason,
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
