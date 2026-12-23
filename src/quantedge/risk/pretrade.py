"""Pure pre-trade checks for single-leg long-only equity research orders."""

from datetime import timedelta
from decimal import Decimal, localcontext

from quantedge.core import ExecutionMode
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    InstrumentNotFoundError,
    InstrumentTradingStatus,
    InstrumentType,
)
from quantedge.market_data.candles import decimal_to_scaled_int64
from quantedge.market_data.exceptions import MarketDataError
from quantedge.portfolio.contracts import (
    INR_CURRENCY,
    ExecutionAtomicity,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    ProductType,
    TimeInForce,
    round_inr,
)
from quantedge.risk.contracts import (
    AccountState,
    CheckStatus,
    DecisionStatus,
    MarketEvidence,
    Reason,
    RiskCheck,
    RiskContext,
    RiskDecision,
    RiskPolicy,
    SizingAssessment,
    TradeProposal,
    fingerprint,
)
from quantedge.risk.sizing import QuoteBuyCash, size_entry


def _order_prices_valid(leg: OrderIntentLeg, tick: Decimal) -> bool:
    limit_required = leg.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT)
    trigger_required = leg.order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT)
    if (leg.limit_price is not None) != limit_required or (
        leg.stop_price is not None
    ) != trigger_required:
        return False
    if (
        leg.limit_price is not None
        and leg.stop_price is not None
        and (leg.limit_price > leg.stop_price)
    ):
        return False
    return all(
        _tick_aligned(price, tick)
        for price in (leg.limit_price, leg.stop_price)
        if price is not None
    )


def _tick_aligned(price: Decimal, tick: Decimal) -> bool:
    try:
        scaled_tick = decimal_to_scaled_int64(tick)
        return scaled_tick > 0 and price > 0 and decimal_to_scaled_int64(price) % scaled_tick == 0
    except MarketDataError:
        return False


def _account_reason(proposal: TradeProposal, context: RiskContext, policy: RiskPolicy) -> Reason:
    account = context.account
    if account is None:
        return Reason.MISSING_ACCOUNT
    if account.account_id != proposal.account_id or (
        account.instrument_id != proposal.intent.legs[0].instrument_id
    ):
        return Reason.MISMATCHED_ACCOUNT
    if max(account.available_at_utc, account.observed_at_utc) > context.decision_at_utc:
        return Reason.FUTURE_ACCOUNT
    if account.observed_at_utc > account.available_at_utc:
        return Reason.INCONSISTENT_ACCOUNT
    if context.decision_at_utc - account.observed_at_utc > timedelta(
        seconds=policy.max_account_age_seconds
    ):
        return Reason.STALE_ACCOUNT
    return Reason.OK


def _working_reason(proposal: TradeProposal, account: AccountState, *, sizing: bool) -> Reason:
    orders = account.working_orders
    if orders is None:
        return Reason.MISSING_WORKING_ORDERS
    if any(order.idempotency_key == proposal.intent.idempotency_key for order in orders):
        return Reason.DUPLICATE_ORDER
    leg = proposal.intent.legs[0]
    if leg.side == OrderSide.BUY and any(
        order.instrument_id == leg.instrument_id
        and (not sizing or (order.side == OrderSide.SELL and not order.verified_owner_stop))
        for order in orders
    ):
        return Reason.WORKING_ORDER_CONFLICT
    return Reason.OK


def _entry_reference(leg: OrderIntentLeg, market: MarketEvidence) -> Decimal:
    return leg.limit_price if leg.limit_price is not None else market.price


def _market_reason(
    market: MarketEvidence | None, instrument_id: str, context: RiskContext, policy: RiskPolicy
) -> Reason:
    if market is None:
        return Reason.MISSING_MARKET
    if max(market.available_at_utc, market.event_at_utc) > context.decision_at_utc:
        return Reason.FUTURE_MARKET
    if (
        market.instrument_id != instrument_id
        or market.adjustment_status != AdjustmentStatus.RAW
        or market.availability_source != AvailabilitySource.OBSERVED
        or market.available_at_utc < market.event_at_utc
    ):
        return Reason.INVALID_MARKET
    if context.decision_at_utc - market.event_at_utc > timedelta(
        seconds=policy.max_market_age_seconds
    ):
        return Reason.STALE_MARKET
    return Reason.OK


def _cash_reason(
    proposal: TradeProposal,
    context: RiskContext,
    account: AccountState,
    reference: Decimal,
) -> Reason:
    estimate = context.buy_reservation
    if account.available_cash is None or estimate is None:
        return Reason.MISSING_CASH_EVIDENCE
    intent = proposal.intent
    with localcontext() as ctx:
        ctx.prec = 50
        minimum = round_inr(reference * intent.legs[0].quantity)
    if (
        estimate.intent_sha256 != fingerprint(intent)
        or estimate.reference_price != reference
        or estimate.required_cash < minimum
    ):
        return Reason.INCONSISTENT_RESERVATION
    if estimate.required_cash > account.available_cash:
        return Reason.INSUFFICIENT_CASH
    return Reason.OK


def _exit_capacity(account: AccountState) -> tuple[Reason, int]:
    held, reserved, available = (
        account.held_quantity,
        account.reserved_sell_quantity,
        account.available_to_sell,
    )
    if held is None or reserved is None or available is None:
        return Reason.MISSING_INVENTORY, 0
    if reserved > held or available > held - reserved:
        return Reason.INCONSISTENT_ACCOUNT, 0
    # Check that working sells are actually backed by the reported accounting reservations.
    # Availability comes from the accountant, so existing reservations are never subtracted twice.
    standalone = 0
    groups: dict[str, int] = {}
    for order in account.working_orders or ():
        if order.side == OrderSide.SELL and order.instrument_id == account.instrument_id:
            if order.reservation_group is None:
                standalone += order.remaining_quantity
            else:
                group = order.reservation_group
                groups[group] = max(groups.get(group, 0), order.remaining_quantity)
    if standalone + sum(groups.values()) > reserved:
        return Reason.INCONSISTENT_RESERVATION, 0
    return Reason.OK, available


def evaluate_pretrade(
    proposal: TradeProposal,
    policy: RiskPolicy,
    context: RiskContext,
    *,
    quote_buy_cash: QuoteBuyCash | None = None,
) -> RiskDecision:
    """Evaluate without reservations or mutation using an optional read-only cash quotation."""
    checks: list[RiskCheck] = []

    def check(name: str, reason: Reason) -> bool:
        checks.append(
            RiskCheck(
                check=name,
                status=CheckStatus.PASSED if reason == Reason.OK else CheckStatus.FAIL,
                reason=reason,
            )
        )
        return reason == Reason.OK

    def decision(
        status: DecisionStatus = DecisionStatus.REJECTED,
        quantity: int = 0,
        assessment: SizingAssessment | None = None,
    ) -> RiskDecision:
        return RiskDecision(
            schema_version=policy.schema_version,
            status=status,
            decided_at_utc=context.decision_at_utc,
            proposal_sha256=fingerprint(proposal),
            policy_sha256=fingerprint(policy),
            context_sha256=fingerprint(context),
            quantity=quantity,
            checks=tuple(checks),
            sizing=assessment,
        )

    intent = proposal.intent
    if not check(
        "mode",
        Reason.OK
        if (intent.execution_mode == ExecutionMode.BACKTEST and policy.mode == "backtest")
        else Reason.UNSUPPORTED_MODE,
    ):
        return decision()
    if not check(
        "intent",
        Reason.OK
        if (
            len(intent.legs) == 1
            and intent.execution_atomicity == ExecutionAtomicity.INDEPENDENT
            and intent.estimated_margin_required == 0
            and intent.schema_version in ("1.0.0", "1.1.0")
        )
        else Reason.UNSUPPORTED_INTENT,
    ):
        return decision()
    if not check(
        "intent_time",
        Reason.OK
        if (
            intent.event_time_utc <= intent.processing_time_utc <= context.decision_at_utc
            and intent.earliest_executable_time_utc >= intent.processing_time_utc
        )
        else Reason.FUTURE_INTENT,
    ):
        return decision()
    leg = intent.legs[0]
    buying = leg.side == OrderSide.BUY
    sizing = policy.sizing if buying else None
    if not check(
        "order_support",
        Reason.UNSUPPORTED_INTENT
        if (
            (buying and leg.order_type not in (OrderType.MARKET, OrderType.LIMIT))
            or (
                leg.time_in_force == TimeInForce.GTC
                and (
                    buying
                    or intent.product_type != ProductType.DELIVERY
                    or leg.order_type not in (OrderType.MARKET, OrderType.STOP_MARKET)
                )
            )
        )
        else Reason.OK,
    ):
        return decision()
    evidence = context.instrument
    if evidence is None:
        check("instrument", Reason.MISSING_INSTRUMENT)
        return decision()
    if evidence.available_at_utc > context.decision_at_utc:
        check("instrument", Reason.FUTURE_INSTRUMENT)
        return decision()
    instrument = evidence.instrument
    if instrument.instrument_id != leg.instrument_id:
        check("instrument", Reason.MISMATCHED_INSTRUMENT)
        return decision()
    trading_date = context.decision_at_utc.astimezone(IST).date()
    if (
        instrument.instrument_type != InstrumentType.EQUITY
        or instrument.currency != INR_CURRENCY
        or instrument.trading_status_on(trading_date, known_as_of_utc=context.decision_at_utc)
        != InstrumentTradingStatus.ACTIVE
    ):
        check("instrument", Reason.INSTRUMENT_NOT_TRADABLE)
        return decision()
    try:
        specification = instrument.specification_on(
            trading_date, known_as_of_utc=context.decision_at_utc
        )
    except InstrumentNotFoundError:
        check("instrument", Reason.MISSING_SPECIFICATION)
        return decision()
    if not check(
        "instrument",
        Reason.OK
        if (specification.is_tradable and specification.contract_multiplier == 1)
        else Reason.INSTRUMENT_NOT_TRADABLE,
    ):
        return decision()
    if not check(
        "tick_size",
        Reason.OK
        if _tick_aligned(specification.tick_size, specification.tick_size)
        else Reason.INVALID_ORDER_PRICES,
    ):
        return decision()
    if not check(
        "quantity",
        Reason.OK
        if (
            0 < leg.quantity <= 2**63 - 1
            and (sizing is not None or leg.quantity % specification.lot_size == 0)
        )
        else Reason.INVALID_QUANTITY,
    ):
        return decision()
    if not check(
        "order_prices",
        Reason.OK
        if (_order_prices_valid(leg, specification.tick_size))
        else Reason.INVALID_ORDER_PRICES,
    ):
        return decision()
    account = context.account
    if not check("account", _account_reason(proposal, context, policy)) or account is None:
        return decision()
    if not check("working_orders", _working_reason(proposal, account, sizing=sizing is not None)):
        return decision()
    reason, capacity = _exit_capacity(account)
    if not check("inventory_evidence", reason):
        return decision()
    if buying:
        if policy.loss is not None:
            loss = context.loss
            if loss is None:
                check("portfolio_loss", Reason.LOSS_EVIDENCE_MISSING)
                return decision()
            if (
                loss.policy_sha256 != fingerprint(policy)
                or loss.portfolio_id != account.portfolio_id
            ):
                check("portfolio_loss", Reason.LOSS_POLICY_MISMATCH)
                return decision()
            if loss.evaluated_at_utc > context.decision_at_utc or (
                not loss.blocks_entries and loss.evaluated_at_utc != context.decision_at_utc
            ):
                check("portfolio_loss", Reason.LOSS_EVIDENCE_STALE)
                return decision()
            if loss.blocks_entries:
                check("portfolio_loss", loss.reason)
                return decision()
            checks.append(
                RiskCheck(check="portfolio_loss", status=CheckStatus.PASSED, reason=loss.reason)
            )
        market = context.market
        if (
            not check("market", _market_reason(market, leg.instrument_id, context, policy))
            or market is None
        ):
            return decision()
        reference = _entry_reference(leg, market)
        stop = proposal.protective_stop
        if (
            not check(
                "protective_stop",
                Reason.OK
                if (
                    stop is not None
                    and 0 < stop < min(reference, market.price)
                    and _tick_aligned(stop, specification.tick_size)
                )
                else Reason.INVALID_PROTECTIVE_STOP,
            )
            or stop is None
        ):
            return decision()
        if sizing is not None:
            if (policy.concentration is not None or policy.allocation is not None) and not check(
                "risk_context_version",
                Reason.OK
                if context.schema_version == policy.schema_version
                else Reason.UNSUPPORTED_INTENT,
            ):
                return decision()
            quantity, assessment = size_entry(
                quantity=leg.quantity,
                lot=specification.lot_size,
                stop=stop,
                reference=reference,
                market=market,
                account=account,
                context=context,
                limits=sizing,
                concentration=policy.concentration,
                allocation=policy.allocation,
                intent=intent,
                quote=quote_buy_cash,
                valid_mark=lambda mark: (
                    _market_reason(mark, mark.instrument_id, context, policy) == Reason.OK
                ),
                checks=checks,
            )
            if quantity == 0:
                return decision(assessment=assessment)
            status = DecisionStatus.APPROVED if quantity == leg.quantity else DecisionStatus.REDUCED
            return decision(status, quantity, assessment)
        if not check("cash", _cash_reason(proposal, context, account, reference)):
            return decision()
        return decision(DecisionStatus.APPROVED, leg.quantity)

    for name in ("market", "cash"):
        checks.append(
            RiskCheck(
                check=name,
                status=CheckStatus.SKIPPED,
                reason=Reason.NOT_REQUIRED_FOR_EXIT,
            )
        )
    if not check(
        "protective_stop",
        Reason.OK if proposal.protective_stop is None else (Reason.INVALID_PROTECTIVE_STOP),
    ):
        return decision()
    if leg.quantity <= capacity:
        check("inventory", Reason.OK)
        return decision(DecisionStatus.APPROVED, leg.quantity)
    reduced = capacity - capacity % specification.lot_size
    if policy.allow_exit_reduction and reduced:
        checks.append(
            RiskCheck(
                check="inventory",
                status=CheckStatus.REDUCE,
                reason=Reason.REDUCED_TO_AVAILABLE_LOTS,
            )
        )
        return decision(DecisionStatus.REDUCED, reduced)
    check("inventory", Reason.INSUFFICIENT_INVENTORY)
    return decision()
