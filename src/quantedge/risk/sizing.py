"""Deterministic cash-equity exposure and whole-lot buy sizing."""

from collections.abc import Callable
from dataclasses import dataclass
from decimal import Context, Decimal, getcontext, localcontext

from quantedge.portfolio.contracts import OrderIntent, OrderSide, round_inr
from quantedge.risk.allocation import allocation_usage
from quantedge.risk.concentration import Headroom, concentration_headrooms
from quantedge.risk.contracts import (
    AccountState,
    AllocationLimits,
    CashQuote,
    CheckStatus,
    ConcentrationLimits,
    MarketEvidence,
    Reason,
    RiskCheck,
    RiskContext,
    SizingAssessment,
    SizingLimits,
)

# Trusted read-only quote capability for this proposal. For positive quantities the
# accountant's reserve is non-decreasing, including schedules with capped fees.
type QuoteBuyCash = Callable[[int], Decimal | None]


class _CashEvidenceError(ValueError):
    def __init__(self, reason: Reason) -> None:
        super().__init__(reason.value)
        self.reason = reason


@dataclass(frozen=True)
class _ExposureTotals:
    equity: Decimal
    held_gross: Decimal
    pending_gross: Decimal
    instrument_exposure: Decimal
    open_planned_risk: Decimal
    pending_planned_risk: Decimal
    notionals: dict[str, Decimal]


def _exposure_totals(
    context: RiskContext,
    account: AccountState,
    market: MarketEvidence,
    valid_mark: Callable[[MarketEvidence], bool],
) -> tuple[_ExposureTotals | None, Reason]:
    evidence = context.exposure
    if evidence is None:
        return None, Reason.MISSING_EXPOSURE
    if (
        account.available_cash
        != evidence.cash_balance - evidence.reserved_cash - evidence.unsettled_cash
    ):
        return None, Reason.INCONSISTENT_EXPOSURE

    instrument = market.instrument_id
    held_equity = held_gross = pending_gross = instrument_value = open_risk = pending_risk = (
        Decimal(0)
    )
    held_quantity = 0
    notionals: dict[str, Decimal] = {}
    for position in evidence.positions:
        mark = position.market
        if not valid_mark(mark) or (mark.instrument_id == instrument and mark != market):
            return None, Reason.INVALID_OPEN_POSITION_MARK
        if (
            position.protective_stop is None
            or position.protective_stop >= mark.price
            or position.stop_available_at_utc is None
            or position.stop_available_at_utc > context.decision_at_utc
        ):
            return None, Reason.UNKNOWN_OPEN_POSITION_RISK
        value = mark.price * position.quantity
        notionals[mark.instrument_id] = value
        held_gross += value
        held_equity += round_inr(value)
        open_risk += (mark.price - position.protective_stop) * position.quantity
        if mark.instrument_id == instrument:
            held_quantity = position.quantity
            instrument_value += value

    if held_quantity != account.held_quantity:
        return None, Reason.INCONSISTENT_EXPOSURE

    working = {
        order.order_id: order
        for order in account.working_orders or ()
        if order.side == OrderSide.BUY
    }
    plans = {plan.order_id: plan for plan in evidence.pending_buys}
    if working.keys() - plans.keys():
        return None, Reason.MISSING_PENDING_BUY_RISK
    if plans.keys() != working.keys():
        return None, Reason.INCONSISTENT_EXPOSURE
    reserved = Decimal(0)
    for order_id, plan in plans.items():
        order = working[order_id]
        value = plan.entry_bound * order.remaining_quantity
        if plan.protective_stop >= plan.entry_bound:
            return None, Reason.MISSING_PENDING_BUY_RISK
        if plan.reserved_cash <= 0 or plan.reserved_cash < round_inr(value):
            return None, Reason.INCONSISTENT_RESERVATION
        reserved += plan.reserved_cash
        notionals[order.instrument_id] = notionals.get(order.instrument_id, Decimal(0)) + value
        pending_gross += value
        pending_risk += (plan.entry_bound - plan.protective_stop) * order.remaining_quantity
        if order.instrument_id == instrument:
            instrument_value += value

    equity = evidence.cash_balance + held_equity
    if reserved != evidence.reserved_cash or equity <= 0:
        return None, Reason.INCONSISTENT_EXPOSURE
    return (
        _ExposureTotals(
            equity, held_gross, pending_gross, instrument_value, open_risk, pending_risk, notionals
        ),
        Reason.OK,
    )


def _check_limit(name: str, reason: Reason, maximum: int, requested: int) -> RiskCheck:
    if maximum < requested:
        status = CheckStatus.REDUCE if maximum else CheckStatus.FAIL
        return RiskCheck(check=name, status=status, reason=reason)
    return RiskCheck(check=name, status=CheckStatus.PASSED, reason=Reason.OK)


def size_entry(
    *,
    quantity: int,
    lot: int,
    stop: Decimal,
    reference: Decimal,
    market: MarketEvidence,
    account: AccountState,
    context: RiskContext,
    limits: SizingLimits,
    concentration: ConcentrationLimits | None,
    allocation: AllocationLimits | None,
    intent: OrderIntent,
    quote: QuoteBuyCash | None,
    valid_mark: Callable[[MarketEvidence], bool],
    checks: list[RiskCheck],
) -> tuple[int, SizingAssessment | None]:
    """Size up to the requested quantity with fixed precision and bounded fee probes."""
    quote_context = getcontext().copy()
    with localcontext() as ctx:
        ctx.prec = 80
        return _size_entry(
            quantity,
            lot,
            stop,
            reference,
            market,
            account,
            context,
            limits,
            concentration,
            allocation,
            intent,
            quote,
            quote_context,
            valid_mark,
            checks,
        )


def _size_entry(
    quantity: int,
    lot: int,
    stop: Decimal,
    reference: Decimal,
    market: MarketEvidence,
    account: AccountState,
    context: RiskContext,
    limits: SizingLimits,
    concentration: ConcentrationLimits | None,
    allocation: AllocationLimits | None,
    intent: OrderIntent,
    quote: QuoteBuyCash | None,
    quote_context: Context,
    valid_mark: Callable[[MarketEvidence], bool],
    checks: list[RiskCheck],
) -> tuple[int, SizingAssessment | None]:
    bound = context.entry_bound
    if bound is None or bound < reference:
        checks.append(
            RiskCheck(
                check="entry_bound", status=CheckStatus.FAIL, reason=Reason.INVALID_ENTRY_BOUND
            )
        )
        return 0, None
    cash = account.available_cash
    if quote is None or cash is None:
        checks.append(
            RiskCheck(check="cash", status=CheckStatus.FAIL, reason=Reason.MISSING_CASH_EVIDENCE)
        )
        return 0, None
    totals, reason = _exposure_totals(context, account, market, valid_mark)
    checks.append(
        RiskCheck(
            check="exposure_evidence",
            status=CheckStatus.PASSED if totals is not None else CheckStatus.FAIL,
            reason=reason,
        )
    )
    if totals is None:
        return 0, None

    distance = bound - stop
    unit_exposure = max(bound, market.price)
    equity = totals.equity
    quotes: dict[int, CashQuote] = {}
    group_headrooms: list[Headroom] = []
    group_assessment = None
    if concentration is not None:
        group_headrooms, group_assessment, reason = concentration_headrooms(
            concentration, context, market.instrument_id, totals.notionals, equity, unit_exposure
        )
        if reason != Reason.OK:
            checks.append(
                RiskCheck(check="concentration_evidence", status=CheckStatus.FAIL, reason=reason)
            )
            return 0, None

    allocated = None
    if allocation is not None:
        allocated, reason = allocation_usage(allocation, context, account, intent, equity)
        if allocated is None:
            checks.append(
                RiskCheck(check="allocation_evidence", status=CheckStatus.FAIL, reason=reason)
            )
            return 0, None
        group_headrooms.extend(
            (
                (
                    "strategy_risk",
                    Reason.STRATEGY_PLANNED_RISK_LIMIT,
                    allocated.strategy_planned_risk_remaining,
                    distance,
                ),
                (
                    "group_risk",
                    Reason.GROUP_PLANNED_RISK_LIMIT,
                    allocated.group_planned_risk_remaining,
                    distance,
                ),
            )
        )

    def assessment() -> SizingAssessment:
        return SizingAssessment(
            equity=equity,
            held_gross=totals.held_gross,
            pending_gross=totals.pending_gross,
            instrument_exposure=totals.instrument_exposure,
            open_planned_risk=totals.open_planned_risk,
            pending_planned_risk=totals.pending_planned_risk,
            entry_risk_per_share=distance,
            entry_exposure_per_share=unit_exposure,
            cash_quotes=tuple(quotes.values()),
            concentration=group_assessment,
            allocation=allocated,
        )

    rounded = quantity // lot * lot
    checks.append(_check_limit("lot_size", Reason.ENTRY_LOT_ROUNDING, rounded, quantity))
    if not rounded:
        return 0, assessment()

    headrooms = (
        ("trade_risk", Reason.TRADE_RISK_LIMIT, equity * limits.max_trade_risk_fraction, distance),
        (
            "instrument_exposure",
            Reason.INSTRUMENT_EXPOSURE_LIMIT,
            equity * limits.max_instrument_exposure_fraction - totals.instrument_exposure,
            unit_exposure,
        ),
        (
            "gross_exposure",
            Reason.GROSS_EXPOSURE_LIMIT,
            equity * limits.max_gross_exposure_fraction - totals.held_gross - totals.pending_gross,
            unit_exposure,
        ),
        (
            "combined_risk",
            Reason.COMBINED_OPEN_RISK_LIMIT,
            equity * limits.max_open_risk_fraction
            - totals.open_planned_risk
            - totals.pending_planned_risk,
            distance,
        ),
    )
    maximum = rounded
    for name, limit_reason, headroom, unit in (*headrooms, *group_headrooms):
        cap = int(max(Decimal(0), headroom) // (unit * lot)) * lot
        checks.append(_check_limit(name, limit_reason, cap, rounded))
        if not cap:
            return 0, assessment()
        maximum = min(maximum, cap)

    failed_quotes: dict[int, Reason] = {}

    def affordable(lots: int) -> bool:
        shares = lots * lot
        # The quote uses the accountant's arithmetic context, not the evaluator's wider context.
        with localcontext(quote_context):
            estimate = quote(shares)
        if estimate is None:
            raise _CashEvidenceError(Reason.MISSING_CASH_EVIDENCE)
        record = CashQuote(quantity=shares, required_cash=estimate)
        quotes[shares] = record
        consideration = round_inr(bound * shares)
        if consideration <= 0 or record.required_cash < consideration:
            raise _CashEvidenceError(Reason.INCONSISTENT_RESERVATION)
        reason = Reason.OK
        if record.required_cash > cash:
            reason = Reason.INSUFFICIENT_CASH
        elif allocated is not None:
            capital = max(record.required_cash, unit_exposure * shares)
            if record.required_cash > cash - allocated.minimum_cash_reserve:
                reason = Reason.MINIMUM_CASH_RESERVE
            elif capital > allocated.strategy_capital_remaining:
                reason = Reason.STRATEGY_CAPITAL_LIMIT
            elif capital > allocated.group_capital_remaining:
                reason = Reason.GROUP_CAPITAL_LIMIT
        if reason != Reason.OK:
            failed_quotes[shares] = reason
        return reason == Reason.OK

    best = 0
    try:
        high = maximum // lot
        if affordable(high):
            best = high
        else:
            low = 1
            high -= 1
            while low <= high:
                mid = (low + high) // 2
                if affordable(mid):
                    best = mid
                    low = mid + 1
                else:
                    high = mid - 1
    except ValueError as exc:
        reason = (
            exc.reason if isinstance(exc, _CashEvidenceError) else Reason.INCONSISTENT_RESERVATION
        )
        checks.append(RiskCheck(check="cash", status=CheckStatus.FAIL, reason=reason))
        return 0, assessment()
    authorized = best * lot
    cash_reason = failed_quotes[authorized + lot] if authorized < maximum else Reason.OK
    checks.append(_check_limit("cash", cash_reason, authorized, maximum))
    return authorized, assessment()
