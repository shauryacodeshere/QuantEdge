"""Static strategy and product-group allocation from reconciled long exposure."""

from collections import Counter
from decimal import Decimal

from quantedge.portfolio.contracts import OrderIntent, OrderSide
from quantedge.risk.contracts import (
    AccountState,
    AllocationAssessment,
    AllocationLimits,
    Reason,
    RiskContext,
)


def allocation_usage(
    policy: AllocationLimits,
    context: RiskContext,
    account: AccountState,
    intent: OrderIntent,
    equity: Decimal,
) -> tuple[AllocationAssessment | None, Reason]:
    budgets = {row.strategy_id: row for row in policy.strategies}
    budget = budgets.get(intent.strategy_id)
    if budget is None:
        return None, Reason.UNKNOWN_STRATEGY_ALLOCATION
    if intent.product_type != budget.product_type:
        return None, Reason.STRATEGY_PRODUCT_MISMATCH
    evidence, exposure = context.allocation, context.exposure
    if evidence is None or exposure is None:
        return None, Reason.MISSING_STRATEGY_ATTRIBUTION

    held = {row.market.instrument_id: row for row in exposure.positions}
    working = {
        row.order_id: row for row in account.working_orders or () if row.side == OrderSide.BUY
    }
    pending = {row.order_id: row for row in exposure.pending_buys}
    quantities: Counter[str] = Counter()
    owners_pending = {row.order_id for row in evidence.pending_buys}
    if working.keys() - owners_pending:
        return None, Reason.MISSING_STRATEGY_ATTRIBUTION
    if owners_pending - working.keys():
        return None, Reason.INCONSISTENT_STRATEGY_ATTRIBUTION

    strategy_capital = strategy_risk = group_capital = group_risk = Decimal(0)

    def add_usage(strategy: str, capital: Decimal, risk: Decimal) -> None:
        nonlocal strategy_capital, strategy_risk, group_capital, group_risk
        if strategy == intent.strategy_id:
            strategy_capital += capital
            strategy_risk += risk
        if budgets[strategy].product_type == budget.product_type:
            group_capital += capital
            group_risk += risk

    for row in evidence.holdings:
        owner = budgets.get(row.strategy_id)
        position = held.get(row.instrument_id)
        if owner is None or position is None or owner.product_type != row.product_type:
            return None, Reason.INCONSISTENT_STRATEGY_ATTRIBUTION
        stop = row.owner_stop if row.owner_stop is not None else position.protective_stop
        if stop is None:
            return None, Reason.UNKNOWN_OPEN_POSITION_RISK
        quantities[row.instrument_id] += row.quantity
        add_usage(
            row.strategy_id,
            position.market.price * row.quantity,
            max(Decimal(0), position.market.price - stop) * row.quantity,
        )
    if any(quantities[name] > position.quantity for name, position in held.items()):
        return None, Reason.INCONSISTENT_STRATEGY_ATTRIBUTION
    if any(quantities[name] < position.quantity for name, position in held.items()):
        return None, Reason.MISSING_STRATEGY_ATTRIBUTION
    for pending_owner in evidence.pending_buys:
        owner = budgets.get(pending_owner.strategy_id)
        if owner is None or owner.product_type != pending_owner.product_type:
            return None, Reason.INCONSISTENT_STRATEGY_ATTRIBUTION
        quantity = working[pending_owner.order_id].remaining_quantity
        plan = pending[pending_owner.order_id]
        add_usage(
            pending_owner.strategy_id,
            max(plan.reserved_cash, plan.entry_bound * quantity),
            (plan.entry_bound - plan.protective_stop) * quantity,
        )

    group = policy.group(budget.product_type)
    return AllocationAssessment(
        strategy_id=budget.strategy_id,
        product_type=budget.product_type,
        strategy_capital_used=strategy_capital,
        strategy_planned_risk_used=strategy_risk,
        group_capital_used=group_capital,
        group_planned_risk_used=group_risk,
        strategy_capital_remaining=equity * budget.capital_fraction - strategy_capital,
        strategy_planned_risk_remaining=equity * budget.planned_risk_fraction - strategy_risk,
        group_capital_remaining=equity * group.capital_fraction - group_capital,
        group_planned_risk_remaining=equity * group.planned_risk_fraction - group_risk,
        minimum_cash_reserve=equity * policy.minimum_cash_fraction,
    ), Reason.OK
