"""Hard constraints and the deterministic first Pareto front."""

from collections.abc import Iterable
from decimal import Decimal

from quantedge.analytics import PerformanceReport
from quantedge.analytics.contracts import MetricResult
from quantedge.research.contracts import ExperimentSpec, HardConstraint, Metric


def metric_evidence(report: PerformanceReport) -> dict[Metric, MetricResult]:
    return {
        Metric.NET_RETURN: report.returns.total_return,
        Metric.DRAWDOWN: report.drawdown.maximum_fraction,
        Metric.SHARPE: report.risk.sharpe,
        Metric.SORTINO: report.risk.sortino,
        Metric.TURNOVER: report.exposure.turnover,
        Metric.COSTS: report.costs.transaction_costs,
        Metric.CLOSED_TRADES: report.trades.completed,
    }


def _value(metric: Metric, evidence: MetricResult) -> Decimal | None:
    value = evidence.value if evidence.status == "valid" else None
    return abs(value) if metric == Metric.DRAWDOWN and value is not None else value


def constraint_passes(rule: HardConstraint, evidence: MetricResult) -> bool:
    value = _value(rule.metric, evidence)
    if value is None:
        return False
    return value >= rule.threshold if rule.operator == "at_least" else value <= rule.threshold


def score(spec: ExperimentSpec, report: PerformanceReport) -> tuple[Decimal, ...] | None:
    metrics = metric_evidence(report)
    if any(not constraint_passes(rule, metrics[rule.metric]) for rule in spec.constraints):
        return None
    points = []
    for objective in spec.objectives:
        value = _value(objective.metric, metrics[objective.metric])
        if value is None:
            return None
        points.append(value if objective.direction == "maximize" else value.copy_negate())
    return tuple(points)


def dominates(left: tuple[Decimal, ...], right: tuple[Decimal, ...]) -> bool:
    pairs = tuple(zip(left, right, strict=True))
    return all(a >= b for a, b in pairs) and any(a > b for a, b in pairs)


def pareto_front(rows: Iterable[tuple[str, tuple[Decimal, ...]]]) -> tuple[str, ...]:
    front: dict[str, tuple[Decimal, ...]] = {}
    for name, point in rows:
        if any(dominates(other, point) for other in front.values()):
            continue
        front = {key: other for key, other in front.items() if not dominates(point, other)}
        front[name] = point
    return tuple(sorted(front))


def non_dominated_sort(
    rows: Iterable[tuple[str, tuple[Decimal, ...]]],
) -> tuple[tuple[str, ...], ...]:
    """Return successive Pareto fronts, with deterministic ordering within each front."""
    remaining = dict(rows)
    fronts = []
    while remaining:
        front = pareto_front(remaining.items())
        fronts.append(front)
        for name in front:
            del remaining[name]
    return tuple(fronts)
