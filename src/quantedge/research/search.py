"""Bounded traversal of a mixed-radix search space."""

from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from math import gcd, prod
from random import Random
from typing import Literal

from quantedge.research.contracts import ExperimentSpec, TrialConfig


@dataclass(frozen=True)
class SearchEnd:
    reason: Literal["budget_reached", "space_exhausted", "budget_and_space_exhausted"]
    trials: int
    exhaustion: Literal["exhausted", "remaining", "unknown"] = "exhausted"


def plan(spec: ExperimentSpec) -> Iterator[TrialConfig | SearchEnd]:
    """Yield candidates and verify at most 32 extra positions after hitting the budget."""

    axes = spec.space.axes
    size = prod(len(axis.values) for axis in axes)
    start, stride = 0, 1
    if spec.algorithm == "random" and size > 1:
        rng = Random(spec.budget.seed)  # noqa: S311 - reproducible research sampling
        start, stride = rng.randrange(size), rng.randrange(1, size)
        while gcd(stride, size) != 1:
            stride = rng.randrange(1, size)
    emitted = 0
    budget_offset: int | None = None
    identity = spec.experiment_id
    for offset in range(size):
        if budget_offset is not None and offset - budget_offset > 32:
            yield SearchEnd("budget_reached", emitted, "unknown")
            return
        index = (start + stride * offset) % size
        parameters = []
        for axis in reversed(axes):
            index, position = divmod(index, len(axis.values))
            value = axis.value(position)
            parameters.append(
                (axis.name, axis.kind, str(value) if isinstance(value, Decimal) else value)
            )
        lookup = {name: str(value) for name, _, value in parameters}
        if any(
            Decimal(lookup[rule.left]) >= Decimal(lookup[rule.right])
            for rule in spec.space.less_than
        ):
            continue
        if budget_offset is not None:
            yield SearchEnd("budget_reached", emitted, "remaining")
            return
        yield TrialConfig(experiment_id=identity, parameters=tuple(reversed(parameters)))
        emitted += 1
        if emitted == spec.budget.max_trials:
            if not spec.space.less_than and offset + 1 < size:
                yield SearchEnd("budget_reached", emitted, "remaining")
                return
            budget_offset = offset
    if budget_offset is not None:
        yield SearchEnd("budget_and_space_exhausted", emitted)
    else:
        yield SearchEnd("space_exhausted", emitted)


def trials(spec: ExperimentSpec) -> Iterator[TrialConfig]:
    for event in plan(spec):
        if isinstance(event, TrialConfig):
            yield event
