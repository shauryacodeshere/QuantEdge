"""Immutable Phase 3E.1 search and evaluation contracts."""

from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)

from quantedge.analytics.contracts import AnalyticsConfig
from quantedge.backtesting.contracts import BacktestConfig, SourceIdentityRecord
from quantedge.backtesting.fingerprints import digest

Hash = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class Contract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)


class Axis(Contract):
    name: str = Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_]*$")
    kind: Literal["integer", "decimal", "categorical", "boolean"]
    values: tuple[StrictBool | StrictInt | StrictStr | Decimal, ...] = Field(min_length=1)

    @field_validator("values", mode="before")
    @classmethod
    def no_coercion(cls, values: object) -> object:
        if not isinstance(values, (list, tuple)) or any(
            type(value) not in (int, bool, str, Decimal) for value in values
        ):
            raise ValueError("Candidates require explicit discrete scalar values.")
        return values

    @model_validator(mode="after")
    def typed(self) -> "Axis":
        types: dict[str, type | tuple[type, ...]] = {
            "integer": int,
            "decimal": (Decimal, str),
            "categorical": str,
            "boolean": bool,
        }
        raw = self.values
        if any(
            not isinstance(value, types[self.kind])
            or (self.kind == "integer" and type(value) is not int)
            for value in raw
        ):
            raise ValueError("Candidate types must match the axis.")
        if self.kind == "decimal":
            from decimal import InvalidOperation

            try:
                raw = tuple(Decimal(str(value)) for value in raw)
            except InvalidOperation as exc:
                raise ValueError("Invalid decimal candidate.") from exc
            if any(
                not value.is_finite()
                or abs(value.adjusted()) > 1000
                or len(value.as_tuple().digits) > 1000
                for value in raw
                if isinstance(value, Decimal)
            ):
                raise ValueError("Decimal candidates must be finite.")
            # Strip representational zeros without rounding under the ambient context.
            raw = tuple(
                (
                    format(value, "f").rstrip("0").rstrip(".")
                    if "." in format(value, "f")
                    else format(value, "f")
                )
                if value != 0
                else "0"
                for value in raw
            )
        if len(set(raw)) != len(raw) or (
            self.kind == "categorical" and any(not str(value).strip() for value in raw)
        ):
            raise ValueError("Candidates must be unique and nonblank.")
        object.__setattr__(self, "values", raw)
        return self

    def value(self, offset: int) -> bool | int | str | Decimal:
        value = self.values[offset]
        return Decimal(str(value)) if self.kind == "decimal" else value


class LessThan(Contract):
    left: str
    right: str


class SearchSpace(Contract):
    axes: tuple[Axis, ...] = Field(min_length=1)
    less_than: tuple[LessThan, ...] = ()

    @model_validator(mode="after")
    def check_axes(self) -> "SearchSpace":
        kinds = {axis.name: axis.kind for axis in self.axes}
        if len(kinds) != len(self.axes):
            raise ValueError("Duplicate axis.")
        for rule in self.less_than:
            if rule.left == rule.right or any(
                kinds.get(name) not in {"integer", "decimal"} for name in (rule.left, rule.right)
            ):
                raise ValueError("Less-than rules require distinct numeric axes.")
        if len({(rule.left, rule.right) for rule in self.less_than}) != len(self.less_than):
            raise ValueError("Duplicate cross-parameter rule.")
        object.__setattr__(self, "axes", tuple(sorted(self.axes, key=lambda axis: axis.name)))
        object.__setattr__(
            self,
            "less_than",
            tuple(sorted(self.less_than, key=lambda rule: (rule.left, rule.right))),
        )
        return self


class Metric(StrEnum):
    NET_RETURN = "net_return"
    DRAWDOWN = "maximum_drawdown"
    SHARPE = "sharpe"
    SORTINO = "sortino"
    TURNOVER = "turnover"
    COSTS = "transaction_costs"
    CLOSED_TRADES = "closed_trades"


class Objective(Contract):
    metric: Metric
    direction: Literal["maximize", "minimize"]


class HardConstraint(Contract):
    metric: Metric
    operator: Literal["at_least", "at_most"]
    threshold: Decimal


class Budget(Contract):
    max_trials: int = Field(strict=True, ge=1, le=100_000)
    seed: int = Field(default=0, strict=True, ge=0, le=2**63 - 1)
    max_attempts: int = Field(default=2, strict=True, ge=1, le=20)


class ExperimentSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    algorithm_version: Literal["1.0"] = "1.0"
    name: str = Field(min_length=1)
    algorithm: Literal["grid", "random"]
    space: SearchSpace
    budget: Budget
    objectives: tuple[Objective, ...] = Field(min_length=1)
    constraints: tuple[HardConstraint, ...] = ()
    replay: BacktestConfig
    analytics: AnalyticsConfig = Field(default_factory=AnalyticsConfig)
    dataset_sha256: Hash
    reference_snapshot_id: str | None = None
    reference_sha256: Hash | None = None
    implementation: SourceIdentityRecord
    base_parameters_sha256: Hash
    replay_inputs_sha256: Hash
    benchmark_sha256: Hash | None = None

    @model_validator(mode="after")
    def check_comparison(self) -> "ExperimentSpec":
        if not self.replay.accounting_policy or not self.replay.execution_policy:
            raise ValueError("Experiments require explicit accounting and execution policies.")
        if not self.replay.fee_schedules or not self.replay.sizing_policy:
            raise ValueError("Experiments require explicit fees and sizing limits.")
        if len({item.metric for item in self.objectives}) != len(self.objectives):
            raise ValueError("Duplicate objectives.")
        if (self.reference_snapshot_id is None) != (self.reference_sha256 is None):
            raise ValueError("Reference identity requires both snapshot ID and content digest.")
        return self

    @property
    def experiment_id(self) -> str:
        return digest(self.model_dump(mode="json"))


class TrialConfig(Contract):
    schema_version: Literal["1.0"] = "1.0"
    experiment_id: Hash
    # Ordered name, kind and canonical value. Decimal values serialize as strings.
    parameters: tuple[
        tuple[
            str,
            Literal["integer", "decimal", "categorical", "boolean"],
            StrictBool | StrictInt | StrictStr,
        ],
        ...,
    ] = Field(min_length=1)

    @model_validator(mode="after")
    def canonical_parameters(self) -> "TrialConfig":
        names = [name for name, _, _ in self.parameters]
        if names != sorted(set(names)):
            raise ValueError("Trial parameters must have unique names in canonical order.")
        for name, kind, value in self.parameters:
            axis = Axis(name=name, kind=kind, values=(value,))
            if type(value) is not type(axis.values[0]) or value != axis.values[0]:
                raise ValueError("Trial candidate must use its canonical representation.")
        return self

    @property
    def trial_id(self) -> str:
        return digest(self.model_dump(mode="json"))


class TrialStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"


class ResultReference(Contract):
    run_id: str
    report_id: Hash
    result_sha256: Hash
    execution_sha256: Hash
    accounting_sha256: Hash
    analytics_sha256: Hash
    exploratory: bool
