"""Synthetic model selection, resource and evaluation contracts."""

from typing import Literal

from pydantic import Field, model_validator

from quantedge.backtesting.contracts import SourceIdentityRecord
from quantedge.research.contracts import Contract, Hash
from quantedge.research.ml_dataset.contracts import LabelSpec, Partition
from quantedge.research.walk_forward import Window

Task = Literal["regression", "classification"]
Family = Literal["dummy", "ridge", "logistic", "hist_gradient_boosting"]
MetricName = Literal[
    "mae",
    "rmse",
    "r_squared",
    "directional_accuracy",
    "accuracy",
    "balanced_accuracy",
    "precision",
    "recall",
    "f1",
    "roc_auc",
    "log_loss",
    "brier",
]
REGRESSION_METRICS = {"mae", "rmse", "r_squared", "directional_accuracy"}
LOSSES = {"mae", "rmse", "log_loss", "brier"}


class Preprocessing(Contract):
    columns: tuple[str, ...] = Field(min_length=1, max_length=32)
    missing: Literal["reject", "impute"] = "reject"
    standard_scale: bool = True
    unknown_category: Literal["reject", "ignore"] = "reject"

    @model_validator(mode="after")
    def _unique(self) -> "Preprocessing":
        if len(set(self.columns)) != len(self.columns):
            raise ValueError("Feature columns must be unique.")
        return self


class Candidate(Contract):
    name: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_]{0,47}$")
    family: Family
    alpha: float | None = Field(default=None, gt=0, le=1000)
    c: float | None = Field(default=None, gt=0, le=1000)
    max_iter: int | None = Field(default=None, strict=True, ge=1, le=500)
    max_leaf_nodes: int | None = Field(default=None, strict=True, ge=2, le=64)
    min_samples_leaf: int | None = Field(default=None, strict=True, ge=2, le=100)
    learning_rate: float | None = Field(default=None, gt=0, le=1)
    class_weight: Literal["balanced"] | None = None


class Limits(Contract):
    observations_per_partition: int = Field(default=5000, strict=True, ge=1, le=20000)
    features: int = Field(default=16, strict=True, ge=1, le=32)
    candidates: int = Field(default=8, strict=True, ge=1, le=16)
    categories_per_feature: int = Field(default=16, strict=True, ge=2, le=32)
    matrix_cells: int = Field(default=500000, strict=True, ge=1, le=2_000_000)
    threads: Literal[1] = 1


class TrainingSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    classification: Literal["synthetic_exploratory"] = "synthetic_exploratory"
    dataset_id: Hash
    task: Task
    label_name: str
    preprocessing: Preprocessing
    candidates: tuple[Candidate, ...] = Field(min_length=1, max_length=16)
    selection_metric: MetricName
    tie_break: Literal["lexical_candidate_name"] = "lexical_candidate_name"
    seed: int = Field(default=0, strict=True, ge=0, le=2**32 - 1)
    min_training: int = Field(default=8, strict=True, ge=2)
    min_evaluation: int = Field(default=8, strict=True, ge=2)
    min_class_support: int = Field(default=2, strict=True, ge=1)
    limits: Limits = Field(default_factory=Limits)

    @model_validator(mode="after")
    def _supported(self) -> "TrainingSpec":
        if (
            len(self.candidates) > self.limits.candidates
            or len({c.name for c in self.candidates}) != len(self.candidates)
            or len(self.preprocessing.columns) > self.limits.features
            or (self.selection_metric in REGRESSION_METRICS) != (self.task == "regression")
        ):
            raise ValueError("Invalid candidate, feature or selection metric specification.")
        for c in self.candidates:
            if (
                (c.family == "ridge" and self.task != "regression")
                or (c.family == "logistic" and self.task != "classification")
                or (c.alpha is not None and c.family != "ridge")
                or (c.c is not None and c.family != "logistic")
                or (
                    c.max_iter is not None
                    and c.family not in ("logistic", "hist_gradient_boosting")
                )
                or (
                    c.family != "hist_gradient_boosting"
                    and any(
                        value is not None
                        for value in (c.learning_rate, c.min_samples_leaf, c.max_leaf_nodes)
                    )
                )
                or (
                    c.class_weight is not None
                    and (
                        self.task != "classification"
                        or c.family not in ("logistic", "hist_gradient_boosting")
                    )
                )
            ):
                raise ValueError(f"Unsupported hyperparameter or task for {c.family}.")
        return self


class Metric(Contract):
    value: float | None = None
    status: Literal["valid", "undefined", "unreliable"] = "valid"
    reason: str | None = None


class Evaluation(Contract):
    rows: int
    metrics: dict[str, Metric]
    classes: tuple[str, ...] = ()
    support: tuple[int, ...] = ()
    confusion: tuple[tuple[int, ...], ...] = ()


class CandidateResult(Contract):
    name: str
    status: Literal["eligible", "ineligible", "failed"]
    reason: str | None = None
    validation: Evaluation | None = None
    fitted_sha256: Hash | None = None


class PartitionEvidence(Contract):
    partition: Partition
    window: Window
    features_sha256: Hash
    labels_sha256: Hash
    eligible_rows: int
    missing_rejected: int = 0


class TrainingResult(Contract):
    schema_version: Literal["1.0"] = "1.0"
    spec: TrainingSpec
    source: SourceIdentityRecord
    versions: dict[str, str]
    feature_schema_sha256: Hash
    target: LabelSpec
    partitions: tuple[PartitionEvidence, ...]
    candidates: tuple[CandidateResult, ...]
    selected: str | None = None
    selected_sha256: Hash | None = None
    preprocessing: dict[str, object] | None = None
    test: Evaluation | None = None
    test_exclusion: str | None = None
