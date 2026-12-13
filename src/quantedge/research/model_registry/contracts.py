"""Immutable research model, lifecycle and prediction contracts."""

from typing import Literal

from pydantic import AwareDatetime, Field, model_validator

from quantedge.backtesting.fingerprints import digest
from quantedge.research.contracts import Contract, Hash
from quantedge.research.ml_dataset.contracts import DatasetSpec, Partition
from quantedge.research.ml_training.contracts import TrainingResult

Lifecycle = Literal["research_only", "rejected", "retired"]


class Trust(Contract):
    model_sha256: Hash
    locally_generated: Literal[True]
    simulated_available_at: AwareDatetime
    actual_created_at: AwareDatetime | None = None


class ModelRecord(Contract):
    schema_version: Literal["1.0"] = "1.0"
    classification: Literal["synthetic_exploratory"] = "synthetic_exploratory"
    training_artifact: Hash
    training: TrainingResult
    dataset: DatasetSpec
    trust: Trust
    python_version: str
    platform: str

    @property
    def model_id(self) -> str:
        return digest(self.model_dump(mode="json"))


class LifecycleEvent(Contract):
    status: Lifecycle
    at: AwareDatetime
    reason: str


class FeatureEvidence(Contract):
    name: str
    available_at: AwareDatetime | None
    status: str
    value: float | str | None = None


class PredictionRequest(Contract):
    schema_version: Literal["1.0"] = "1.0"
    model_id: Hash
    model_sha256: Hash
    target_sha256: Hash
    horizon_sessions: int = Field(ge=1, le=63)
    classification: Literal["synthetic_exploratory"] = "synthetic_exploratory"
    dataset_id: Hash
    feature_schema_sha256: Hash
    methodology_sha256: Hash
    row_id: Hash
    instrument_id: str = Field(min_length=1)
    decision_at: AwareDatetime
    observation_at: AwareDatetime | None
    features: tuple[FeatureEvidence, ...]
    eligible: bool


class Prediction(Contract):
    request: PredictionRequest
    status: Literal["predicted", "rejected"]
    reason: str | None = None
    regression: float | None = None
    classes: tuple[str, ...] = ()
    probabilities: tuple[float, ...] = ()

    @model_validator(mode="after")
    def _output(self) -> "Prediction":
        if self.status == "rejected":
            if (
                self.reason is None
                or self.regression is not None
                or self.classes
                or self.probabilities
            ):
                raise ValueError("Rejected predictions require only a reason.")
        elif (
            self.reason is not None
            or (self.regression is not None) == bool(self.probabilities)
            or self.classes != tuple(sorted(set(self.classes)))
            or len(self.classes) != len(self.probabilities)
            or (
                self.probabilities
                and (
                    len(self.probabilities) < 2
                    or any(not 0 <= p <= 1 for p in self.probabilities)
                    or abs(sum(self.probabilities) - 1) > 1e-9
                )
            )
        ):
            raise ValueError("Invalid prediction output or class mapping.")
        return self


class PredictionArtifact(Contract):
    schema_version: Literal["1.0"] = "1.0"
    classification: Literal["synthetic_exploratory"] = "synthetic_exploratory"
    model: ModelRecord
    inference_source_sha256: Hash
    dataset_id: Hash
    features_sha256: Hash
    partition: Literal[Partition.TEST]
    predictions: tuple[Prediction, ...] = Field(max_length=1024)

    @model_validator(mode="after")
    def _consistent(self) -> "PredictionArtifact":
        rows = [item.request for item in self.predictions]
        order = [(row.decision_at, row.instrument_id, row.row_id) for row in rows]
        identity = self.model.model_id
        target = self.model.training.target
        target_sha = digest(target.model_dump(mode="json"))
        if order != sorted(set(order)) or any(
            row.model_id != identity
            or row.model_sha256 != self.model.trust.model_sha256
            or row.feature_schema_sha256 != self.model.training.feature_schema_sha256
            or row.dataset_id != self.dataset_id
            or row.target_sha256 != target_sha
            or row.horizon_sessions != target.horizon_sessions
            for row in rows
        ):
            raise ValueError(
                "Prediction artifact contains inconsistent provenance or row ordering."
            )
        return self

    @property
    def artifact_id(self) -> str:
        return digest(self.model_dump(mode="json"))
