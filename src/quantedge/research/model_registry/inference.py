"""Guarded research inference on verified feature-only observations."""

import io
import os
import pickle
import stat
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydantic import ValidationError
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from threadpoolctl import threadpool_limits

from quantedge.backtesting import resolve_source_identity
from quantedge.backtesting.fingerprints import canonical_bytes, digest
from quantedge.research.ml_dataset.contracts import DatasetSpec, Partition
from quantedge.research.ml_dataset.storage import feature_batches, read_manifest
from quantedge.research.ml_training.preprocessing import Cell, describe, matrix
from quantedge.research.ml_training.trainer import _estimator
from quantedge.research.model_registry.contracts import (
    FeatureEvidence,
    ModelRecord,
    Prediction,
    PredictionArtifact,
    PredictionRequest,
)
from quantedge.research.model_registry.registry import Registry

# Exact globals used by the reviewed pipeline variants on the supported stack.
_GLOBALS = {
    "builtins": {"slice"},
    "numpy": {"dtype", "float64", "ndarray"},
    "numpy._core.numeric": {"_frombuffer"},
    "numpy._core.multiarray": {"scalar", "_reconstruct"},
    "numpy.random._pickle": {"__generator_ctor", "__bit_generator_ctor"},
    "numpy.random._pcg64": {"PCG64"},
    "numpy.random.bit_generator": {"__pyx_unpickle_SeedSequence", "SeedSequence"},
    "sklearn.pipeline": {"Pipeline"},
    "sklearn.compose._column_transformer": {"ColumnTransformer"},
    "sklearn.impute._base": {"SimpleImputer"},
    "sklearn.preprocessing._data": {"StandardScaler"},
    "sklearn.preprocessing._encoders": {"OneHotEncoder"},
    "sklearn.preprocessing._label": {"LabelEncoder"},
    "sklearn.dummy": {"DummyClassifier", "DummyRegressor"},
    "sklearn.linear_model._ridge": {"Ridge"},
    "sklearn.linear_model._logistic": {"LogisticRegression"},
    "sklearn.ensemble._hist_gradient_boosting.gradient_boosting": {
        "HistGradientBoostingRegressor",
        "HistGradientBoostingClassifier",
    },
    "sklearn.ensemble._hist_gradient_boosting.binning": {"_BinMapper"},
    "sklearn.ensemble._hist_gradient_boosting.predictor": {"TreePredictor"},
    "sklearn._loss.loss": {"HalfSquaredError", "HalfMultinomialLoss", "HalfBinomialLoss"},
    "sklearn._loss.link": {"IdentityLink", "Interval", "MultinomialLogit", "LogitLink"},
    "_loss": {
        "CyHalfSquaredError",
        "CyHalfMultinomialLoss",
        "CyHalfBinomialLoss",
        "__pyx_unpickle_CyHalfMultinomialLoss",
    },
}


_ESTIMATOR_NAMES = {
    "DummyClassifier",
    "DummyRegressor",
    "Ridge",
    "LogisticRegression",
    "HistGradientBoostingRegressor",
    "HistGradientBoostingClassifier",
}


class _LocalPipelineReader(pickle.Unpickler):
    def __init__(self, stream: io.BytesIO, estimator: tuple[str, str] | None = None) -> None:
        super().__init__(stream)
        self.estimator = estimator

    def find_class(self, module: str, name: str) -> object:
        if name not in _GLOBALS.get(module, ()) or (
            name in _ESTIMATOR_NAMES and (module, name) != self.estimator
        ):
            raise pickle.UnpicklingError("Unreviewed pipeline global or estimator.")
        return super().find_class(module, name)


def _pipeline(record: ModelRecord, payload: bytes, numeric: tuple[bool, ...]) -> Pipeline:
    training = record.training
    candidate = next(c for c in training.spec.candidates if c.name == training.selected)
    expected = type(_estimator(training.spec, candidate))
    # The caller establishes owner provenance and exact pinned bytes before entering here.
    try:
        obj = _LocalPipelineReader(
            io.BytesIO(payload), (expected.__module__, expected.__name__)
        ).load()
    except (pickle.UnpicklingError, EOFError, ImportError, AttributeError) as exc:
        raise ValueError("Unsupported trusted pipeline serialization.") from exc
    if (
        type(obj) is not Pipeline
        or tuple(name for name, _ in obj.steps) != ("preprocess", "model")
        or type(obj.named_steps["preprocess"]) is not ColumnTransformer
        or type(obj.named_steps["model"]) is not expected
        or describe(obj.named_steps["preprocess"], training.spec, numeric) != training.preprocessing
    ):
        raise ValueError("Fitted pipeline differs from registered configuration.")
    return obj


def _methodology(spec: DatasetSpec) -> str:
    return digest(
        {
            "features": spec.feature_config.model_dump(mode="json"),
            "columns": [column.model_dump(mode="json") for column in spec.columns],
        }
    )


@dataclass(frozen=True)
class _Input:
    request: PredictionRequest
    values: list[Cell]


def _reason(record: ModelRecord, request: PredictionRequest) -> str | None:
    spec = record.training.spec.preprocessing
    if (
        request.model_id != record.model_id
        or request.model_sha256 != record.trust.model_sha256
        or request.feature_schema_sha256 != record.training.feature_schema_sha256
        or request.methodology_sha256 != _methodology(record.dataset)
        or request.target_sha256 != digest(record.training.target.model_dump(mode="json"))
        or request.horizon_sessions != record.training.target.horizon_sessions
    ):
        return "model_or_feature_provenance_mismatch"
    train, validation = record.training.partitions[:2]
    if (
        request.decision_at <= max(train.window.end, validation.window.end)
        or request.decision_at < record.trust.simulated_available_at
    ):
        return "model_unavailable_at_decision"
    if not request.eligible or request.instrument_id not in record.dataset.instruments:
        return "ineligible_point_in_time_observation"
    if request.observation_at is None or request.observation_at > request.decision_at:
        return "invalid_observation_time"
    if tuple(cell.name for cell in request.features) != spec.columns:
        return "feature_order_mismatch"
    columns = {column.name: column for column in record.dataset.columns}
    preprocessing = record.training.preprocessing or {}
    category = preprocessing.get("category")
    known = (
        dict(zip(category["columns"], category["categories"], strict=True))
        if isinstance(category, dict)
        else {}
    )
    for cell in request.features:
        if cell.available_at is not None and cell.available_at > request.decision_at:
            return "future_feature"
        if cell.status == "stale":
            return "stale_feature"
        if cell.value is None:
            if spec.missing == "reject":
                return "missing_feature"
        elif cell.status != "valid" or cell.available_at is None:
            return "missing_feature_evidence"
        elif request.decision_at - cell.available_at > timedelta(
            seconds=columns[cell.name].max_age_seconds
        ):
            return "stale_feature"
        elif (
            cell.name in known
            and cell.value not in known[cell.name]
            and spec.unknown_category == "reject"
        ):
            return "unknown_category"
    return None


def predict(
    registry: Registry,
    model_id: str,
    dataset: Path,
    *,
    row_ids: tuple[str, ...] | None = None,
    max_rows: int = 512,
) -> PredictionArtifact:
    """Predict selected or all bounded test feature rows; never read a label file."""
    if not 1 <= max_rows <= 1024 or (
        row_ids is not None
        and (not row_ids or len(row_ids) > max_rows or len(row_ids) != len(set(row_ids)))
    ):
        raise ValueError("Prediction request exceeds limits or has duplicate row identities.")
    record, payload = registry._checked_payload(model_id, active=True)
    manifest = read_manifest(dataset)
    methodology = _methodology(manifest.spec)
    if (
        manifest.feature_schema_sha256 != record.training.feature_schema_sha256
        or methodology != _methodology(record.dataset)
        or manifest.spec.adjustment != record.dataset.adjustment
        or manifest.spec.classification != record.classification
        or manifest.spec.instruments_sha256 != record.dataset.instruments_sha256
        or manifest.spec.reference_sha256 != record.dataset.reference_sha256
        or manifest.spec.universe != record.dataset.universe
    ):
        raise ValueError("Incompatible inference feature schema or reference provenance.")
    summary = next(item for item in manifest.partitions if item.partition == Partition.TEST)
    if summary.candidates > 12000 or (row_ids is None and summary.candidates > max_rows):
        raise ValueError("Inference partition exceeds the configured row limit.")
    columns = {item.name: item for item in manifest.spec.columns}
    names = record.training.spec.preprocessing.columns
    numeric = tuple(columns[name].field == "value" for name in names)
    artifact = next(
        a for a in manifest.artifacts if a.kind == "features" and a.partition == Partition.TEST
    )
    inputs: list[_Input] = []
    seen = set()
    wanted = set(row_ids) if row_ids is not None else None
    for batch in feature_batches(dataset, Partition.TEST, batch_rows=min(max_rows, 256)):
        for row in batch.to_pylist():
            if wanted is not None and row["row_id"] not in wanted:
                continue
            if (
                row["row_id"] in seen
                or not summary.window.start <= row["decision_at"] <= summary.window.end
                or row["row_id"] != digest((row["instrument_id"], row["decision_at"].isoformat()))
                or len(inputs) >= max_rows
            ):
                raise ValueError("Inconsistent feature row identity, chronology or resource limit.")
            seen.add(row["row_id"])
            features = tuple(
                FeatureEvidence(
                    name=name,
                    value=row[f"f_{name}"],
                    available_at=row[f"a_{name}"],
                    status=row[f"s_{name}"],
                )
                for name in names
            )
            request = PredictionRequest(
                model_id=model_id,
                model_sha256=record.trust.model_sha256,
                target_sha256=digest(record.training.target.model_dump(mode="json")),
                horizon_sessions=record.training.target.horizon_sessions,
                dataset_id=manifest.dataset_id,
                feature_schema_sha256=manifest.feature_schema_sha256,
                methodology_sha256=methodology,
                row_id=row["row_id"],
                instrument_id=row["instrument_id"],
                decision_at=row["decision_at"],
                observation_at=row["observation_at"],
                features=features,
                eligible=row["feature_eligible"],
            )
            inputs.append(_Input(request, [cell.value for cell in features]))
    if wanted is not None and seen != wanted:
        raise ValueError("Requested row is missing from the test feature partition.")
    inputs.sort(
        key=lambda row: (row.request.decision_at, row.request.instrument_id, row.request.row_id)
    )
    predictions = _predict(record, payload, tuple(inputs), numeric)
    if registry.inspect(model_id)[1][-1].status != "research_only":
        raise ValueError("Model left research lifecycle during inference.")
    return PredictionArtifact(
        model=record,
        inference_source_sha256=resolve_source_identity().combined_source_digest,
        dataset_id=manifest.dataset_id,
        features_sha256=artifact.sha256,
        partition=Partition.TEST,
        predictions=predictions,
    )


def _predict(
    record: ModelRecord,
    payload: bytes,
    inputs: tuple[_Input, ...],
    numeric: tuple[bool, ...],
) -> tuple[Prediction, ...]:
    results: dict[str, Prediction] = {}
    eligible = []
    for item in inputs:
        reason = _reason(record, item.request)
        if reason is not None:
            results[item.request.row_id] = Prediction(
                request=item.request, status="rejected", reason=reason
            )
        else:
            eligible.append(item)
    if eligible:
        with threadpool_limits(limits=1):
            pipe = _pipeline(record, payload, numeric)
            x = matrix([item.values for item in eligible], numeric)
            if record.training.spec.task == "regression":
                for item, output in zip(eligible, pipe.predict(x), strict=True):
                    try:
                        prediction = Prediction(
                            request=item.request, status="predicted", regression=float(output)
                        )
                    except ValidationError:
                        prediction = Prediction(
                            request=item.request, status="rejected", reason="invalid_model_output"
                        )
                    results[item.request.row_id] = prediction
            else:
                classes = tuple(str(label) for label in pipe.classes_)
                if not classes or any(
                    row.validation is not None
                    and row.name == record.training.selected
                    and row.validation.classes != classes
                    for row in record.training.candidates
                ):
                    raise ValueError("Fitted class vocabulary differs from validation evidence.")
                for item, probabilities in zip(eligible, pipe.predict_proba(x), strict=True):
                    try:
                        prediction = Prediction(
                            request=item.request,
                            status="predicted",
                            classes=classes,
                            probabilities=tuple(float(value) for value in probabilities),
                        )
                    except ValidationError:
                        prediction = Prediction(
                            request=item.request, status="rejected", reason="invalid_model_output"
                        )
                    results[item.request.row_id] = prediction
    return tuple(results[item.request.row_id] for item in inputs)


def inspect_predictions(path: Path) -> PredictionArtifact:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > 32 * 1024 * 1024:
        raise ValueError("Prediction artifact is not a bounded regular file.")
    raw = path.read_bytes()
    artifact = PredictionArtifact.model_validate_json(raw)
    if path.name != f"{artifact.artifact_id}.json" or raw != canonical_bytes(
        artifact.model_dump(mode="json")
    ):
        raise ValueError("Prediction checksum mismatch.")
    return artifact


def save_predictions(artifact: PredictionArtifact, output: Path) -> Path:
    output.mkdir(parents=True, exist_ok=True)
    path = output / f"{artifact.artifact_id}.json"
    with NamedTemporaryFile(dir=output) as temp:
        temp.write(canonical_bytes(artifact.model_dump(mode="json")))
        temp.flush()
        try:
            os.link(temp.name, path)
        except FileExistsError:
            if inspect_predictions(path) != artifact:
                raise ValueError("Conflicting prediction artifact.") from None
    return path
