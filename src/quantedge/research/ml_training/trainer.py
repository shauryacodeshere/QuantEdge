"""Train bounded candidates, freeze the validation winner and evaluate it once."""

import hashlib
import os
import pickle
import warnings
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
from sklearn.dummy import DummyClassifier, DummyRegressor
from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
from sklearn.exceptions import ConvergenceWarning
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.pipeline import Pipeline
from threadpoolctl import threadpool_limits

from quantedge.backtesting import resolve_source_identity
from quantedge.backtesting.fingerprints import digest
from quantedge.research.ml_dataset.contracts import LabelKind, LabelSpec, Partition
from quantedge.research.ml_dataset.storage import (
    DatasetManifest,
    evaluation_batches,
    feature_batches,
    read_manifest,
    training_batches,
)
from quantedge.research.ml_training.contracts import (
    LOSSES,
    Candidate,
    CandidateResult,
    Evaluation,
    PartitionEvidence,
    TrainingResult,
    TrainingSpec,
)
from quantedge.research.ml_training.metrics import classification, regression
from quantedge.research.ml_training.preprocessing import Cell, describe, matrix, transformer
from quantedge.storage.warehouse import _sha256_file


@dataclass(slots=True)
class Samples:
    rows: list[list[Cell]]
    targets: list[float | str]
    evidence: PartitionEvidence


def plan(root: Path, spec: TrainingSpec) -> tuple[DatasetManifest, LabelSpec, tuple[bool, ...]]:
    TrainingSpec.model_validate(spec.model_dump())
    manifest = read_manifest(root)
    if manifest.dataset_id != spec.dataset_id:
        raise ValueError("Training dataset differs from the pinned identity.")
    target = next((label for label in manifest.spec.labels if label.name == spec.label_name), None)
    if target is None or (target.kind == LabelKind.FORWARD_RETURN) != (spec.task == "regression"):
        raise ValueError("Label does not match the prediction task.")
    features = {column.name: column.field == "value" for column in manifest.spec.columns}
    if not set(spec.preprocessing.columns) <= features.keys():
        raise ValueError("Unknown feature column in training plan.")
    if (
        any(
            row.candidates > spec.limits.observations_per_partition
            for row in manifest.partitions
            if row.partition != Partition.HOLDOUT
        )
        or spec.limits.observations_per_partition * len(spec.preprocessing.columns)
        > spec.limits.matrix_cells
    ):
        raise ValueError("Dataset exceeds configured resource limits.")
    return manifest, target, tuple(features[name] for name in spec.preprocessing.columns)


def _samples(root: Path, spec: TrainingSpec, manifest: DatasetManifest, part: Partition) -> Samples:
    if part not in (Partition.TRAIN, Partition.VALIDATION, Partition.TEST):
        raise ValueError("Holdout is inaccessible to development training.")
    summary = next(row for row in manifest.partitions if row.partition == part)
    batches = (
        training_batches(root, label_name=spec.label_name)
        if part == Partition.TRAIN
        else (evaluation_batches(root, part, label_name=spec.label_name))
    )
    targets = {}
    for batch in batches:
        for row in batch.to_pylist():
            if (
                row["row_id"] in targets
                or row["label_available_at"] is None
                or not summary.window.start
                <= row["decision_at"]
                <= row["label_available_at"]
                <= summary.window.end
            ):
                raise ValueError("Invalid duplicate or noncausal target evidence.")
            targets[row["row_id"]] = row
    rows: list[list[Cell]] = []
    values: list[float | str] = []
    rejected = 0
    for batch in feature_batches(root, part):
        for row in batch.to_pylist():
            aligned = targets.pop(row["row_id"], None)
            if aligned is None:
                continue
            if not row["feature_eligible"] or row["decision_at"] != aligned["decision_at"]:
                raise ValueError("Target and feature eligibility disagree.")
            cells = [row[f"f_{column}"] for column in spec.preprocessing.columns]
            if any(
                value is not None
                and (row[f"a_{column}"] is None or row[f"a_{column}"] > row["decision_at"])
                for column, value in zip(spec.preprocessing.columns, cells, strict=True)
            ):
                raise ValueError("A feature is unavailable at its decision.")
            if spec.preprocessing.missing == "reject" and any(cell is None for cell in cells):
                rejected += 1
                continue
            rows.append(cells)
            values.append(
                float(aligned["reference_return"])
                if spec.task == "regression"
                else aligned["target_class"]
            )
    if targets:
        raise ValueError("Eligible target lacks a corresponding feature row.")
    hashes = {item.kind: item.sha256 for item in manifest.artifacts if item.partition == part}
    return Samples(
        rows,
        values,
        PartitionEvidence(
            partition=part,
            window=summary.window,
            features_sha256=hashes["features"],
            labels_sha256=hashes["labels"],
            eligible_rows=len(rows),
            missing_rejected=rejected,
        ),
    )


def _estimator(spec: TrainingSpec, candidate: Candidate) -> object:
    if candidate.family == "dummy":
        return (
            DummyRegressor(strategy="mean")
            if spec.task == "regression"
            else DummyClassifier(strategy="prior", random_state=spec.seed)
        )
    if candidate.family == "ridge":
        return Ridge(alpha=candidate.alpha or 1, solver="svd")
    if candidate.family == "logistic":
        return LogisticRegression(
            C=candidate.c or 1,
            class_weight=candidate.class_weight,
            max_iter=candidate.max_iter or 200,
            random_state=spec.seed,
        )
    params = dict(
        max_iter=candidate.max_iter or 60,
        max_leaf_nodes=candidate.max_leaf_nodes or 15,
        min_samples_leaf=candidate.min_samples_leaf or 10,
        learning_rate=candidate.learning_rate or 0.1,
        early_stopping=False,
        random_state=spec.seed,
    )
    return (
        HistGradientBoostingRegressor(**params)
        if spec.task == "regression"
        else (HistGradientBoostingClassifier(**params, class_weight=candidate.class_weight))
    )


class UnseenEvaluationClassError(ValueError):
    """A label in evaluation is outside the fitted class vocabulary."""


def _evaluation(
    pipe: Pipeline, samples: Samples, spec: TrainingSpec, numeric: tuple[bool, ...]
) -> Evaluation:
    probabilities: list[list[float]]
    if not samples.rows:
        predicted, probabilities = [], []
    else:
        x = matrix(samples.rows, numeric)
        predicted = pipe.predict(x).tolist()
        probabilities = pipe.predict_proba(x).tolist() if spec.task == "classification" else []
    if spec.task == "regression":
        return regression(
            [float(x) for x in samples.targets], predicted, minimum=spec.min_evaluation
        )
    classes = tuple(pipe.classes_.tolist())
    if not set(samples.targets) <= set(classes):
        raise UnseenEvaluationClassError("Evaluation contains a class absent from training.")
    return classification(
        [str(x) for x in samples.targets],
        predicted,
        probabilities,
        classes,
        minimum=spec.min_evaluation,
        min_class=spec.min_class_support,
    )


def train(root: Path, spec: TrainingSpec, output: Path) -> tuple[Path, TrainingResult]:
    manifest, target, numeric = plan(root, spec)
    train_rows = _samples(root, spec, manifest, Partition.TRAIN)
    val_rows = _samples(root, spec, manifest, Partition.VALIDATION)
    output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".training-", dir=output) as temp, threadpool_limits(limits=1):
        return _run(root, spec, manifest, target, numeric, train_rows, val_rows, Path(temp), output)


def _run(
    root: Path,
    spec: TrainingSpec,
    manifest: DatasetManifest,
    target: LabelSpec,
    numeric: tuple[bool, ...],
    train_rows: Samples,
    val_rows: Samples,
    folder: Path,
    output: Path,
) -> tuple[Path, TrainingResult]:
    results = []
    winner: tuple[tuple[float, str], Pipeline, bytes] | None = None
    reason = None
    if len(train_rows.rows) < spec.min_training:
        reason = "insufficient_training_rows"
    elif spec.task == "classification" and len(set(train_rows.targets)) < 2:
        reason = "single_class_training"
    for candidate in spec.candidates:
        if reason is not None:
            results.append(CandidateResult(name=candidate.name, status="ineligible", reason=reason))
            continue
        fitted_hash = None
        try:
            pipe = Pipeline(
                [
                    ("preprocess", transformer(spec, numeric, train_rows.rows)),
                    ("model", _estimator(spec, candidate)),
                ]
            )
            with warnings.catch_warnings():
                warnings.simplefilter("error", ConvergenceWarning)
                pipe.fit(matrix(train_rows.rows, numeric), np.asarray(train_rows.targets))
            payload = pickle.dumps(pipe, protocol=5)
            fitted_hash = hashlib.sha256(payload).hexdigest()
            evaluation = _evaluation(pipe, val_rows, spec, numeric)
        except (ValueError, FloatingPointError, ConvergenceWarning) as exc:
            results.append(
                CandidateResult(
                    name=candidate.name,
                    status="failed",
                    reason=type(exc).__name__,
                    fitted_sha256=fitted_hash,
                )
            )
            continue
        metric = evaluation.metrics[spec.selection_metric]
        eligible = metric.status == "valid" and metric.value is not None
        results.append(
            CandidateResult(
                name=candidate.name,
                status="eligible" if eligible else "ineligible",
                reason=None if eligible else metric.reason,
                validation=evaluation,
                fitted_sha256=fitted_hash,
            )
        )
        if eligible and metric.value is not None:
            key = (
                metric.value if spec.selection_metric in LOSSES else -metric.value,
                candidate.name,
            )
            if winner is None or key < winner[0]:
                winner = key, pipe, payload

    common = TrainingResult(
        spec=spec,
        source=resolve_source_identity(),
        versions={
            name: version(name)
            for name in ("scikit-learn", "numpy", "scipy", "joblib", "threadpoolctl", "pyarrow")
        },
        feature_schema_sha256=manifest.feature_schema_sha256,
        target=target,
        partitions=(train_rows.evidence, val_rows.evidence),
        candidates=tuple(results),
    )
    frozen = common
    if winner is not None:
        key, pipe, payload = winner
        frozen = common.model_copy(
            update={
                "selected": key[1],
                "selected_sha256": hashlib.sha256(payload).hexdigest(),
                "preprocessing": describe(pipe.named_steps["preprocess"], spec, numeric),
            }
        )
        (folder / "model.pkl").write_bytes(payload)
    (folder / "selection.json").write_text(frozen.model_dump_json(indent=2))
    result = frozen
    if winner is not None:
        test_rows = _samples(root, spec, manifest, Partition.TEST)
        try:
            result = frozen.model_copy(
                update={"test": _evaluation(winner[1], test_rows, spec, numeric)}
            )
        except (ValueError, FloatingPointError) as exc:
            result = frozen.model_copy(update={"test_exclusion": type(exc).__name__})
        result = result.model_copy(update={"partitions": (*frozen.partitions, test_rows.evidence)})
    (folder / "result.json").write_text(result.model_dump_json(indent=2))
    identity = digest(
        {
            "result": _sha256_file(folder / "result.json"),
            "selection": _sha256_file(folder / "selection.json"),
        }
    )
    target_path = output / identity
    try:
        os.rename(folder, target_path)
    except OSError:
        if not target_path.is_dir():
            raise
    return target_path, verify(target_path)


def verify(path: Path) -> TrainingResult:
    """Verify report digests and opaque model bytes. Never deserialize a model."""
    result_path, selection_path = path / "result.json", path / "selection.json"
    if path.name != digest(
        {"result": _sha256_file(result_path), "selection": _sha256_file(selection_path)}
    ):
        raise ValueError("Training artifact checksum mismatch.")
    result = TrainingResult.model_validate_json(result_path.read_bytes())
    frozen = TrainingResult.model_validate_json(selection_path.read_bytes())
    if (
        result.model_copy(
            update={
                "test": None,
                "test_exclusion": None,
                "partitions": result.partitions[:2],
            }
        )
        != frozen
    ):
        raise ValueError("Test result does not match frozen model selection evidence.")
    model = path / "model.pkl"
    if not result.selected_sha256:
        if model.exists():
            raise ValueError("Unexpected fitted model.")
    elif _sha256_file(model) != result.selected_sha256:
        raise ValueError("Selected model checksum mismatch.")
    return result
