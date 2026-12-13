"""Task-specific metrics with explicit reliability and class mapping."""

from collections.abc import Sequence
from math import isfinite

import numpy as np
from sklearn.metrics import confusion_matrix, log_loss, roc_auc_score

from quantedge.research.ml_training.contracts import Evaluation, Metric


def _score(value: float, sufficient: bool) -> Metric:
    if not isfinite(value):
        return Metric(status="undefined", reason="non_finite_metric")
    return Metric(
        value=value,
        status="valid" if sufficient else "unreliable",
        reason=None if sufficient else "insufficient_evaluation_support",
    )


def regression(actual: Sequence[float], predicted: Sequence[float], *, minimum: int) -> Evaluation:
    n = len(actual)
    if len(predicted) != n or not all(isfinite(x) for x in (*actual, *predicted)):
        raise ValueError("Invalid regression evaluation inputs.")
    names = ("mae", "rmse", "r_squared", "directional_accuracy")
    if not n:
        return Evaluation(
            rows=0,
            metrics={key: Metric(status="undefined", reason="empty_partition") for key in names},
        )
    y, p = np.asarray(actual), np.asarray(predicted)
    diff = y - p
    residual = float(np.dot(diff, diff))
    centered = y - y.mean()
    variation = float(np.dot(centered, centered))
    return Evaluation(
        rows=n,
        metrics={
            "mae": _score(float(np.abs(diff).mean()), n >= minimum),
            "rmse": _score((residual / n) ** 0.5, n >= minimum),
            "r_squared": _score(1 - residual / variation, n >= minimum)
            if n > 1 and variation > 0
            else Metric(status="undefined", reason="constant_or_insufficient_target"),
            "directional_accuracy": _score(float((np.sign(y) == np.sign(p)).mean()), n >= minimum)
            if np.any(y)
            else Metric(status="undefined", reason="no_observed_target_direction"),
        },
    )


def classification(
    actual: Sequence[str],
    predicted: Sequence[str],
    probabilities: Sequence[Sequence[float]],
    classes: tuple[str, ...],
    *,
    minimum: int,
    min_class: int,
) -> Evaluation:
    n = len(actual)
    if (
        len(classes) < 2
        or classes != tuple(sorted(set(classes)))
        or len(predicted) != n
        or len(probabilities) != n
        or not set(actual).union(predicted) <= set(classes)
    ):
        raise ValueError("Invalid evaluation observations or class mapping.")
    p = (
        np.asarray(probabilities, dtype=float).reshape((n, len(classes)))
        if not n
        else np.asarray(probabilities, dtype=float)
    )
    if (
        p.shape != (n, len(classes))
        or np.any(~np.isfinite(p))
        or np.any(p < 0)
        or np.any(p > 1)
        or not np.allclose(p.sum(axis=1), 1, rtol=0, atol=1e-9)
    ):
        raise ValueError("Probability columns must match the declared classes and sum to one.")
    cm = (
        confusion_matrix(actual, predicted, labels=classes)
        if n
        else np.zeros((len(classes), len(classes)), dtype=int)
    )
    support = tuple(int(x) for x in cm.sum(axis=1))
    confusion = tuple(tuple(int(x) for x in row) for row in cm)
    overall = n >= minimum
    reliable = overall and min(support) >= min_class
    empty = Metric(status="undefined", reason="empty_partition")
    missing = Metric(status="undefined", reason="missing_evaluation_classes")
    metric = {
        k: empty
        for k in (
            "accuracy",
            "balanced_accuracy",
            "precision",
            "recall",
            "f1",
            "roc_auc",
            "log_loss",
            "brier",
        )
    }
    if n:
        diagonal = cm.diagonal()
        metric["accuracy"] = _score(float(diagonal.sum()) / n, overall)
        metric["log_loss"] = _score(float(log_loss(actual, p, labels=list(classes))), overall)
        metric["brier"] = (
            _score(
                float(np.mean((p[:, 1] - np.asarray([x == classes[1] for x in actual])) ** 2)),
                overall,
            )
            if len(classes) == 2
            else Metric(status="undefined", reason="binary_only")
        )
        if min(support) == 0:
            for name in ("balanced_accuracy", "precision", "recall", "f1", "roc_auc"):
                metric[name] = missing
        else:
            predicted_counts = cm.sum(axis=0)
            recall = _score(float(np.mean(diagonal / support)), reliable)
            metric["recall"] = metric["balanced_accuracy"] = recall
            metric["precision"] = (
                _score(float(np.mean(diagonal / predicted_counts)), reliable)
                if all(predicted_counts)
                else Metric(status="undefined", reason="class_never_predicted")
            )
            metric["f1"] = _score(
                float(np.mean(2 * diagonal / (np.asarray(support) + predicted_counts))), reliable
            )
            auc = (
                roc_auc_score(actual, p[:, 1])
                if len(classes) == 2
                else roc_auc_score(
                    actual, p, labels=list(classes), multi_class="ovr", average="macro"
                )
            )
            metric["roc_auc"] = _score(float(auc), reliable)
    return Evaluation(rows=n, metrics=metric, classes=classes, support=support, confusion=confusion)
