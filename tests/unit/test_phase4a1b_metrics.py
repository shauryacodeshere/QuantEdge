"""Independent metric and frozen preprocessing checks."""

import pytest

from quantedge.research.ml_training.contracts import Candidate, Preprocessing, TrainingSpec
from quantedge.research.ml_training.metrics import classification, regression
from quantedge.research.ml_training.preprocessing import describe, matrix, transformer


def test_regression_arithmetic_and_reliability():
    result = regression([-1, 1, 3], [1, 1, 2], minimum=4).metrics
    assert result["mae"].value == 1
    assert result["rmse"].value == pytest.approx((5 / 3) ** 0.5)
    assert result["r_squared"].value == 0.375
    assert result["directional_accuracy"].value == pytest.approx(2 / 3)
    assert result["mae"].status == "unreliable"
    assert regression([0, 0], [1, 1], minimum=2).metrics["r_squared"].value is None


def test_classification_ordering_missing_classes_and_confusion():
    result = classification(
        ["a", "a", "b", "b"],
        ["a", "b", "b", "b"],
        [[0.9, 0.1], [0.4, 0.6], [0.2, 0.8], [0.1, 0.9]],
        ("a", "b"),
        minimum=3,
        min_class=1,
    )
    assert result.confusion == ((1, 1), (0, 2))
    assert result.support == (2, 2)
    assert result.metrics["balanced_accuracy"].value == 0.75
    assert result.metrics["roc_auc"].value == 1
    assert result.metrics["brier"].value == pytest.approx(0.105)
    missing = classification(["a"], ["a"], [[1, 0]], ("a", "b"), minimum=2, min_class=1)
    assert missing.metrics["roc_auc"].reason == "missing_evaluation_classes"
    assert missing.metrics["accuracy"].status == "unreliable"
    with pytest.raises(ValueError, match="class mapping"):
        classification(["a"], ["a"], [[1, 0]], ("b", "a"), minimum=2, min_class=1)
    with pytest.raises(ValueError, match="sum to one"):
        classification(["a"], ["a"], [[1, 0.5]], ("a", "b"), minimum=2, min_class=1)


def test_train_only_preprocessing_constant_missing_unknown_and_nonfinite():
    spec = TrainingSpec(
        dataset_id="0" * 64,
        task="regression",
        label_name="r",
        selection_metric="mae",
        candidates=(Candidate(name="dummy", family="dummy"),),
        preprocessing=Preprocessing(
            columns=("x", "constant", "kind"), missing="impute", unknown_category="ignore"
        ),
    )
    numeric = (True, True, False)
    rows = [[1.0, 9.0, "up"], [3.0, 9.0, None], [None, 9.0, "down"]]
    fitted = transformer(spec, numeric, rows).fit(matrix(rows, numeric))
    before = describe(fitted, spec, numeric)
    assert before["numeric"]["imputation"] == [2.0, 9.0]
    assert before["numeric"]["mean"] == [2.0, 9.0]
    assert before["numeric"]["scale"][1] == 1
    assert before["category"]["categories"] == [["down", "up"]]
    assert fitted.transform(matrix([[100.0, 100.0, "never"]], numeric))[0, 2:].tolist() == [0, 0]
    assert describe(fitted, spec, numeric) == before
    with pytest.raises(ValueError, match="non-finite"):
        matrix([[float("inf"), 1.0, "up"]], numeric)
