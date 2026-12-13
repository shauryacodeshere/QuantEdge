"""Explicit schema-driven transformations fitted only inside the training pipeline."""

from collections.abc import Sequence
from math import isfinite
from typing import Any

import numpy as np
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from quantedge.research.ml_training.contracts import TrainingSpec

Cell = str | float | None


def matrix(rows: Sequence[Sequence[Cell]], numeric: tuple[bool, ...]) -> np.ndarray[Any, Any]:
    result = np.empty((len(rows), len(numeric)), dtype=object)
    for i, row in enumerate(rows):
        for j, (value, number) in enumerate(zip(row, numeric, strict=True)):
            if value is None:
                result[i, j] = np.nan
            elif (number and isinstance(value, float) and isfinite(value)) or (
                not number and isinstance(value, str)
            ):
                result[i, j] = value
            else:
                raise ValueError("Invalid or non-finite feature input.")
    return result


def transformer(
    spec: TrainingSpec, numeric: tuple[bool, ...], rows: Sequence[Sequence[Cell]]
) -> ColumnTransformer:
    cfg = spec.preprocessing
    groups = []
    width = 0
    for j, number in enumerate(numeric):
        levels = {row[j] for row in rows if row[j] is not None}
        if not levels:
            raise ValueError("A training feature has no observed values.")
        if not number and len(levels) > spec.limits.categories_per_feature:
            raise ValueError("Training category count exceeds the configured limit.")
        width += 1 if number else len(levels)
    if spec.limits.observations_per_partition * width > spec.limits.matrix_cells:
        raise ValueError("Maximum transformed matrix exceeds the configured cell limit.")
    numbers = [j for j, number in enumerate(numeric) if number]
    categories = [j for j, number in enumerate(numeric) if not number]
    if numbers:
        steps = []
        if cfg.missing == "impute":
            steps.append(("imputer", SimpleImputer(strategy="median")))
        if cfg.standard_scale:
            steps.append(("scaler", StandardScaler()))
        groups.append(("numeric", Pipeline(steps) if steps else "passthrough", numbers))
    if categories:
        groups.append(
            (
                "category",
                Pipeline(
                    [
                        *(
                            [("imputer", SimpleImputer(strategy="most_frequent"))]
                            if cfg.missing == "impute"
                            else []
                        ),
                        (
                            "encoder",
                            OneHotEncoder(
                                sparse_output=False,
                                handle_unknown="ignore"
                                if cfg.unknown_category == "ignore"
                                else "error",
                            ),
                        ),
                    ]
                ),
                categories,
            )
        )
    return ColumnTransformer(groups, remainder="drop", sparse_threshold=0)


def describe(
    fitted: ColumnTransformer, spec: TrainingSpec, numeric: tuple[bool, ...]
) -> dict[str, object]:
    result: dict[str, object] = {}
    for name, number in (("numeric", True), ("category", False)):
        names = [
            key
            for key, flag in zip(spec.preprocessing.columns, numeric, strict=True)
            if flag == number
        ]
        if not names:
            continue
        pipe = fitted.named_transformers_[name]
        steps = getattr(pipe, "named_steps", {})
        fields = {}
        if "imputer" in steps:
            fields["imputation"] = steps["imputer"].statistics_.tolist()
        if "scaler" in steps:
            fields["mean"] = steps["scaler"].mean_.tolist()
            fields["scale"] = steps["scaler"].scale_.tolist()
            fields["variance"] = steps["scaler"].var_.tolist()
        if "encoder" in steps:
            fields["categories"] = [value.tolist() for value in steps["encoder"].categories_]
        result[name] = {"columns": names, **fields}
    return result
