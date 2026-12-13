"""Synthetic model selection and partition isolation through the verified dataset API."""

import json

import pytest

from quantedge.backtesting.fingerprints import digest
from quantedge.cli import main
from quantedge.research.ml_dataset.contracts import Partition, Split
from quantedge.research.ml_training import trainer
from quantedge.research.ml_training.contracts import Candidate, Limits, Preprocessing, TrainingSpec
from quantedge.research.walk_forward import calendar_digest, observed_calendar_entries

from .phase3d2_fixture import KNOWN, market, paths
from .test_phase4a1a_ml_dataset import build_evidence, evidence


def synthetic(root, *, perturb=None):
    _, template, _ = evidence(root / "template")
    data = paths(days=96)
    if perturb is not None:
        for name in ("EQ00", "EQ01"):
            data[name][perturb:89] = [80 + (i * 7) % 37 for i in range(89 - perturb)]
    fixture = market(root / "warehouse", data)
    days = fixture.dates
    entries = observed_calendar_entries(fixture.calendar, days[0], days[-1], KNOWN)
    snapshot = fixture.warehouse.catalog.get_dataset_snapshot("synthetic_delivery", "v1")
    spec = template.model_copy(
        update={
            "dataset_sha256": snapshot.snapshot_digest,
            "calendar_sha256": calendar_digest(entries),
            "instruments_sha256": digest(fixture.registry.to_canonical_json()),
            "no_actions": fixture.coverage,
            "first_session": days[0],
            "last_session": days[-1],
            "missing_features": "keep_null",
            "splits": tuple(
                Split(partition=part, first_session=days[i], last_session=days[j])
                for part, i, j in (
                    ("train", 0, 47),
                    ("validation", 49, 68),
                    ("test", 70, 88),
                    ("holdout", 90, 95),
                )
            ),
        }
    )
    return build_evidence(root / "dataset", fixture, spec)


def config(manifest, task):
    classification = task == "classification"
    return TrainingSpec(
        dataset_id=manifest.dataset_id,
        task=task,
        label_name="three" if classification else "forward",
        selection_metric="balanced_accuracy" if classification else "mae",
        preprocessing=Preprocessing(
            columns=("sma", "vwap", "excess", "vol", "regime"),
            missing="impute",
            unknown_category="ignore",
        ),
        candidates=(
            Candidate(name="dummy", family="dummy"),
            Candidate(name="linear", family="logistic", class_weight="balanced")
            if classification
            else Candidate(name="linear", family="ridge"),
            Candidate(
                name="nonlinear", family="hist_gradient_boosting", max_iter=20, min_samples_leaf=5
            ),
        ),
    )


def test_frozen_training_reproducibility_and_isolation(tmp_path, monkeypatch):
    root, manifest = synthetic(tmp_path)
    original = trainer._samples
    out = tmp_path / "run"

    def checked(root, spec, manifest, part):
        if part == Partition.TEST:
            assert any(out.glob(".training-*/selection.json"))
            assert any(out.glob(".training-*/model.pkl"))
        assert part != Partition.HOLDOUT
        return original(root, spec, manifest, part)

    # Development readers must remain usable without opening the holdout artifact.
    (root / "labels-holdout.parquet").unlink()
    spec = config(manifest, "classification")
    with monkeypatch.context() as patch:
        patch.setattr(trainer, "_samples", checked)
        artifact, result = trainer.train(root, spec, out)
    assert result.selected and result.test
    assert len(result.test.classes) == 3
    assert all(candidate.status == "eligible" for candidate in result.candidates)
    assert result.partitions[0].eligible_rows > manifest.partitions[0].all_labels_eligible
    duplicate, repeated = trainer.train(root, spec, tmp_path / "repeat")
    assert duplicate.name == artifact.name and repeated == result
    assert trainer.verify(artifact) == result

    for cutoff in (49, 70):
        newer, perturbed = synthetic(tmp_path / str(cutoff), perturb=cutoff)
        _, alternative = trainer.train(
            newer, config(perturbed, "classification"), tmp_path / "changed"
        )
        assert [item.fitted_sha256 for item in alternative.candidates] == [
            item.fitted_sha256 for item in result.candidates
        ]
        if cutoff == 70:
            assert alternative.selected == result.selected
            assert alternative.preprocessing == result.preprocessing
            assert alternative.test != result.test
    with (artifact / "model.pkl").open("ab") as model:
        model.write(b"changed")
    with pytest.raises(ValueError, match="checksum"):
        trainer.verify(artifact)


def test_regression_cli_limits_and_insufficient_training(tmp_path, capsys):
    root, manifest = synthetic(tmp_path)
    spec = config(manifest, "regression")
    spec_path = tmp_path / "spec.json"
    spec_path.write_text(spec.model_dump_json())
    output = tmp_path / "train"

    def cli(operation, *args):
        code = main(["ml-training-" + operation, *map(str, args)])
        captured = capsys.readouterr()
        assert code == 0, captured.err
        return json.loads(captured.out)

    args = ("--dataset", root, "--spec", spec_path)
    assert cli("plan", *args)["partitions"][0]["partition"] == "train"
    assert not output.exists()
    run = cli("run", *args, "--output", output)
    report = cli("inspect", "--artifact", run["artifact"])
    assert report["test"]["metrics"]["mae"]["status"] == "valid"
    assert cli("verify", "--artifact", run["artifact"])["verified"]
    with pytest.raises(ValueError, match="resource limits"):
        trainer.plan(root, spec.model_copy(update={"limits": Limits(observations_per_partition=2)}))
    _, insufficient = trainer.train(root, spec.model_copy(update={"min_training": 1000}), output)
    assert insufficient.selected is None and insufficient.test is None
    assert all(c.reason == "insufficient_training_rows" for c in insufficient.candidates)
    with pytest.raises(ValueError, match="Holdout"):
        trainer._samples(root, spec, manifest, Partition.HOLDOUT)


def test_single_class_and_lexical_tie(tmp_path, monkeypatch):
    root, manifest = synthetic(tmp_path)
    original = trainer._samples

    def one_class(root, spec, manifest, part):
        samples = original(root, spec, manifest, part)
        if part == Partition.TRAIN:
            samples.targets = ["bullish"] * len(samples.targets)
        return samples

    with monkeypatch.context() as patch:
        patch.setattr(trainer, "_samples", one_class)
        _, failed = trainer.train(root, config(manifest, "classification"), tmp_path / "runs")
    assert failed.selected is None
    assert all(row.reason == "single_class_training" for row in failed.candidates)
    reg = config(manifest, "regression").model_copy(
        update={
            "candidates": (Candidate(name="z", family="dummy"), Candidate(name="a", family="dummy"))
        }
    )
    _, tied = trainer.train(root, reg, tmp_path / "runs")
    assert tied.selected == "a"
