"""Guarded registration and point-in-time prediction on synthetic training artifacts."""

import io
import json
import pickle
from datetime import timedelta

import numpy as np
import pytest

from quantedge.cli import main
from quantedge.research.ml_dataset.storage import feature_batches
from quantedge.research.ml_training import trainer
from quantedge.research.ml_training.preprocessing import matrix
from quantedge.research.model_registry import registry as registry_module
from quantedge.research.model_registry.contracts import Trust
from quantedge.research.model_registry.inference import (
    _LocalPipelineReader,
    _pipeline,
    _reason,
    inspect_predictions,
    predict,
    save_predictions,
)
from quantedge.research.model_registry.registry import Registry

from .test_phase4a1b_training import config, synthetic


@pytest.fixture
def setup_registry(tmp_path):
    dataset, manifest = synthetic(tmp_path)
    registry = Registry(tmp_path / "registry")
    records = {}
    for task in ("regression", "classification"):
        path, result = trainer.train(dataset, config(manifest, task), registry.root / "training")
        trust = Trust(
            model_sha256=result.selected_sha256,
            locally_generated=True,
            simulated_available_at=result.partitions[1].window.end,
        )
        records[task] = path, trust, registry.register(path.name, dataset, trust)
    return registry, dataset, manifest, records


def test_provenance_and_single_batch_parity_without_labels(setup_registry, tmp_path, monkeypatch):
    registry, dataset, _, records = setup_registry
    import quantedge.research.model_registry.inference as service

    original = service._pipeline

    def frozen(*args):
        pipe = original(*args)

        def forbidden(*_args, **_kwargs):
            pytest.fail("Inference must not fit model parameters.")

        pipe.fit = forbidden
        pipe.named_steps["preprocess"].fit = forbidden
        return pipe

    monkeypatch.setattr(service, "_pipeline", frozen)
    for label in dataset.glob("labels-*.parquet"):
        label.unlink()
    (dataset / "features-holdout.parquet").unlink()

    for task, (path, trust, identity) in records.items():
        assert registry.register(path.name, dataset, trust) == identity
        record = registry.verify(identity)
        assert record.training.spec.task == task
        assert len(registry.inspect(identity)[1]) == 1
        result = predict(registry, identity, dataset)
        assert result == predict(registry, identity, dataset)
        row = result.predictions[0]
        assert row.status == "predicted"
        single = predict(registry, identity, dataset, row_ids=(row.request.row_id,)).predictions[0]
        numeric = tuple(not isinstance(cell.value, str) for cell in row.request.features)
        trusted = _pipeline(record, (path / "model.pkl").read_bytes(), numeric)
        x = matrix([[cell.value for cell in row.request.features]], numeric)
        if task == "regression":
            assert single.regression == pytest.approx(row.regression, abs=1e-12)
            assert row.regression == pytest.approx(float(trusted.predict(x)[0]), abs=1e-12)
        else:
            assert row.classes == tuple(trusted.classes_) == ("bearish", "bullish", "neutral")
            np.testing.assert_allclose(single.probabilities, row.probabilities, atol=1e-12, rtol=0)
            np.testing.assert_allclose(
                trusted.predict_proba(x)[0], row.probabilities, atol=1e-12, rtol=0
            )
        saved = save_predictions(result, tmp_path / "predictions")
        assert inspect_predictions(saved) == result
        assert save_predictions(result, saved.parent) == saved
        with saved.open("ab") as file:
            file.write(b" ")
        with pytest.raises(ValueError, match="checksum"):
            inspect_predictions(saved)


def test_trust_identity_compatibility_and_lifecycle(setup_registry, monkeypatch):
    registry, dataset, _, records = setup_registry
    path, trust, identity = records["regression"]
    with pytest.raises(ValueError, match="conflicting"):
        registry.register(
            path.name,
            dataset,
            trust.model_copy(
                update={
                    "simulated_available_at": trust.simulated_available_at + timedelta(days=1),
                }
            ),
        )
    with pytest.raises(ValueError, match="canonical"):
        registry.register("../foreign", dataset, trust)
    with pytest.raises(ValueError, match="Unregistered"):
        registry.verify("0" * 64)
    with pytest.raises(ValueError, match="checksum"):
        registry.register(path.name, dataset, trust.model_copy(update={"model_sha256": "0" * 64}))
    with monkeypatch.context() as patch:
        patch.setattr(registry_module, "version", lambda _: "unsupported")
        with pytest.raises(ValueError, match="runtime mismatch"):
            registry.verify(identity)
    model = path / "model.pkl"
    saved = path / "model-original"
    model.rename(saved)
    model.symlink_to(saved)
    with pytest.raises(ValueError, match="non-symlink"):
        registry.verify(identity)
    model.unlink()
    saved.rename(model)
    with model.open("ab") as stream:
        stream.write(b"bad")
    with pytest.raises(ValueError, match="checksum"):
        registry.verify(identity)
    with pytest.raises(pickle.UnpicklingError, match="Unreviewed"):
        _LocalPipelineReader(io.BytesIO(pickle.dumps(Exception("fixture")))).load()

    other = records["classification"][2]
    for key, status in ((identity, "retired"), (other, "rejected")):
        registry.transition(key, status, "synthetic terminal lifecycle")
        assert [e.status for e in registry.inspect(key)[1]] == ["research_only", status]
        with pytest.raises(ValueError, match="not eligible"):
            predict(registry, key, dataset)
        with pytest.raises(ValueError, match="Only"):
            registry.transition(key, "retired", "cannot replace prior status")


def test_causal_request_rejections_and_cli(setup_registry, tmp_path, capsys):
    registry, dataset, manifest, records = setup_registry
    path, trust, identity = records["classification"]
    result = predict(registry, identity, dataset)
    req = result.predictions[0].request
    record = result.model
    future = req.features[0].model_copy(
        update={"available_at": req.decision_at + timedelta(seconds=1)}
    )
    stale = req.features[0].model_copy(update={"status": "stale"})
    for cell, reason in ((future, "future_feature"), (stale, "stale_feature")):
        assert (
            _reason(record, req.model_copy(update={"features": (cell, *req.features[1:])}))
            == reason
        )
    assert (
        _reason(record, req.model_copy(update={"eligible": False}))
        == "ineligible_point_in_time_observation"
    )
    assert (
        _reason(record, req.model_copy(update={"features": tuple(reversed(req.features))}))
        == "feature_order_mismatch"
    )
    assert (
        _reason(
            record, req.model_copy(update={"decision_at": record.training.partitions[0].window.end})
        )
        == "model_unavailable_at_decision"
    )
    delayed = record.model_copy(
        update={
            "trust": trust.model_copy(
                update={
                    "simulated_available_at": req.decision_at + timedelta(seconds=1),
                }
            )
        }
    )
    assert (
        _reason(delayed, req.model_copy(update={"model_id": delayed.model_id}))
        == "model_unavailable_at_decision"
    )
    with pytest.raises(ValueError, match="limit"):
        predict(registry, identity, dataset, max_rows=1)
    with pytest.raises(ValueError, match="Holdout"):
        list(feature_batches(dataset, "holdout"))

    fake = manifest.model_copy(update={"feature_schema_sha256": "0" * 64})
    foreign = tmp_path / fake.dataset_id
    foreign.mkdir()
    (foreign / "manifest.json").write_text(fake.model_dump_json())
    with pytest.raises(ValueError, match="schema"):
        predict(registry, identity, foreign)

    def cli(action, *args):
        rc = main(["ml-model-" + action, *map(str, args)])
        captured = capsys.readouterr()
        assert rc == 0, captured.err
        return json.loads(captured.out)

    scope = ("--registry", registry.root)
    opts = (*scope, "--model-id", identity)
    assert (
        cli(
            "register",
            *scope,
            "--training-id",
            path.name,
            "--dataset",
            dataset,
            "--model-sha256",
            trust.model_sha256,
            "--trust-local",
            "--simulated-available-at",
            trust.simulated_available_at.isoformat(),
        )["model_id"]
        == identity
    )
    assert len(cli("list", *scope)["models"]) == 2
    assert cli("inspect", *opts)["history"][0]["status"] == "research_only"
    assert cli("verify", *opts)["verified"]
    payload = cli(
        "predict", *opts, "--dataset", dataset, "--output", tmp_path / "out", "--row-id", req.row_id
    )
    assert payload["predicted"] == 1
    artifact = ("--artifact", payload["artifact"])
    assert cli("prediction-verify", *artifact)["verified"]
    assert len(cli("prediction-inspect", *artifact)["predictions"]) == 1
    assert cli("retire", *opts, "--reason", "completed synthetic research")["status"] == "retired"


@pytest.mark.parametrize(
    ("task", "family", "label_name"),
    [
        ("regression", "dummy", "forward"),
        ("regression", "ridge", "forward"),
        ("classification", "dummy", "three"),
        ("classification", "logistic", "three"),
        ("classification", "hist_gradient_boosting", "binary"),
    ],
)
def test_reviewed_estimator_variants(tmp_path, task, family, label_name):
    from quantedge.research.ml_training.contracts import Candidate

    dataset, manifest = synthetic(tmp_path)
    registry = Registry(tmp_path / "registry")
    spec = config(manifest, task).model_copy(
        update={
            "label_name": label_name,
            "candidates": (Candidate(name="only", family=family),),
        }
    )
    path, result = trainer.train(dataset, spec, registry.root / "training")
    trust = Trust(
        model_sha256=result.selected_sha256,
        locally_generated=True,
        simulated_available_at=result.partitions[1].window.end,
    )
    identity = registry.register(path.name, dataset, trust)
    assert {row.status for row in predict(registry, identity, dataset).predictions} == {"predicted"}
