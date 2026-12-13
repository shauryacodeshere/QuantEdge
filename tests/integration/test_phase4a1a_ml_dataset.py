"""Synthetic sealed Parquet, point-in-time assembly and partition isolation."""

import json
from decimal import Decimal

import pyarrow.parquet as pq
import pytest

from quantedge.backtesting.fingerprints import digest
from quantedge.cli import main
from quantedge.features import (
    AlignmentSpec,
    FeatureConfig,
    FeatureKind,
    FeatureSpec,
    RegimeSpec,
    regime_id,
)
from quantedge.market_data import Timeframe
from quantedge.reference_data import CorporateActionLedger
from quantedge.research.ml_dataset.builder import build, plan
from quantedge.research.ml_dataset.cli import Bundle
from quantedge.research.ml_dataset.contracts import (
    DatasetSpec,
    FeatureColumn,
    LabelSpec,
    Partition,
    Split,
)
from quantedge.research.ml_dataset.storage import feature_batches, training_batches, verify
from quantedge.research.walk_forward import calendar_digest, observed_calendar_entries

from .phase3d2_fixture import BENCHMARK, KNOWN, market, paths


def evidence(root, *, changed=False, delays=None, omit=None):
    values = paths(days=16)
    if changed:
        values["EQ00"][6:] = [85, 93, 120, 80, 140, 88, 94, 131, 100, 99]
    fixture = market(root / "warehouse", values, delays=delays, omit=omit)
    days = fixture.dates
    snapshot = fixture.warehouse.catalog.get_dataset_snapshot("synthetic_delivery", "v1")
    sma = FeatureSpec(kind=FeatureKind.SMA, timeframe=Timeframe.D1, periods=2)
    vwap = FeatureSpec(kind=FeatureKind.SESSION_VWAP, timeframe=Timeframe.M1)
    excess = FeatureSpec(
        kind=FeatureKind.ARITHMETIC_EXCESS,
        timeframe=Timeframe.D1,
        periods=1,
        alignment=AlignmentSpec(
            instrument_id=BENCHMARK, timeframe=Timeframe.D1, max_age_seconds=60
        ),
    )
    fast = FeatureSpec(kind=FeatureKind.EMA, timeframe=Timeframe.D1, periods=1)
    slow = FeatureSpec(kind=FeatureKind.EMA, timeframe=Timeframe.D1, periods=2)
    adx = FeatureSpec(kind=FeatureKind.ADX, timeframe=Timeframe.D1, periods=2)
    vol = FeatureSpec(kind=FeatureKind.RETURN_VOLATILITY, timeframe=Timeframe.D1, periods=2)
    regime = RegimeSpec(
        timeframe=Timeframe.D1,
        fast_ema_id=fast.feature_id,
        slow_ema_id=slow.feature_id,
        adx_id=adx.feature_id,
        volatility_id=vol.feature_id,
        max_age_seconds=60,
        reference_window=3,
    )
    entries = observed_calendar_entries(fixture.calendar, days[0], days[-1], KNOWN)
    spec = DatasetSpec(
        dataset_id="synthetic_delivery",
        dataset_version="v1",
        dataset_sha256=snapshot.snapshot_digest,
        calendar_sha256=calendar_digest(entries),
        calendar_known_at=KNOWN,
        instruments_sha256=digest(fixture.registry.to_canonical_json()),
        universe_known_at=KNOWN,
        no_actions=fixture.coverage,
        first_session=days[0],
        last_session=days[-1],
        instruments=("EQ00", "EQ01"),
        context_instruments=(BENCHMARK,),
        feature_config=FeatureConfig(
            specs=(sma, vwap, excess, fast, slow, adx, vol),
            regimes=(regime,),
            allow_estimated_availability=False,
            session_policy="carry_adjacent_sessions",
        ),
        columns=(
            FeatureColumn(name="sma", feature_id=sma.feature_id, timeframe=sma.timeframe),
            FeatureColumn(name="vwap", feature_id=vwap.feature_id, timeframe=vwap.timeframe),
            FeatureColumn(name="excess", feature_id=excess.feature_id, timeframe=excess.timeframe),
            FeatureColumn(name="vol", feature_id=vol.feature_id, timeframe=vol.timeframe),
            FeatureColumn(
                name="regime",
                feature_id=regime_id(regime),
                timeframe=regime.timeframe,
                field="direction",
            ),
        ),
        labels=(
            LabelSpec(name="forward", kind="forward_return", horizon_sessions=2),
            LabelSpec(name="binary", kind="binary", horizon_sessions=1, upper="0.01"),
            LabelSpec(
                name="three", kind="three_class", horizon_sessions=1, upper="0.02", lower="-0.02"
            ),
            LabelSpec(
                name="barrier",
                kind="triple_barrier",
                horizon_sessions=2,
                upper="0.04",
                lower="-0.04",
            ),
        ),
        splits=tuple(
            Split(partition=part, first_session=days[first], last_session=days[last])
            for part, first, last in (
                ("train", 0, 4),
                ("validation", 6, 8),
                ("test", 10, 12),
                ("holdout", 14, 15),
            )
        ),
        warmup_sessions=1,
        separation_sessions=1,
        label_lag_sessions=1,
    )
    return fixture, spec, entries


def build_evidence(root, fixture, spec):
    return build(
        spec,
        warehouse=fixture.warehouse,
        calendar=fixture.calendar,
        registry=fixture.registry,
        actions=CorporateActionLedger(),
        output=root,
    )


def write_bundle(path, fixture, spec, entries):
    bundle = Bundle.model_validate(
        {
            "spec": spec,
            "calendar": entries,
            "instruments": json.loads(fixture.registry.to_canonical_json())["instruments"],
        }
    )
    path.write_text(bundle.model_dump_json())


def test_point_in_time_rebuild_and_holdout(tmp_path):
    fixture, spec, _ = evidence(tmp_path)
    root = tmp_path / "output"
    path, manifest = build_evidence(root, fixture, spec)
    other, repeated = build_evidence(tmp_path / "repeat", fixture, spec)
    assert path.name == other.name and repeated == manifest == verify(path)
    partitions = {item.partition: item for item in manifest.partitions}
    assert [item.candidates for item in manifest.partitions] == [10, 6, 6, 4]
    assert manifest.separation_candidates == 6
    assert partitions["train"].feature_exclusions == {"warmup": 2, "missing_feature": 2}
    assert partitions["holdout"].label_counts is None
    assert partitions["holdout"].all_labels_eligible is None
    assert (path / "labels-holdout.parquet").exists()
    with pytest.raises(ValueError, match="Holdout"):
        list(feature_batches(path, Partition.HOLDOUT))
    features = [
        row
        for batch in feature_batches(path, Partition.TRAIN, batch_rows=2)
        for row in batch.to_pylist()
    ]
    assert all("reference_return" not in row and "target_class" not in row for row in features)
    assert len(features) == 10
    for row in features:
        for field, time in row.items():
            if field.startswith("a_") and time is not None:
                assert time <= row["decision_at"]
    first = next(
        row
        for row in features
        if row["instrument_id"] == "EQ00" and row["session"] == fixture.dates[2]
    )
    assert first["f_sma"] == pytest.approx(98.5)
    assert first["f_regime"] is not None
    assert participants(features, first["decision_at"]) == {"EQ00", "EQ01"}

    train_table = pq.read_table(path / "labels-train.parquet").to_pylist()
    purged = [row for row in train_table if row["exclusion"] == "purged_partition_cutoff"]
    assert purged and all(
        row["reference_return"] is None and row["target_class"] is None for row in purged
    )
    targets = [
        row
        for batch in training_batches(path, label_name="forward", batch_rows=3)
        for row in batch.to_pylist()
    ]
    assert targets and all(
        row["label_available_at"] <= partitions["train"].window.end for row in targets
    )
    assert next(row for row in targets if row["row_id"] == first["row_id"])[
        "reference_return"
    ] == Decimal("0.142857142857")

    altered_fixture, altered, _ = evidence(tmp_path / "perturb", changed=True)
    mutated, mutated_manifest = build_evidence(tmp_path / "mutated", altered_fixture, altered)
    assert mutated_manifest.dataset_id != manifest.dataset_id
    assert pq.read_table(path / "features-train.parquet").equals(
        pq.read_table(mutated / "features-train.parquet")
    )
    assert pq.read_table(path / "labels-train.parquet").equals(
        pq.read_table(mutated / "labels-train.parquet")
    )
    assert not pq.read_table(path / "features-test.parquet").equals(
        pq.read_table(mutated / "features-test.parquet")
    )

    with (path / "labels-test.parquet").open("ab") as stream:
        stream.write(b"tamper")
    with pytest.raises(ValueError, match="checksum"):
        verify(path)
    # The training accessor does not open the damaged test or holdout target.
    assert sum(batch.num_rows for batch in training_batches(path, label_name="forward")) == len(
        targets
    )


def participants(rows, decision):
    return {row["instrument_id"] for row in rows if row["decision_at"] == decision}


def test_delayed_daily_and_explicit_missing_policy(tmp_path):
    fixture, spec, _ = evidence(tmp_path, delays={("EQ00", 3): 120, (BENCHMARK, 2): 120})
    spec = spec.model_copy(update={"missing_features": "keep_null"})
    path, _ = build_evidence(tmp_path / "output", fixture, spec)
    feature = pq.read_table(path / "features-train.parquet").to_pylist()
    late = next(
        row
        for row in feature
        if row["session"] == fixture.dates[3] and row["instrument_id"] == "EQ00"
    )
    assert late["feature_exclusion"] == "decision_close_unavailable"
    assert late["f_sma"] is None
    label_rows = pq.read_table(path / "labels-train.parquet").to_pylist()
    earlier = next(
        row
        for row in feature
        if row["session"] == fixture.dates[2] and row["instrument_id"] == "EQ00"
    )
    assert earlier["f_excess"] is None
    result = next(
        row
        for row in label_rows
        if row["label_name"] == "binary" and row["row_id"] == earlier["row_id"]
    )
    assert result["eligible"] and result["label_available_at"] > result["outcome_at"]
    retained = next(
        row
        for row in feature
        if row["session"] == fixture.dates[1] and row["instrument_id"] == "EQ00"
    )
    assert retained["feature_eligible"] and retained["f_vol"] is None


def test_cli_plan_build_integrity_and_split_validation(tmp_path, capsys):
    fixture, spec, entries = evidence(tmp_path)
    bundle = tmp_path / "bundle.json"
    write_bundle(bundle, fixture, spec, entries)
    output = tmp_path / "output"

    def cli(action, *args):
        code = main(["ml-dataset-" + action, *map(str, args)])
        captured = capsys.readouterr()
        assert code == 0, captured.err
        return json.loads(captured.out)

    planned = cli("plan", "--bundle", bundle)
    assert planned["classification"] == "synthetic_exploratory"
    assert "holdout" in planned["partitions"] and not output.exists()
    payload = cli(
        "build", "--bundle", bundle, "--warehouse", tmp_path / "warehouse", "--output", output
    )
    opts = ("--dataset", payload["path"])
    assert cli("verify", *opts)["verified"]
    assert cli("inspect", *opts)["columns"][0]["name"] == "sma"
    assert cli("report", *opts)["partitions"][-1]["label_counts"] is None
    with pytest.raises(ValueError, match="required separation"):
        plan(spec.model_copy(update={"separation_sessions": 2}), fixture.calendar)
    raw = json.loads(bundle.read_text())
    raw["spec"]["classification"] = "authoritative"
    bundle.write_text(json.dumps(raw))
    assert main(["ml-dataset-plan", "--bundle", str(bundle)]) == 1


def test_bounded_parquet_writer(tmp_path):
    import pyarrow as pa

    from quantedge.research.ml_dataset.storage import BatchWriter

    path = tmp_path / "chunks.parquet"
    writer = BatchWriter(path, pa.schema([("value", pa.int64())]), batch_rows=7)
    for index in range(100):
        writer.append({"value": index})
    writer.close()
    with pq.ParquetFile(path) as reader:
        groups = [reader.metadata.row_group(i).num_rows for i in range(reader.num_row_groups)]
    assert groups == [7] * 14 + [2]


def test_lifecycle_uses_observed_availability(tmp_path):
    from datetime import timedelta

    from quantedge.market_data import (
        InstrumentLifecycleEvent,
        InstrumentLifecycleEventType,
        InstrumentRegistry,
    )

    fixture, spec, _ = evidence(tmp_path)
    effective = fixture.dates[2]
    known = fixture.calendar.session_bounds_utc(fixture.dates[3])[1] - timedelta(seconds=1)
    delayed_notice = InstrumentLifecycleEvent(
        event_id="synthetic-halt",
        instrument_id="EQ00",
        event_type=InstrumentLifecycleEventType.TEMPORARY_SUSPENSION,
        effective_date=effective,
        availability_source="OBSERVED",
        availability_time_utc=known,
        ingestion_time_utc=known,
    )
    original = fixture.registry.get("EQ00")
    registry = InstrumentRegistry.from_instruments(
        [
            original.model_copy(update={"lifecycle_events": (delayed_notice,)}),
            fixture.registry.get("EQ01"),
            fixture.registry.get(BENCHMARK),
        ]
    )
    spec = spec.model_copy(update={"instruments_sha256": digest(registry.to_canonical_json())})
    path, _ = build(
        spec,
        warehouse=fixture.warehouse,
        calendar=fixture.calendar,
        registry=registry,
        actions=CorporateActionLedger(),
        output=tmp_path / "out",
    )
    rows = pq.read_table(path / "features-train.parquet").to_pylist()
    eq00 = {row["session"]: row for row in rows if row["instrument_id"] == "EQ00"}
    assert eq00[effective]["feature_eligible"]
    assert eq00[fixture.dates[3]]["feature_exclusion"] == "outside_as_of_universe"
