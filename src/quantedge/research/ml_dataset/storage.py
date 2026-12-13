"""Atomic publication and bounded, checksum-verified Parquet reload."""

import re
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Literal

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pydantic import Field

from quantedge.backtesting.contracts import SourceIdentityRecord, UniverseProvenance
from quantedge.backtesting.fingerprints import digest
from quantedge.features import FeatureManifest
from quantedge.research.contracts import Contract, Hash
from quantedge.research.ml_dataset.contracts import DatasetSpec, Partition
from quantedge.research.walk_forward import Window
from quantedge.storage.warehouse import _sha256_file

UTC_TIME = pa.timestamp("us", tz="UTC")
ArtifactKind = Literal["features", "labels"]


def feature_schema(spec: DatasetSpec) -> pa.Schema:
    fields = [
        ("row_id", pa.string()),
        ("instrument_id", pa.string()),
        ("session", pa.date32()),
        ("observation_at", UTC_TIME),
        ("decision_at", UTC_TIME),
        ("feature_eligible", pa.bool_()),
        ("feature_exclusion", pa.string()),
    ]
    for col in spec.columns:
        fields.extend(
            (
                (f"f_{col.name}", pa.float64() if col.field == "value" else pa.string()),
                (f"a_{col.name}", UTC_TIME),
                (f"s_{col.name}", pa.string()),
            )
        )
    return pa.schema(fields)


LABEL_SCHEMA = pa.schema(
    [
        ("row_id", pa.string()),
        ("decision_at", UTC_TIME),
        ("label_name", pa.string()),
        ("entry_scaled", pa.int64()),
        ("eligible", pa.bool_()),
        ("exclusion", pa.string()),
        ("outcome_at", UTC_TIME),
        ("label_available_at", UTC_TIME),
        ("reference_return", pa.decimal128(32, 12)),
        ("target_class", pa.string()),
        ("event", pa.string()),
    ]
)


class Artifact(Contract):
    kind: ArtifactKind
    partition: Partition
    rows: int = Field(ge=0)
    sha256: Hash

    @property
    def name(self) -> str:
        return f"{self.kind}-{self.partition}.parquet"


class PartitionSummary(Contract):
    partition: Partition
    window: Window
    candidates: int
    feature_eligible: int | None = None
    all_labels_eligible: int | None = None
    feature_exclusions: dict[str, int] | None = None
    label_counts: dict[str, dict[str, int]] | None = None


class DatasetManifest(Contract):
    schema_version: Literal["1.0"] = "1.0"
    spec: DatasetSpec
    source: SourceIdentityRecord
    features: FeatureManifest
    universe: UniverseProvenance
    feature_schema_sha256: Hash
    label_schema_sha256: Hash
    labels_sha256: Hash
    partitions: tuple[PartitionSummary, ...]
    separation_candidates: int
    artifacts: tuple[Artifact, ...]

    @property
    def dataset_id(self) -> str:
        return digest(self.model_dump(mode="json"))


class BatchWriter:
    def __init__(self, path: Path, schema: pa.Schema, batch_rows: int):
        self.writer = pq.ParquetWriter(path, schema, compression="zstd", write_statistics=False)
        self.schema = schema
        self.batch_rows = batch_rows
        self.rows = 0
        self._batch: list[Mapping[str, object]] = []

    def append(self, row: Mapping[str, object]) -> None:
        self.rows += 1
        self._batch.append(row)
        if len(self._batch) >= self.batch_rows:
            self.flush()

    def flush(self) -> None:
        if self._batch:
            self.writer.write_table(pa.Table.from_pylist(self._batch, schema=self.schema))
            self._batch.clear()

    def close(self) -> None:
        try:
            self.flush()
        finally:
            self.writer.close()


def _read_manifest(root: Path) -> DatasetManifest:
    manifest = DatasetManifest.model_validate_json((root / "manifest.json").read_bytes())
    if root.name != manifest.dataset_id or not re.fullmatch(r"[0-9a-f]{64}", root.name):
        raise ValueError("Dataset directory does not match its manifest fingerprint.")
    feature = feature_schema(manifest.spec)
    if (
        manifest.feature_schema_sha256 != digest(str(feature))
        or manifest.label_schema_sha256 != digest(str(LABEL_SCHEMA))
        or manifest.labels_sha256
        != digest([item.model_dump(mode="json") for item in manifest.spec.labels])
    ):
        raise ValueError("Dataset schema fingerprint mismatch.")
    counts = {summary.partition: summary.candidates for summary in manifest.partitions}
    partitions = {split.partition for split in manifest.spec.splits}
    expected = {(kind, partition) for partition in partitions for kind in ("features", "labels")}
    if (
        set(counts) != partitions
        or len(counts) != len(manifest.partitions)
        or {(artifact.kind, artifact.partition) for artifact in manifest.artifacts} != expected
        or len(manifest.artifacts) != len(expected)
    ):
        raise ValueError("Dataset is missing canonical partition artifacts.")
    return manifest


def _verify_artifact(root: Path, manifest: DatasetManifest, artifact: Artifact) -> Path:
    path = root / artifact.name
    if path.is_symlink() or _sha256_file(path) != artifact.sha256:
        raise ValueError("Parquet artifact checksum mismatch.")
    counts = {summary.partition: summary.candidates for summary in manifest.partitions}
    rows = counts[artifact.partition]
    schema = feature_schema(manifest.spec) if artifact.kind == "features" else LABEL_SCHEMA
    if artifact.kind == "labels":
        rows *= len(manifest.spec.labels)
    with pq.ParquetFile(path) as reader:
        if (
            not reader.schema_arrow.equals(schema)
            or reader.metadata.num_rows != artifact.rows
            or artifact.rows != rows
        ):
            raise ValueError("Parquet artifact schema or row count mismatch.")
    return path


def _select(
    root: Path, manifest: DatasetManifest, kind: ArtifactKind, partition: Partition
) -> Path:
    for artifact in manifest.artifacts:
        if (artifact.kind, artifact.partition) == (kind, partition):
            return _verify_artifact(root, manifest, artifact)
    raise ValueError("Dataset lacks the requested partition artifact.")


def verify(root: Path) -> DatasetManifest:
    """Verify all artifact checksums and metadata without decoding target rows."""
    manifest = _read_manifest(root)
    for artifact in manifest.artifacts:
        _verify_artifact(root, manifest, artifact)
    return manifest


def training_batches(
    root: Path, *, label_name: str, batch_rows: int = 4096
) -> Iterator[pa.RecordBatch]:
    """Return only eligible targets from the training partition."""
    manifest = _read_manifest(root)
    if (
        label_name not in {item.name for item in manifest.spec.labels}
        or not 1 <= batch_rows <= 8192
    ):
        raise ValueError("Unknown training label or invalid read batch size.")
    with pq.ParquetFile(_select(root, manifest, "labels", Partition.TRAIN)) as reader:
        for batch in reader.iter_batches(batch_size=batch_rows):
            selected = batch.filter(
                pc.and_(batch["eligible"], pc.equal(batch["label_name"], label_name))
            )
            if selected.num_rows:
                yield selected


def feature_batches(
    root: Path, partition: Partition, *, batch_rows: int = 4096
) -> Iterator[pa.RecordBatch]:
    """Read label-free development features without opening the holdout feature rows."""
    if partition == Partition.HOLDOUT or not 1 <= batch_rows <= 8192:
        raise ValueError("Holdout reads are unavailable in development mode.")
    manifest = _read_manifest(root)
    with pq.ParquetFile(_select(root, manifest, "features", partition)) as reader:
        yield from reader.iter_batches(batch_size=batch_rows)


def evaluation_batches(
    root: Path, partition: Partition, *, label_name: str, batch_rows: int = 4096
) -> Iterator[pa.RecordBatch]:
    """Read eligible validation or test targets within the development workflow."""
    if partition not in (Partition.VALIDATION, Partition.TEST):
        raise ValueError("Evaluation targets are limited to validation and test.")
    manifest = _read_manifest(root)
    if (
        label_name not in {item.name for item in manifest.spec.labels}
        or not 1 <= batch_rows <= 8192
    ):
        raise ValueError("Unknown evaluation label or invalid read batch size.")
    with pq.ParquetFile(_select(root, manifest, "labels", partition)) as reader:
        for batch in reader.iter_batches(batch_size=batch_rows):
            selected = batch.filter(
                pc.and_(batch["eligible"], pc.equal(batch["label_name"], label_name))
            )
            if selected.num_rows:
                yield selected


def read_manifest(root: Path) -> DatasetManifest:
    """Verify the manifest identity without accessing any partition files."""
    return _read_manifest(root)
