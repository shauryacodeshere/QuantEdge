"""Versioned, checksum-verified storage for persisted data quality & reconciliation reports."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from quantedge.quality.contracts import (
    DatasetReconciliationReport,
    QualityReportRevisionEntry,
)
from quantedge.quality.exceptions import QualityReportIntegrityError, QualityReportNotFoundError
from quantedge.storage.contracts import resolve_safe_path, validate_safe_token


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class QualityReportReader:
    """Read checksum-verified revisions without creating directories or lockfiles."""

    def __init__(self, warehouse_root: Path) -> None:
        self._root = warehouse_root.resolve()
        self._reports_root = self._root / "gold" / "quality_reports"

    _max_artifact_bytes: int | None = 16 * 1024 * 1024

    def _read_bytes(self, path: Path) -> bytes:
        if self._max_artifact_bytes is None:
            return path.read_bytes()
        if not path.is_file() or path.stat().st_nlink != 1:
            raise QualityReportIntegrityError(
                "Quality artifact must be a single-link regular file."
            )
        with path.open("rb") as handle:
            data = handle.read(self._max_artifact_bytes + 1)
        if len(data) > self._max_artifact_bytes:
            raise QualityReportIntegrityError("Quality artifact exceeds the inspection budget.")
        return data

    def _dataset_dir(self, dataset_id: str, dataset_version: str) -> Path:
        safe_id = validate_safe_token(dataset_id, field_name="dataset_id")
        safe_ver = validate_safe_token(dataset_version, field_name="dataset_version")
        target = resolve_safe_path(self._root, "gold", "quality_reports", safe_id, safe_ver)
        if (
            self._max_artifact_bytes is not None
            and target != self._reports_root / safe_id / safe_ver
        ):
            raise QualityReportIntegrityError("Quality report directory must not be a symlink.")
        return target

    def _index_path(self, dataset_id: str, dataset_version: str) -> Path:
        ds_dir = self._dataset_dir(dataset_id, dataset_version)
        target = resolve_safe_path(ds_dir, "manifest_index.json")
        if self._max_artifact_bytes is not None and target != ds_dir / "manifest_index.json":
            raise QualityReportIntegrityError("Quality report index must not be a symlink.")
        return target

    def _read_index_unlocked(
        self, dataset_id: str, dataset_version: str
    ) -> tuple[QualityReportRevisionEntry, ...]:
        index_path = self._index_path(dataset_id, dataset_version)
        if not index_path.is_file():
            return ()
        raw = json.loads(self._read_bytes(index_path))
        if not isinstance(raw, list):
            raise QualityReportIntegrityError("Corrupted quality report manifest_index.json.")
        entries = [QualityReportRevisionEntry.model_validate(item) for item in raw]
        if any(
            (entry.dataset_id, entry.dataset_version) != (dataset_id, dataset_version)
            for entry in entries
        ) or len({entry.revision for entry in entries}) != len(entries):
            raise QualityReportIntegrityError("Inconsistent quality report revision index.")
        return tuple(sorted(entries, key=lambda r: r.revision))

    def list_revisions(
        self, *, dataset_id: str, dataset_version: str
    ) -> tuple[QualityReportRevisionEntry, ...]:
        """Return ordered report revisions for `(dataset_id, dataset_version)`."""
        return self._read_index_unlocked(dataset_id, dataset_version)

    def load_report(
        self, *, dataset_id: str, dataset_version: str, revision: int | None = None
    ) -> tuple[DatasetReconciliationReport, QualityReportRevisionEntry]:
        """Verify SHA-256 integrity and load the requested (or latest) quality report."""
        revs = self.list_revisions(dataset_id=dataset_id, dataset_version=dataset_version)
        if not revs:
            raise QualityReportNotFoundError(
                f"No quality reports persisted for {dataset_id}@{dataset_version}."
            )
        chosen = (
            revs[-1]
            if revision is None
            else next((r for r in revs if r.revision == revision), None)
        )
        if chosen is None:
            raise QualityReportNotFoundError(
                f"Quality report revision {revision} not found for {dataset_id}@{dataset_version}."
            )
        name = f"rev_{chosen.revision:04d}_{chosen.report_id}.json"
        expected = self._dataset_dir(dataset_id, dataset_version) / name
        target = resolve_safe_path(self._root, *chosen.relative_path.split("/"))
        if (
            target != expected
            or chosen.relative_path != expected.relative_to(self._root).as_posix()
        ):
            raise QualityReportIntegrityError("Invalid path for indexed quality revision.")
        if not target.is_file():
            raise QualityReportIntegrityError(
                f"Missing quality report artifact: {chosen.relative_path}"
            )
        raw_bytes = self._read_bytes(target)
        if _sha256_bytes(raw_bytes) != chosen.sha256_checksum:
            raise QualityReportIntegrityError(
                f"SHA-256 checksum mismatch on quality report {chosen.relative_path}."
            )
        report = DatasetReconciliationReport.model_validate_json(raw_bytes)
        if (
            report.report_id != chosen.report_id
            or report.dataset_id != chosen.dataset_id
            or report.dataset_version != chosen.dataset_version
            or report.dataset_snapshot_digest != chosen.dataset_snapshot_digest
            or report.reference_snapshot_id != chosen.reference_snapshot_id
            or report.ingestion_evidence_sha256 != chosen.ingestion_evidence_sha256
        ):
            raise QualityReportIntegrityError("Quality report and index identity differ.")
        return report, chosen

    def verify_all_reports(self, *, dataset_id: str, dataset_version: str) -> int:
        """Verify every persisted revision exists and passes exact SHA-256 checks."""
        revs = self.list_revisions(dataset_id=dataset_id, dataset_version=dataset_version)
        for rev in revs:
            self.load_report(
                dataset_id=dataset_id,
                dataset_version=dataset_version,
                revision=rev.revision,
            )
        return len(revs)


class QualityReportStore(QualityReportReader):
    """File-backed atomic report repository under `warehouse_root/gold/quality_reports/`.

    Design choice: Persists lightweight (~KiB) aggregated reports as checksum-verified,
    immutable JSON revisions under the warehouse Gold reporting tree rather than adding
    a 4th operational SQLite database or modifying catalog schema `1.2.0`.
    """

    _max_artifact_bytes = None

    def __init__(self, warehouse_root: Path) -> None:
        super().__init__(warehouse_root)
        self._reports_root.mkdir(parents=True, exist_ok=True)
        self._lock_path = resolve_safe_path(self._reports_root, "quality_reports.lock")

    @contextmanager
    def _writer_lock(self) -> Iterator[None]:
        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock_path.open("a+", encoding="utf-8") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def _atomic_write_bytes(self, target: Path, payload: bytes) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, target)
            dir_fd = os.open(target.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise

    def save_report(self, report: DatasetReconciliationReport) -> QualityReportRevisionEntry:
        """Persist an immutable revision of `report` cleanly without overwriting prior revs."""
        safe_id = validate_safe_token(report.dataset_id, field_name="dataset_id")
        safe_ver = validate_safe_token(report.dataset_version, field_name="dataset_version")
        safe_rep_id = validate_safe_token(report.report_id, field_name="report_id")

        with self._writer_lock():
            index_path = self._index_path(safe_id, safe_ver)
            revisions = list(self._read_index_unlocked(safe_id, safe_ver))

            payload_dict = report.model_dump(mode="json")
            # Strip volatile wall-clock timestamp only when checking semantic idempotency?
            # Keeping full SHA-256 over serialized payload ensures exact byte integrity.
            payload_bytes = (json.dumps(payload_dict, sort_keys=True, indent=2) + "\n").encode(
                "utf-8"
            )
            checksum = _sha256_bytes(payload_bytes)

            next_rev = (max((r.revision for r in revisions), default=0)) + 1
            for existing in revisions:
                if existing.report_id == safe_rep_id and existing.sha256_checksum == checksum:
                    return existing

            filename = f"rev_{next_rev:04d}_{safe_rep_id}.json"
            target_path = resolve_safe_path(self._dataset_dir(safe_id, safe_ver), filename)
            rel_path = target_path.relative_to(self._root).as_posix()
            self._atomic_write_bytes(target_path, payload_bytes)

            entry = QualityReportRevisionEntry(
                readiness_policy_version=report.readiness_policy_version,
                report_id=safe_rep_id,
                revision=next_rev,
                dataset_id=safe_id,
                dataset_version=safe_ver,
                dataset_snapshot_digest=report.dataset_snapshot_digest,
                reference_snapshot_id=report.reference_snapshot_id,
                ingestion_evidence_sha256=report.ingestion_evidence_sha256,
                relative_path=rel_path,
                sha256_checksum=checksum,
                created_at_utc=report.created_at_utc,
            )
            revisions.append(entry)
            index_bytes = (
                json.dumps([r.model_dump(mode="json") for r in revisions], indent=2) + "\n"
            ).encode("utf-8")
            self._atomic_write_bytes(index_path, index_bytes)
            return entry
