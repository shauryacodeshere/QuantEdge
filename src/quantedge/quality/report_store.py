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
from quantedge.quality.exceptions import QualityReportIntegrityError
from quantedge.storage.contracts import resolve_safe_path, validate_safe_token


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class QualityReportStore:
    """File-backed atomic report repository under `warehouse_root/gold/quality_reports/`.

    Design choice: Persists lightweight (~KiB) aggregated reports as checksum-verified,
    immutable JSON revisions under the warehouse Gold reporting tree rather than adding
    a 4th operational SQLite database or modifying catalog schema `1.2.0`.
    """

    def __init__(self, warehouse_root: Path) -> None:
        self._root = warehouse_root.resolve()
        self._reports_root = resolve_safe_path(self._root, "gold", "quality_reports")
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

    def _dataset_dir(self, dataset_id: str, dataset_version: str) -> Path:
        safe_id = validate_safe_token(dataset_id, field_name="dataset_id")
        safe_ver = validate_safe_token(dataset_version, field_name="dataset_version")
        return resolve_safe_path(self._reports_root, safe_id, safe_ver)

    def _index_path(self, dataset_id: str, dataset_version: str) -> Path:
        ds_dir = self._dataset_dir(dataset_id, dataset_version)
        return resolve_safe_path(ds_dir, "manifest_index.json")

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

    def _read_index_unlocked(
        self, dataset_id: str, dataset_version: str
    ) -> tuple[QualityReportRevisionEntry, ...]:
        index_path = self._index_path(dataset_id, dataset_version)
        if not index_path.is_file():
            return ()
        raw = json.loads(index_path.read_text(encoding="utf-8"))
        if not isinstance(raw, list):
            raise QualityReportIntegrityError("Corrupted quality report manifest_index.json.")
        entries = [QualityReportRevisionEntry.model_validate(item) for item in raw]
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
            raise QualityReportIntegrityError(
                f"No quality reports persisted for {dataset_id}@{dataset_version}."
            )
        chosen = (
            revs[-1]
            if revision is None
            else next((r for r in revs if r.revision == revision), None)
        )
        if chosen is None:
            raise QualityReportIntegrityError(
                f"Quality report revision {revision} not found for {dataset_id}@{dataset_version}."
            )
        target = resolve_safe_path(self._root, *chosen.relative_path.split("/"))
        if not target.is_file():
            raise QualityReportIntegrityError(
                f"Missing quality report artifact: {chosen.relative_path}"
            )
        raw_bytes = target.read_bytes()
        if _sha256_bytes(raw_bytes) != chosen.sha256_checksum:
            raise QualityReportIntegrityError(
                f"SHA-256 checksum mismatch on quality report {chosen.relative_path}."
            )
        return DatasetReconciliationReport.model_validate_json(raw_bytes.decode("utf-8")), chosen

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
