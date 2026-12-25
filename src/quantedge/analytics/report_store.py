"""Atomic checksummed report envelopes, keyed by source run and logical identity."""

import json
import os
import tempfile
from pathlib import Path

from quantedge.analytics.contracts import PerformanceReport, digest
from quantedge.analytics.engine import logical_digest
from quantedge.storage import resolve_safe_path, validate_safe_token


class ReportStore:
    def __init__(self, warehouse_root: Path) -> None:
        self.root = resolve_safe_path(warehouse_root, "gold", "analytics")

    def path(self, report_id: str) -> Path:
        token = validate_safe_token(report_id, field_name="report_id")
        return resolve_safe_path(self.root, token + ".json")

    def save(self, report: PerformanceReport) -> str:
        if report.identity.config_sha256 != digest(
            report.config.model_dump(mode="json", exclude_unset=report.schema_version != "1.2")
        ) or report.identity.logical_sha256 != logical_digest(report):
            raise ValueError("Invalid logical report fingerprint.")
        report_id = digest([report.source.run_id, report.identity.logical_sha256])
        target = self.path(report_id)
        target.parent.mkdir(parents=True, exist_ok=True)
        data = report.model_dump(mode="json", exclude_unset=report.schema_version != "1.2")
        fd, tmp = tempfile.mkstemp(dir=target.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(
                    {"sha256": digest(data), "report": data},
                    handle,
                    allow_nan=False,
                    separators=(",", ":"),
                )
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, target)
        finally:
            Path(tmp).unlink(missing_ok=True)
        return report_id

    def load(self, report_id: str) -> PerformanceReport:
        envelope = json.loads(self.path(report_id).read_bytes())
        data = envelope["report"]
        if digest(data) != envelope["sha256"]:
            raise ValueError("Analytics report checksum mismatch.")
        report = PerformanceReport.model_validate(data)
        # Check the serialized schema so new defaults do not invalidate historical envelopes.
        logical_data = {k: v for k, v in data.items() if k != "identity"}
        logical_data["source"] = {k: v for k, v in data["source"].items() if k != "run_id"}
        logical = digest(logical_data)
        if (
            report.identity.config_sha256 != digest(data["config"])
            or report.identity.logical_sha256 != logical
            or digest([report.source.run_id, logical]) != report_id
        ):
            raise ValueError("Analytics report identity mismatch.")
        return report


class ReportReader:
    """Strictly read-only access to checksummed analytics reports."""

    def __init__(self, warehouse_root: Path) -> None:
        self._root = warehouse_root.resolve()
        self.root = resolve_safe_path(self._root, "gold", "analytics")

    def path(self, report_id: str) -> Path:
        token = validate_safe_token(report_id, field_name="report_id")
        return resolve_safe_path(self.root, token + ".json")

    def list_report_ids(self, *, limit: int | None = None, offset: int = 0) -> tuple[str, ...]:
        """Return deterministically sorted valid report IDs without creating directories."""
        if not self.root.is_dir():
            return ()
        report_ids: list[str] = []
        for entry in self.root.iterdir():
            if entry.suffix != ".json" or entry.name.startswith("."):
                continue
            if not entry.is_file() or entry.is_symlink():
                continue
            try:
                token = validate_safe_token(entry.stem, field_name="report_id")
            except ValueError:
                continue
            report_ids.append(token)
        report_ids.sort()
        if limit is None:
            return tuple(report_ids[offset:])
        return tuple(report_ids[offset : offset + limit])

    def load(self, report_id: str) -> PerformanceReport:
        """Load and verify a stored report envelope without writing anything."""
        target = self.path(report_id)
        if not target.is_file() or target.is_symlink():
            raise FileNotFoundError(f"Analytics report {report_id!r} not found.")
        envelope = json.loads(target.read_bytes())
        if not isinstance(envelope, dict) or "report" not in envelope or "sha256" not in envelope:
            raise ValueError("Invalid analytics report envelope.")
        data = envelope["report"]
        if digest(data) != envelope["sha256"]:
            raise ValueError("Analytics report checksum mismatch.")
        report = PerformanceReport.model_validate(data)
        logical_data = {k: v for k, v in data.items() if k != "identity"}
        logical_data["source"] = {k: v for k, v in data["source"].items() if k != "run_id"}
        logical = digest(logical_data)
        if (
            report.identity.config_sha256 != digest(data["config"])
            or report.identity.logical_sha256 != logical
            or digest([report.source.run_id, logical]) != report_id
        ):
            raise ValueError("Analytics report identity mismatch.")
        return report
