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
