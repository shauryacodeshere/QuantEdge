"""Read-only CLI for bounded synthetic health fixtures."""

import json
import sqlite3
import sys
from pathlib import Path

from pydantic import ValidationError

from quantedge.monitoring.alerts import AlertStore, AlertStoreError
from quantedge.monitoring.health import HealthInspection, evaluate_health

_MAX_BYTES = 8 * 1024 * 1024


class _InputError(ValueError):
    pass


def read_inspection(path: Path) -> HealthInspection:
    try:
        if not path.is_file():
            raise OSError("Evidence must be a local regular file.")
        with path.open("rb") as stream:
            body = stream.read(_MAX_BYTES + 1)
    except OSError as exc:
        raise _InputError("health_evidence_unreadable") from exc
    if len(body) > _MAX_BYTES:
        raise _InputError("health_evidence_too_large")
    try:
        return HealthInspection.model_validate_json(body)
    except ValidationError as exc:
        raise _InputError("health_evidence_invalid") from exc


def inspect_health(evidence_file: Path) -> int:
    try:
        report = evaluate_health(read_inspection(evidence_file))
    except _InputError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    print(
        json.dumps(
            {**report.model_dump(mode="json"), "fingerprint_sha256": report.fingerprint_sha256},
            indent=2,
        )
    )
    return 0


def record_alerts(database: Path, evidence_file: Path) -> int:
    try:
        inspection = read_inspection(evidence_file)
        store = AlertStore(database) if database.exists() else AlertStore.initialize(database)
        store.record(inspection)
    except _InputError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    except (sqlite3.Error, OSError, AlertStoreError, ValidationError):
        print(json.dumps({"error": "alert_record_failed"}), file=sys.stderr)
        return 2
    print(json.dumps({"status": "recorded", "scope": "synthetic"}))
    return 0


def inspect_alerts(database: Path, *, history: bool, limit: int) -> int:
    try:
        store = AlertStore(database)
        rows = store.history(limit=limit) if history else store.active(limit=limit)
    except (sqlite3.Error, OSError, AlertStoreError, ValidationError):
        print(json.dumps({"error": "alert_inspection_failed"}), file=sys.stderr)
        return 2
    print(
        json.dumps(
            {
                "scope": "synthetic",
                "view": "history" if history else "active",
                "records": [row.model_dump(mode="json") for row in rows],
            },
            indent=2,
        )
    )
    return 0


def inspect_operations(database: Path) -> int:
    try:
        result = AlertStore(database).operational_status()
    except (sqlite3.Error, OSError, AlertStoreError, ValidationError):
        print(json.dumps({"error": "operational_status_unavailable"}), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2))
    return 0
