"""Strictly read-only model registry inspection without deserializing model bytes."""

from __future__ import annotations

import hashlib
import os
import platform
import re
import sqlite3
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from quantedge.backtesting.fingerprints import digest
from quantedge.core.readonly_sqlite import read_sqlite
from quantedge.research.ml_training.contracts import TrainingResult
from quantedge.research.model_registry.contracts import LifecycleEvent, ModelRecord

_HASH = re.compile(r"^[a-f0-9]{64}$")
_PACKAGES = ("scikit-learn", "numpy", "scipy", "joblib", "threadpoolctl", "pyarrow")
_SUPPORTED_VERSIONS = frozenset({"1"})
_MAX_META_BYTES = 2 * 1024 * 1024
_MAX_MODEL_BYTES = 64 * 1024 * 1024
_STREAM_CHUNK_BYTES = 64 * 1024


def _token(value: str) -> str:
    if not _HASH.fullmatch(value):
        raise ValueError("Expected a canonical SHA-256 identity.")
    return value


def _private_check(path: Path, *, directory: bool) -> None:
    info = path.lstat()
    check = stat.S_ISDIR if directory else stat.S_ISREG
    if not check(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
        raise ValueError("Expected a user-owned, non-symlink path without shared write access.")


def _read_bounded(path: Path, limit: int) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    chunks: list[bytes] = []
    total = 0
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o022
            or info.st_size > limit
        ):
            raise ValueError("Unsafe or oversized artifact file.")
        while True:
            chunk = stream.read(min(_STREAM_CHUNK_BYTES, limit + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise ValueError("Artifact file grew beyond its byte limit.")
            chunks.append(chunk)
    return b"".join(chunks)


def _stream_sha256_bounded(path: Path, limit: int) -> str:
    """Compute SHA-256 in fixed 64 KiB chunks without buffering the whole artifact."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    hasher = hashlib.sha256()
    total = 0
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o022
            or info.st_size > limit
        ):
            raise ValueError("Unsafe or oversized artifact file.")
        while True:
            chunk = stream.read(_STREAM_CHUNK_BYTES)
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise ValueError("Artifact file grew beyond its byte limit.")
            hasher.update(chunk)
    return hasher.hexdigest()


def _runtime_platform() -> str:
    return f"{platform.python_implementation()}:{platform.system()}:{platform.machine()}"


@dataclass(frozen=True, slots=True)
class ModelVerificationReport:
    model_id: str
    verified: bool
    status: str
    checksum_valid: bool
    provenance_valid: bool
    runtime_compatible: bool
    issues: tuple[str, ...]
    artifact_deserialized: bool = False
    execution_tested: bool = False


class ModelRegistryReader:
    """Read-only model metadata and opaque-checksum verifier (zero pickle/sklearn imports)."""

    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        self.db = self.root / "models.sqlite"

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        if not self.root.is_dir() or self.root.is_symlink():
            raise FileNotFoundError("Model registry directory not found.")
        _private_check(self.root, directory=True)
        if not self.db.is_file() or self.db.is_symlink():
            raise FileNotFoundError("Model registry database not found.")
        _private_check(self.db, directory=False)
        with read_sqlite(
            self.db,
            version_query="SELECT CAST(user_version AS TEXT) FROM pragma_user_version",
            versions=_SUPPORTED_VERSIONS,
        ) as conn:
            yield conn

    def list_models(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[tuple[ModelRecord, tuple[LifecycleEvent, ...]]]:
        """Return deterministically sorted models and lifecycle histories."""
        with self._connect() as conn:
            rows = conn.execute("SELECT id, record FROM models ORDER BY id").fetchall()
            matched: list[tuple[ModelRecord, tuple[LifecycleEvent, ...]]] = []
            for row in rows:
                identity = str(row["id"])
                record = ModelRecord.model_validate_json(str(row["record"]))
                history = tuple(
                    LifecycleEvent(
                        status=ev_status,
                        at=ev_at,
                        reason=ev_reason,
                    )
                    for ev_status, ev_at, ev_reason in conn.execute(
                        "SELECT status, at, reason FROM history WHERE id=? ORDER BY seq",
                        (identity,),
                    ).fetchall()
                )
                if (
                    record.model_id != identity
                    or not history
                    or history[0].status != "research_only"
                ):
                    raise ValueError("Invalid model registry identity or history.")
                if status is not None and history[-1].status != status:
                    continue
                matched.append((record, history))
        return matched[offset : offset + limit]

    def inspect(self, identity: str) -> tuple[ModelRecord, tuple[LifecycleEvent, ...]]:
        """Load one registered model's metadata and lifecycle history."""
        token = _token(identity)
        with self._connect() as conn:
            row = conn.execute("SELECT record FROM models WHERE id=?", (token,)).fetchone()
            if row is None:
                raise KeyError(token)
            record = ModelRecord.model_validate_json(str(row["record"]))
            history = tuple(
                LifecycleEvent(
                    status=ev_status,
                    at=ev_at,
                    reason=ev_reason,
                )
                for ev_status, ev_at, ev_reason in conn.execute(
                    "SELECT status, at, reason FROM history WHERE id=? ORDER BY seq",
                    (token,),
                ).fetchall()
            )
        if record.model_id != token or not history or history[0].status != "research_only":
            raise ValueError("Invalid model registry identity or history.")
        return record, history

    def verify_metadata(self, identity: str) -> ModelVerificationReport:
        """Verify opaque artifact digests and runtime compatibility without unpickling."""
        record, history = self.inspect(identity)
        issues: list[str] = []
        checksum_valid = False
        provenance_valid = False
        runtime_compatible = True

        try:
            installed = {name: version(name) for name in _PACKAGES}
        except PackageNotFoundError:
            installed = {}
            runtime_compatible = False
            issues.append("dependency_version_unavailable")
        else:
            if (
                record.training.versions != installed
                or record.python_version != platform.python_version()
                or record.platform != _runtime_platform()
            ):
                runtime_compatible = False
                issues.append("runtime_or_dependency_mismatch")

        parent = self.root / "training"
        artifact_dir = parent / _token(record.training_artifact)
        try:
            _private_check(parent, directory=True)
            _private_check(artifact_dir, directory=True)
            selection_bytes = _read_bounded(artifact_dir / "selection.json", _MAX_META_BYTES)
            result_bytes = _read_bounded(artifact_dir / "result.json", _MAX_META_BYTES)
            expected_dir_id = digest(
                {
                    "result": hashlib.sha256(result_bytes).hexdigest(),
                    "selection": hashlib.sha256(selection_bytes).hexdigest(),
                }
            )
            if expected_dir_id != record.training_artifact:
                issues.append("training_artifact_digest_mismatch")
            else:
                result = TrainingResult.model_validate_json(result_bytes)
                frozen = TrainingResult.model_validate_json(selection_bytes)
                if (
                    result.model_copy(
                        update={
                            "test": None,
                            "test_exclusion": None,
                            "partitions": result.partitions[:2],
                        }
                    )
                    != frozen
                ):
                    issues.append("selection_result_mismatch")
                elif result != record.training:
                    issues.append("registered_training_mismatch")
                else:
                    provenance_valid = True

            model_path = artifact_dir / "model.pkl"
            if not record.training.selected_sha256:
                if model_path.exists():
                    issues.append("unexpected_model_artifact")
                else:
                    checksum_valid = True
            else:
                actual_sha = _stream_sha256_bounded(model_path, _MAX_MODEL_BYTES)
                if (
                    actual_sha != record.trust.model_sha256
                    or actual_sha != record.training.selected_sha256
                ):
                    issues.append("model_checksum_mismatch")
                else:
                    checksum_valid = True
        except FileNotFoundError:
            issues.append("artifact_file_missing")
        except (OSError, ValueError):
            issues.append("artifact_unreadable_or_invalid")

        verified = checksum_valid and provenance_valid and runtime_compatible and not issues
        status = (
            "verified"
            if verified
            else "verification_failed"
            if history[-1].status == "research_only"
            else "inactive_unverified"
        )
        return ModelVerificationReport(
            model_id=record.model_id,
            verified=verified,
            status=status,
            checksum_valid=checksum_valid,
            provenance_valid=provenance_valid,
            runtime_compatible=runtime_compatible,
            issues=tuple(issues),
            artifact_deserialized=False,
            execution_tested=False,
        )
