"""Strictly read-only SQLite readers for experiment and walk-forward registries."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from quantedge.core.readonly_sqlite import read_sqlite
from quantedge.research.contracts import (
    ExperimentSpec,
    ResultReference,
    TrialConfig,
    TrialStatus,
)
from quantedge.research.walk_forward import Fold, FoldStatus, Selection, WalkForwardSpec

_SUPPORTED_VERSIONS = frozenset({"1"})


@dataclass(frozen=True, slots=True)
class StoredExperiment:
    experiment_id: str
    spec: ExperimentSpec
    created_at_utc: datetime
    counts_by_status: dict[str, int]


@dataclass(frozen=True, slots=True)
class StoredTrial:
    trial_id: str
    experiment_id: str
    config: TrialConfig
    status: TrialStatus
    attempts: int
    reason: str | None
    replay_run_id: str | None
    result: ResultReference | None
    created_at_utc: datetime
    finished_at_utc: datetime | None


@dataclass(frozen=True, slots=True)
class StoredWalk:
    walk_id: str
    spec: WalkForwardSpec
    created_at_utc: datetime
    counts_by_status: dict[str, int]


@dataclass(frozen=True, slots=True)
class StoredFold:
    fold_id: str
    walk_id: str
    index: int
    plan: Fold
    status: FoldStatus
    attempts: int
    reason: str | None
    training_id: str | None
    candidate_count: int | None
    selection: Selection | None
    selection_sha256: str | None
    test_result: ResultReference | None
    finished_at_utc: datetime | None


def _parse_utc(raw: str) -> datetime:
    return datetime.fromisoformat(raw)


def _opt_utc(raw: str | None) -> datetime | None:
    return None if raw is None else _parse_utc(raw)


def _has_table(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row is not None


class ExperimentRegistryReader:
    """Read-only access to Phase 3E.1 experiments and trials without creation or locking."""

    def __init__(self, path: Path) -> None:
        self.path = path.resolve()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        if not self.path.is_file() or self.path.is_symlink():
            raise FileNotFoundError("Experiment registry database not found.")
        with read_sqlite(
            self.path,
            version_query="SELECT CAST(user_version AS TEXT) FROM pragma_user_version",
            versions=_SUPPORTED_VERSIONS,
        ) as conn:
            yield conn

    def list_experiments(self, *, limit: int = 50, offset: int = 0) -> list[StoredExperiment]:
        with self._connect() as conn:
            if not _has_table(conn, "experiments"):
                return []
            rows = conn.execute(
                "SELECT id, spec, created FROM experiments ORDER BY id LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
            result: list[StoredExperiment] = []
            for row in rows:
                exp_id = str(row["id"])
                counts = {
                    str(r["status"]): int(r["cnt"])
                    for r in conn.execute(
                        "SELECT status, COUNT(*) AS cnt FROM trials "
                        "WHERE experiment_id=? GROUP BY status ORDER BY status",
                        (exp_id,),
                    ).fetchall()
                }
                spec = ExperimentSpec.model_validate_json(str(row["spec"]))
                result.append(
                    StoredExperiment(
                        experiment_id=exp_id,
                        spec=spec,
                        created_at_utc=_parse_utc(str(row["created"])),
                        counts_by_status=counts,
                    )
                )
            return result

    def get_experiment(self, experiment_id: str) -> StoredExperiment | None:
        with self._connect() as conn:
            if not _has_table(conn, "experiments"):
                return None
            row = conn.execute(
                "SELECT id, spec, created FROM experiments WHERE id=?", (experiment_id,)
            ).fetchone()
            if row is None:
                return None
            counts = {
                str(r["status"]): int(r["cnt"])
                for r in conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM trials "
                    "WHERE experiment_id=? GROUP BY status ORDER BY status",
                    (experiment_id,),
                ).fetchall()
            }
            spec = ExperimentSpec.model_validate_json(str(row["spec"]))
            return StoredExperiment(
                experiment_id=str(row["id"]),
                spec=spec,
                created_at_utc=_parse_utc(str(row["created"])),
                counts_by_status=counts,
            )

    def list_trials(
        self,
        experiment_id: str,
        *,
        status: TrialStatus | None = None,
        limit: int | None = 50,
        offset: int = 0,
    ) -> list[StoredTrial]:
        with self._connect() as conn:
            if not _has_table(conn, "experiments") or not _has_table(conn, "trials"):
                raise KeyError(experiment_id)
            exists = conn.execute(
                "SELECT 1 FROM experiments WHERE id=?", (experiment_id,)
            ).fetchone()
            if exists is None:
                raise KeyError(experiment_id)
            if status is None and limit is None:
                rows = conn.execute(
                    "SELECT id, experiment_id, config, status, attempts, reason, replay_run_id, "
                    "result, created, finished FROM trials WHERE experiment_id=? ORDER BY id",
                    (experiment_id,),
                ).fetchall()
            elif status is None:
                rows = conn.execute(
                    "SELECT id, experiment_id, config, status, attempts, reason, replay_run_id, "
                    "result, created, finished FROM trials WHERE experiment_id=? "
                    "ORDER BY id LIMIT ? OFFSET ?",
                    (experiment_id, limit, offset),
                ).fetchall()
            elif limit is None:
                rows = conn.execute(
                    "SELECT id, experiment_id, config, status, attempts, reason, replay_run_id, "
                    "result, created, finished FROM trials WHERE experiment_id=? AND status=? "
                    "ORDER BY id",
                    (experiment_id, status.value),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, experiment_id, config, status, attempts, reason, replay_run_id, "
                    "result, created, finished FROM trials WHERE experiment_id=? AND status=? "
                    "ORDER BY id LIMIT ? OFFSET ?",
                    (experiment_id, status.value, limit, offset),
                ).fetchall()
            return [
                StoredTrial(
                    trial_id=str(row["id"]),
                    experiment_id=str(row["experiment_id"]),
                    config=TrialConfig.model_validate_json(str(row["config"])),
                    status=TrialStatus(str(row["status"])),
                    attempts=int(row["attempts"]),
                    reason=None if row["reason"] is None else str(row["reason"]),
                    replay_run_id=(
                        None if row["replay_run_id"] is None else str(row["replay_run_id"])
                    ),
                    result=(
                        None
                        if row["result"] is None
                        else ResultReference.model_validate_json(str(row["result"]))
                    ),
                    created_at_utc=_parse_utc(str(row["created"])),
                    finished_at_utc=_opt_utc(
                        None if row["finished"] is None else str(row["finished"])
                    ),
                )
                for row in rows
            ]


class WalkRegistryReader:
    """Read-only access to Phase 3F.1 walk-forward experiments and folds."""

    def __init__(self, path: Path) -> None:
        self.path = path.resolve()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        if not self.path.is_file() or self.path.is_symlink():
            raise FileNotFoundError("Walk-forward registry database not found.")
        with read_sqlite(
            self.path,
            version_query="SELECT CAST(user_version AS TEXT) FROM pragma_user_version",
            versions=_SUPPORTED_VERSIONS,
        ) as conn:
            yield conn

    def list_walks(self, *, limit: int = 50, offset: int = 0) -> list[StoredWalk]:
        with self._connect() as conn:
            if not _has_table(conn, "walk_experiments"):
                return []
            rows = conn.execute(
                "SELECT id, spec, created FROM walk_experiments ORDER BY id LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
            result: list[StoredWalk] = []
            for row in rows:
                walk_id = str(row["id"])
                counts = (
                    {
                        str(r["status"]): int(r["cnt"])
                        for r in conn.execute(
                            "SELECT status, COUNT(*) AS cnt FROM walk_folds "
                            "WHERE walk_id=? GROUP BY status ORDER BY status",
                            (walk_id,),
                        ).fetchall()
                    }
                    if _has_table(conn, "walk_folds")
                    else {}
                )
                spec = WalkForwardSpec.model_validate_json(str(row["spec"]))
                result.append(
                    StoredWalk(
                        walk_id=walk_id,
                        spec=spec,
                        created_at_utc=_parse_utc(str(row["created"])),
                        counts_by_status=counts,
                    )
                )
            return result

    def get_walk(self, walk_id: str) -> StoredWalk | None:
        with self._connect() as conn:
            if not _has_table(conn, "walk_experiments"):
                return None
            row = conn.execute(
                "SELECT id, spec, created FROM walk_experiments WHERE id=?", (walk_id,)
            ).fetchone()
            if row is None:
                return None
            counts = (
                {
                    str(r["status"]): int(r["cnt"])
                    for r in conn.execute(
                        "SELECT status, COUNT(*) AS cnt FROM walk_folds "
                        "WHERE walk_id=? GROUP BY status ORDER BY status",
                        (walk_id,),
                    ).fetchall()
                }
                if _has_table(conn, "walk_folds")
                else {}
            )
            return StoredWalk(
                walk_id=str(row["id"]),
                spec=WalkForwardSpec.model_validate_json(str(row["spec"])),
                created_at_utc=_parse_utc(str(row["created"])),
                counts_by_status=counts,
            )

    def list_folds(
        self,
        walk_id: str,
        *,
        status: FoldStatus | None = None,
        limit: int | None = 50,
        offset: int = 0,
    ) -> list[StoredFold]:
        with self._connect() as conn:
            if not _has_table(conn, "walk_experiments") or not _has_table(conn, "walk_folds"):
                raise KeyError(walk_id)
            exists = conn.execute(
                "SELECT 1 FROM walk_experiments WHERE id=?", (walk_id,)
            ).fetchone()
            if exists is None:
                raise KeyError(walk_id)
            if status is None and limit is None:
                rows = conn.execute(
                    "SELECT id, walk_id, ordinal, plan, status, attempts, reason, training_id, "
                    "candidate_count, selection, selection_sha256, test_result, finished "
                    "FROM walk_folds WHERE walk_id=? ORDER BY ordinal",
                    (walk_id,),
                ).fetchall()
            elif status is None:
                rows = conn.execute(
                    "SELECT id, walk_id, ordinal, plan, status, attempts, reason, training_id, "
                    "candidate_count, selection, selection_sha256, test_result, finished "
                    "FROM walk_folds WHERE walk_id=? ORDER BY ordinal LIMIT ? OFFSET ?",
                    (walk_id, limit, offset),
                ).fetchall()
            elif limit is None:
                rows = conn.execute(
                    "SELECT id, walk_id, ordinal, plan, status, attempts, reason, training_id, "
                    "candidate_count, selection, selection_sha256, test_result, finished "
                    "FROM walk_folds WHERE walk_id=? AND status=? ORDER BY ordinal",
                    (walk_id, status.value),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, walk_id, ordinal, plan, status, attempts, reason, training_id, "
                    "candidate_count, selection, selection_sha256, test_result, finished "
                    "FROM walk_folds WHERE walk_id=? AND status=? "
                    "ORDER BY ordinal LIMIT ? OFFSET ?",
                    (walk_id, status.value, limit, offset),
                ).fetchall()
            return [
                StoredFold(
                    fold_id=str(row["id"]),
                    walk_id=str(row["walk_id"]),
                    index=int(row["ordinal"]),
                    plan=Fold.model_validate_json(str(row["plan"])),
                    status=FoldStatus(str(row["status"])),
                    attempts=int(row["attempts"]),
                    reason=None if row["reason"] is None else str(row["reason"]),
                    training_id=None if row["training_id"] is None else str(row["training_id"]),
                    candidate_count=(
                        None if row["candidate_count"] is None else int(row["candidate_count"])
                    ),
                    selection=(
                        None
                        if row["selection"] is None
                        else Selection.model_validate_json(str(row["selection"]))
                    ),
                    selection_sha256=(
                        None if row["selection_sha256"] is None else str(row["selection_sha256"])
                    ),
                    test_result=(
                        None
                        if row["test_result"] is None
                        else ResultReference.model_validate_json(str(row["test_result"]))
                    ),
                    finished_at_utc=_opt_utc(
                        None if row["finished"] is None else str(row["finished"])
                    ),
                )
                for row in rows
            ]


def parse_selection_parameters(selection: Selection) -> dict[str, object]:
    """Decode validated JSON parameter dict from a frozen walk-forward selection."""
    raw = json.loads(selection.parameters_json)
    if not isinstance(raw, dict):
        raise ValueError("Frozen selection parameters must be a JSON object.")
    return raw
