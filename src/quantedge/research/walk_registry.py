"""Walk-forward metadata stored alongside Phase 3E.1 trials."""

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import cast

from quantedge.research.contracts import ResultReference
from quantedge.research.registry import ExperimentRegistry, _now
from quantedge.research.walk_forward import Fold, FoldStatus, Selection, WalkForwardSpec


class WalkRegistry(ExperimentRegistry):
    @contextmanager
    def walk_session(self, spec: WalkForwardSpec, folds: tuple[Fold, ...]) -> Iterator[None]:
        with self._exclusive(".walk.lock"):
            with self._transaction() as db:
                db.executescript("""
                    CREATE TABLE IF NOT EXISTS walk_experiments (
                        id TEXT PRIMARY KEY, spec TEXT NOT NULL, created TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS walk_folds (
                        id TEXT PRIMARY KEY, walk_id TEXT NOT NULL REFERENCES walk_experiments(id),
                        ordinal INTEGER NOT NULL, plan TEXT NOT NULL, status TEXT NOT NULL,
                        attempts INTEGER NOT NULL DEFAULT 0, reason TEXT,
                        training_id TEXT, candidate_count INTEGER, selection TEXT,
                        selection_sha256 TEXT, test_result TEXT, finished TEXT,
                        UNIQUE (walk_id, ordinal)
                    );
                    CREATE TABLE IF NOT EXISTS walk_attempts (
                        fold_id TEXT NOT NULL REFERENCES walk_folds(id), ordinal INTEGER NOT NULL,
                        started TEXT NOT NULL, finished TEXT, status TEXT NOT NULL, reason TEXT,
                        PRIMARY KEY (fold_id, ordinal)
                    );
                """)
                db.execute(
                    "INSERT OR IGNORE INTO walk_experiments VALUES (?,?,?)",
                    (spec.walk_id, spec.model_dump_json(), _now()),
                )
                db.executemany(
                    """INSERT OR IGNORE INTO walk_folds (id, walk_id, ordinal, plan, status, reason)
                       VALUES (?,?,?,?,?,?)""",
                    [
                        (
                            f.fold_id,
                            f.walk_id,
                            f.index,
                            f.model_dump_json(),
                            FoldStatus.PENDING if f.test else FoldStatus.INCOMPLETE,
                            None if f.test else "insufficient_final_sessions",
                        )
                        for f in folds
                    ],
                )
                db.execute(
                    """UPDATE walk_attempts SET status='interrupted', reason='worker_lost',
                       finished=? WHERE status='running' AND fold_id IN
                       (SELECT id FROM walk_folds WHERE walk_id=?)""",
                    (_now(), spec.walk_id),
                )
                db.execute(
                    """UPDATE walk_folds SET status='interrupted', reason='worker_lost',
                       finished=? WHERE walk_id=? AND status='running'""",
                    (_now(), spec.walk_id),
                )
            yield

    def rows(self, walk_id: str) -> list[sqlite3.Row]:
        with self._transaction() as db:
            if not db.execute("SELECT 1 FROM walk_experiments WHERE id=?", (walk_id,)).fetchone():
                raise ValueError("Walk-forward experiment is not registered.")
            return db.execute(
                "SELECT * FROM walk_folds WHERE walk_id=? ORDER BY ordinal", (walk_id,)
            ).fetchall()

    def row(self, fold: Fold) -> sqlite3.Row:
        with self._transaction() as db:
            row = cast(
                sqlite3.Row | None,
                db.execute("SELECT * FROM walk_folds WHERE id=?", (fold.fold_id,)).fetchone(),
            )
            if row is None or Fold.model_validate_json(row["plan"]) != fold:
                raise ValueError("Persisted fold plan differs from pinned evidence.")
            return row

    def claim_fold(self, fold: Fold, training_id: str) -> None:
        with self._transaction() as db:
            changed = db.execute(
                """UPDATE walk_folds SET status='running', attempts=attempts+1,
                   training_id=?, reason=NULL, finished=NULL
                   WHERE id=? AND status IN ('pending', 'interrupted')
                   AND (training_id IS NULL OR training_id=?)""",
                (training_id, fold.fold_id, training_id),
            ).rowcount
            if changed != 1:
                raise RuntimeError("Fold is not claimable.")
            db.execute(
                """INSERT INTO walk_attempts (fold_id, ordinal, started, status)
                   SELECT id, attempts, ?, 'running' FROM walk_folds WHERE id=?""",
                (_now(), fold.fold_id),
            )

    def freeze(self, fold: Fold, selection: Selection, sha256: str, count: int) -> None:
        with self._transaction() as db:
            changed = db.execute(
                """UPDATE walk_folds SET selection=?, selection_sha256=?, candidate_count=?
                   WHERE id=? AND status='running' AND selection IS NULL""",
                (selection.model_dump_json(), sha256, count, fold.fold_id),
            ).rowcount
            if changed != 1:
                raise RuntimeError("Fold selection was already written.")

    def finish_fold(
        self,
        fold: Fold,
        status: FoldStatus,
        *,
        reason: str | None = None,
        result: ResultReference | None = None,
        candidate_count: int | None = None,
    ) -> None:
        if (status == FoldStatus.COMPLETED) != (result is not None):
            raise ValueError("Completed folds require verified test evidence.")
        with self._transaction() as db:
            changed = db.execute(
                """UPDATE walk_folds SET status=?, reason=?, test_result=?, finished=?,
                   candidate_count=COALESCE(?, candidate_count) WHERE id=? AND status='running'""",
                (
                    status,
                    reason,
                    result.model_dump_json() if result else None,
                    _now(),
                    candidate_count,
                    fold.fold_id,
                ),
            ).rowcount
            if changed != 1:
                raise RuntimeError("Stale fold claim.")
            db.execute(
                """UPDATE walk_attempts SET status=?, reason=?, finished=?
                   WHERE fold_id=? AND status='running'""",
                (status, reason, _now(), fold.fold_id),
            )

    def attempt_history(self, fold_id: str) -> list[dict[str, object]]:
        with self._transaction() as db:
            return [
                dict(row)
                for row in db.execute(
                    "SELECT * FROM walk_attempts WHERE fold_id=? ORDER BY ordinal", (fold_id,)
                )
            ]
