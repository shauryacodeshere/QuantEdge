"""Sequential SQLite trial registry with crash recovery and durable attempt history."""

import fcntl
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

from quantedge.research.contracts import ExperimentSpec, ResultReference, TrialConfig, TrialStatus


def _now() -> str:
    return datetime.now(UTC).isoformat()


class ExperimentRegistry:
    def __init__(self, path: Path):
        self.path = path.resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._transaction() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1):
                raise ValueError("Unsupported experiment registry schema.")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS experiments (
                    id TEXT PRIMARY KEY, spec TEXT NOT NULL, base_parameters TEXT NOT NULL,
                    created TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS trials (
                    id TEXT PRIMARY KEY, experiment_id TEXT NOT NULL REFERENCES experiments(id),
                    config TEXT NOT NULL, resolved_parameters TEXT, status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0, result TEXT, reason TEXT,
                    replay_run_id TEXT,
                    created TEXT NOT NULL, finished TEXT
                );
                CREATE INDEX IF NOT EXISTS trial_experiment ON trials(experiment_id, status);
                CREATE TABLE IF NOT EXISTS attempts (
                    trial_id TEXT NOT NULL REFERENCES trials(id), ordinal INTEGER NOT NULL,
                    started TEXT NOT NULL, finished TEXT, status TEXT NOT NULL, reason TEXT,
                    PRIMARY KEY(trial_id, ordinal)
                );
                PRAGMA user_version = 1;
            """)

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.row_factory = sqlite3.Row
            yield db

    @contextmanager
    def _exclusive(self, suffix: str = ".lock") -> Iterator[None]:
        # The kernel releases this local advisory lock when a process dies.
        with self.path.with_suffix(self.path.suffix + suffix).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield

    @contextmanager
    def session(self, spec: ExperimentSpec, base_parameters: str) -> Iterator[None]:
        with self._exclusive():
            with self._transaction() as db:
                db.execute(
                    "INSERT OR IGNORE INTO experiments VALUES (?, ?, ?, ?)",
                    (spec.experiment_id, spec.model_dump_json(), base_parameters, _now()),
                )
                db.execute(
                    """UPDATE attempts SET status='interrupted', finished=?, reason='worker_lost'
                    WHERE status='running' AND trial_id IN
                    (SELECT id FROM trials WHERE experiment_id=?)""",
                    (_now(), spec.experiment_id),
                )
                db.execute(
                    """UPDATE trials SET status='interrupted', finished=?, reason='worker_lost'
                    WHERE experiment_id=? AND status='running'""",
                    (_now(), spec.experiment_id),
                )
            yield

    def get(self, trial_id: str) -> sqlite3.Row | None:
        with self._transaction() as db:
            return cast(
                sqlite3.Row | None,
                db.execute("SELECT * FROM trials WHERE id=?", (trial_id,)).fetchone(),
            )

    def enqueue(self, trial: TrialConfig) -> None:
        with self._transaction() as db:
            db.execute(
                """INSERT OR IGNORE INTO trials (id, experiment_id, config, status, created)
                VALUES (?, ?, ?, 'pending', ?)""",
                (trial.trial_id, trial.experiment_id, trial.model_dump_json(), _now()),
            )

    def claim(self, trial: TrialConfig, max_attempts: int) -> int | None:
        with self._transaction() as db:
            row = db.execute(
                """UPDATE trials SET status='running', attempts=attempts+1,
                finished=NULL, reason=NULL
                WHERE id=? AND status IN ('pending', 'interrupted') AND attempts<?
                RETURNING attempts""",
                (trial.trial_id, max_attempts),
            ).fetchone()
            if row is None:
                return None
            attempt = int(row[0])
            db.execute(
                """INSERT INTO attempts (trial_id, ordinal, started, status)
                VALUES (?, ?, ?, 'running')""",
                (trial.trial_id, attempt, _now()),
            )
            return attempt

    def resolve_parameters(self, trial_id: str, attempt: int, parameters: str) -> None:
        with self._transaction() as db:
            changed = db.execute(
                """UPDATE trials SET resolved_parameters=? WHERE id=? AND attempts=?
                AND status='running'""",
                (parameters, trial_id, attempt),
            ).rowcount
            if changed != 1:
                raise RuntimeError("Stale trial claim.")

    def save_replay(self, trial_id: str, attempt: int, run_id: str) -> None:
        with self._transaction() as db:
            changed = db.execute(
                """UPDATE trials SET replay_run_id=? WHERE id=? AND attempts=?
                AND status='running' AND replay_run_id IS NULL""",
                (run_id, trial_id, attempt),
            ).rowcount
            if changed != 1:
                raise RuntimeError("Stale trial claim or duplicate replay reference.")

    def _finish(
        self,
        trial_id: str,
        attempt: int,
        status: TrialStatus,
        *,
        result: ResultReference | None = None,
        reason: str | None = None,
    ) -> None:
        if status not in (TrialStatus.COMPLETED, TrialStatus.FAILED, TrialStatus.INTERRUPTED):
            raise ValueError("A terminal attempt status is required.")
        if (status == TrialStatus.COMPLETED) != (result is not None):
            raise ValueError("Completed attempts require a verified artifact reference.")
        with self._transaction() as db:
            now = _now()
            changed = db.execute(
                """UPDATE trials SET status=?, result=?, reason=?, finished=?
                WHERE id=? AND attempts=? AND status='running'""",
                (
                    status,
                    result.model_dump_json() if result else None,
                    reason,
                    now,
                    trial_id,
                    attempt,
                ),
            ).rowcount
            if changed != 1:
                raise RuntimeError("Stale trial claim.")
            db.execute(
                """UPDATE attempts SET status=?, finished=?, reason=?
                WHERE trial_id=? AND ordinal=?""",
                (status, now, reason, trial_id, attempt),
            )

    def experiment_trials(self, experiment_id: str) -> list[sqlite3.Row]:
        with self._transaction() as db:
            if (
                db.execute("SELECT 1 FROM experiments WHERE id=?", (experiment_id,)).fetchone()
                is None
            ):
                raise ValueError("Experiment is not registered.")
            return db.execute(
                "SELECT * FROM trials WHERE experiment_id=? ORDER BY id", (experiment_id,)
            ).fetchall()
