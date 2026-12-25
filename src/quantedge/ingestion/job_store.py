"""Transactional SQLite persistent store for ingestion plans, jobs, and worker leases."""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from quantedge.ingestion.jobs import (
    TERMINAL_JOB_STATUSES,
    DuplicateJobError,
    FailureCategory,
    IngestionJobAttemptRecord,
    IngestionJobError,
    IngestionJobRecord,
    InvalidJobTransitionError,
    JobStatus,
    PlanStatusSummary,
    validate_job_transition,
)
from quantedge.ingestion.ops_db import (
    IngestionOpsDatabase,
    IngestionOpsReader,
    OperationalStoreError,
)
from quantedge.ingestion.planner import IngestionPlan
from quantedge.market_data import Timeframe

_SENSITIVE_DETAIL_MARKERS = (
    "authorization",
    "bearer ",
    "access_token",
    "auth_code",
    "secret",
    "password",
)


def _sanitize_failure_text(detail: str | None) -> str | None:
    if detail is None:
        return None
    lowered = detail.lower()
    if any(m in lowered for m in _SENSITIVE_DETAIL_MARKERS):
        return "[REDACTED_SENSITIVE_FAILURE_DETAIL]"
    return detail[:400]


def _opt_dt(raw: object) -> datetime | None:
    if raw is None:
        return None
    return datetime.fromisoformat(str(raw))


def _opt_json(raw: object) -> dict[str, Any] | None:
    if raw is None:
        return None
    parsed = json.loads(str(raw))
    return parsed if isinstance(parsed, dict) else {"value": parsed}


def _row_to_job(row: sqlite3.Row) -> IngestionJobRecord:
    return IngestionJobRecord(
        job_id=str(row["job_id"]),
        plan_id=str(row["plan_id"]),
        dedupe_key=str(row["dedupe_key"]),
        dataset_id=str(row["dataset_id"]),
        dataset_version=str(row["dataset_version"]),
        provider=str(row["provider"]),
        instrument_id=str(row["instrument_id"]),
        provider_symbol=str(row["provider_symbol"]),
        timeframe=Timeframe(str(row["timeframe"])),
        start_time_utc=datetime.fromisoformat(str(row["start_time_utc"])),
        end_time_utc=datetime.fromisoformat(str(row["end_time_utc"])),
        provider_range_from_epoch=int(row["provider_range_from_epoch"]),
        provider_range_to_epoch=int(row["provider_range_to_epoch"]),
        status=JobStatus(str(row["status"])),
        attempt_count=int(row["attempt_count"]),
        max_attempts=int(row["max_attempts"]),
        created_at_utc=datetime.fromisoformat(str(row["created_at_utc"])),
        started_at_utc=_opt_dt(row["started_at_utc"]),
        completed_at_utc=_opt_dt(row["completed_at_utc"]),
        updated_at_utc=datetime.fromisoformat(str(row["updated_at_utc"])),
        next_retry_at_utc=_opt_dt(row["next_retry_at_utc"]),
        lease_owner=str(row["lease_owner"]) if row["lease_owner"] is not None else None,
        lease_expires_at_utc=_opt_dt(row["lease_expires_at_utc"]),
        lease_token=int(row["lease_token"]) if "lease_token" in set(row.keys()) else 0,
        failure_category=(
            FailureCategory(str(row["failure_category"]))
            if row["failure_category"] is not None
            else None
        ),
        failure_detail=(str(row["failure_detail"]) if row["failure_detail"] is not None else None),
        provenance=_opt_json(row["provenance_json"]),
        returned_rows=int(row["returned_rows"]),
        published_rows=int(row["published_rows"]),
        rejected_rows=int(row["rejected_rows"]),
        quarantined_rows=int(row["quarantined_rows"]),
        returned_min_open_utc=_opt_dt(row["returned_min_open_utc"]),
        returned_max_close_utc=_opt_dt(row["returned_max_close_utc"]),
        published_min_open_utc=_opt_dt(row["published_min_open_utc"]),
        published_max_close_utc=_opt_dt(row["published_max_close_utc"]),
        bronze_artifact_id=(
            str(row["bronze_artifact_id"]) if row["bronze_artifact_id"] is not None else None
        ),
        warehouse_batch_id=(
            str(row["warehouse_batch_id"]) if row["warehouse_batch_id"] is not None else None
        ),
        quarantine_id=(str(row["quarantine_id"]) if row["quarantine_id"] is not None else None),
        validation_summary=_opt_json(row["validation_summary_json"]),
    )


class SQLiteJobStoreReader:
    """Query persisted plans, jobs and attempts through a read-only database port."""

    def __init__(self, db: IngestionOpsReader) -> None:
        self._db = db

    def get_job(self, job_id: str) -> IngestionJobRecord | None:
        """Fetch a single job snapshot by `job_id`."""
        with self._db.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            return _row_to_job(row) if row is not None else None

    def list_jobs(
        self,
        *,
        plan_id: str | None = None,
        status: JobStatus | None = None,
        limit: int = -1,
        offset: int = 0,
    ) -> list[IngestionJobRecord]:
        """List jobs filtered deterministically by optional `plan_id` and `status`."""
        with self._db.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM ingestion_jobs
                WHERE (? IS NULL OR plan_id = ?)
                  AND (? IS NULL OR status = ?)
                ORDER BY created_at_utc, start_time_utc, instrument_id, job_id LIMIT ? OFFSET ?
                """,
                (
                    plan_id,
                    plan_id,
                    status.value if status is not None else None,
                    status.value if status is not None else None,
                    limit,
                    offset,
                ),
            ).fetchall()
            return [_row_to_job(r) for r in rows]

    def list_attempts(
        self, job_id: str, *, limit: int = -1, offset: int = 0
    ) -> list[IngestionJobAttemptRecord]:
        """List immutable attempt history records for `job_id`."""
        with self._db.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM ingestion_job_attempts
                WHERE job_id = ?
                ORDER BY attempt_number, started_at_utc, attempt_id LIMIT ? OFFSET ?
                """,
                (job_id, limit, offset),
            ).fetchall()
            return [
                IngestionJobAttemptRecord(
                    attempt_id=str(r["attempt_id"]),
                    job_id=str(r["job_id"]),
                    attempt_number=int(r["attempt_number"]),
                    worker_id=str(r["worker_id"]),
                    started_at_utc=datetime.fromisoformat(str(r["started_at_utc"])),
                    finished_at_utc=_opt_dt(r["finished_at_utc"]),
                    outcome=str(r["outcome"]),
                    http_attempts_used=int(r["http_attempts_used"]),
                    failure_category=(
                        FailureCategory(str(r["failure_category"]))
                        if r["failure_category"] is not None
                        else None
                    ),
                    failure_detail=(
                        str(r["failure_detail"]) if r["failure_detail"] is not None else None
                    ),
                )
                for r in rows
            ]

    def list_plans(self, *, limit: int = -1, offset: int = 0) -> list[PlanStatusSummary]:
        """Return aggregate non-secret summaries for all persisted plans."""
        with self._db.read_conn() as conn:
            plan_rows = conn.execute(
                "SELECT plan_id FROM ingestion_plans ORDER BY created_at_utc, plan_id "
                "LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [self.get_plan_summary(str(r["plan_id"])) for r in plan_rows]

    def get_plan_summary(self, plan_id: str) -> PlanStatusSummary:
        """Compute deterministic aggregate job & coverage counts for `plan_id`."""
        with self._db.read_conn() as conn:
            p_row = conn.execute(
                "SELECT * FROM ingestion_plans WHERE plan_id = ?", (plan_id,)
            ).fetchone()
            if p_row is None:
                raise IngestionJobError(f"Unknown ingestion plan {plan_id!r}.")
            job_rows = conn.execute(
                "SELECT status, COUNT(*) AS job_count, SUM(returned_rows) AS returned_rows, "
                "SUM(published_rows) AS published_rows, SUM(rejected_rows) AS rejected_rows, "
                "SUM(quarantined_rows) AS quarantined_rows "
                "FROM ingestion_jobs WHERE plan_id = ? GROUP BY status",
                (plan_id,),
            ).fetchall()

        counts: dict[str, int] = {}
        total_ret = 0
        total_pub = 0
        total_rej = 0
        total_quar = 0
        for jr in job_rows:
            counts[JobStatus(str(jr["status"])).value] = int(jr["job_count"])
            total_ret += int(jr["returned_rows"])
            total_pub += int(jr["published_rows"])
            total_rej += int(jr["rejected_rows"])
            total_quar += int(jr["quarantined_rows"])

        return PlanStatusSummary(
            plan_id=str(p_row["plan_id"]),
            dataset_id=str(p_row["dataset_id"]),
            dataset_version=str(p_row["dataset_version"]),
            provider=str(p_row["provider"]),
            timeframe=Timeframe(str(p_row["timeframe"])),
            start_time_utc=datetime.fromisoformat(str(p_row["start_time_utc"])),
            effective_end_time_utc=datetime.fromisoformat(str(p_row["effective_end_time_utc"])),
            total_jobs=sum(counts.values()),
            counts_by_status=dict(sorted(counts.items())),
            total_returned_rows=total_ret,
            total_published_rows=total_pub,
            total_rejected_rows=total_rej,
            total_quarantined_rows=total_quar,
            coverage_verified=False,
        )


class SQLiteJobStore(SQLiteJobStoreReader):
    """Single-host SQLite store managing plans, deterministic jobs, leases, and retries."""

    _db: IngestionOpsDatabase

    def __init__(self, db: IngestionOpsDatabase) -> None:
        self._db = db
        self._db.ensure_initialized()

    @property
    def db(self) -> IngestionOpsDatabase:
        """Return backing `IngestionOpsDatabase`."""
        return self._db

    def persist_plan(
        self,
        plan: IngestionPlan,
        *,
        created_at_utc: datetime | None = None,
    ) -> list[IngestionJobRecord]:
        """Persist `plan` and all chunk jobs atomically, rejecting duplicate active windows."""
        now_dt = (created_at_utc or datetime.now(UTC)).astimezone(UTC)
        now_iso = now_dt.isoformat()
        with self._db.write_tx() as conn:
            existing_plan = conn.execute(
                "SELECT plan_id FROM ingestion_plans WHERE plan_id = ?",
                (plan.plan_id,),
            ).fetchone()
            if existing_plan is not None:
                raise DuplicateJobError(f"Ingestion plan {plan.plan_id!r} already exists.")

            conn.execute(
                """
                INSERT INTO ingestion_plans (
                    plan_id, dataset_id, dataset_version, provider, timeframe,
                    start_time_utc, end_time_utc, effective_end_time_utc,
                    max_window_days, job_count, spec_json, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    plan.plan_id,
                    plan.spec.dataset_id,
                    plan.spec.dataset_version,
                    plan.spec.provider,
                    plan.spec.timeframe.value,
                    plan.spec.start_time_utc.isoformat(),
                    plan.spec.end_time_utc.isoformat(),
                    plan.effective_end_time_utc.isoformat(),
                    plan.resolved_window_days,
                    len(plan.jobs),
                    plan.spec.model_dump_json(),
                    now_iso,
                ),
            )

            for job in plan.jobs:
                dup = conn.execute(
                    """
                    SELECT job_id, status FROM ingestion_jobs
                    WHERE dedupe_key = ? AND status != 'CANCELLED'
                    LIMIT 1
                    """,
                    (job.dedupe_key,),
                ).fetchone()
                if dup is not None:
                    raise DuplicateJobError(
                        f"Duplicate active/completed job already persisted for {job.instrument_id} "
                        f"[{job.start_time_utc.isoformat()}, {job.end_time_utc.isoformat()}) "
                        f"(existing job_id={dup['job_id']}, status={dup['status']})."
                    )

                conn.execute(
                    """
                    INSERT INTO ingestion_jobs (
                        job_id, plan_id, dedupe_key, dataset_id, dataset_version, provider,
                        instrument_id, provider_symbol, timeframe, start_time_utc, end_time_utc,
                        provider_range_from_epoch, provider_range_to_epoch, status,
                        attempt_count, max_attempts, created_at_utc, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?, ?)
                    """,
                    (
                        job.job_id,
                        job.plan_id,
                        job.dedupe_key,
                        job.dataset_id,
                        job.dataset_version,
                        job.provider,
                        job.instrument_id,
                        job.provider_symbol,
                        job.timeframe.value,
                        job.start_time_utc.isoformat(),
                        job.end_time_utc.isoformat(),
                        job.provider_range_from_epoch,
                        job.provider_range_to_epoch,
                        job.max_attempts,
                        now_iso,
                        now_iso,
                    ),
                )

            rows = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE plan_id = ? ORDER BY start_time_utc, job_id",
                (plan.plan_id,),
            ).fetchall()
            return [_row_to_job(r) for r in rows]

    def claim_next_job(
        self,
        *,
        worker_id: str,
        lease_seconds: int = 300,
        now_utc: datetime | None = None,
        plan_id: str | None = None,
    ) -> IngestionJobRecord | None:
        """Atomically claim the next eligible `PENDING` or due `RETRY_SCHEDULED` job."""
        clean_worker = worker_id.strip()
        if not clean_worker:
            raise IngestionJobError("worker_id must not be empty.")
        if lease_seconds < 1:
            raise IngestionJobError("lease_seconds must be >= 1.")
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        now_iso = now_dt.isoformat()
        lease_exp_iso = (now_dt + timedelta(seconds=lease_seconds)).isoformat()

        with self._db.write_tx() as conn:
            candidates = conn.execute(
                """
                SELECT * FROM ingestion_jobs
                WHERE (? IS NULL OR plan_id = ?)
                  AND status IN ('PENDING', 'RETRY_SCHEDULED')
                ORDER BY created_at_utc ASC, start_time_utc ASC, instrument_id ASC, job_id ASC
                """,
                (plan_id, plan_id),
            ).fetchall()

            chosen: sqlite3.Row | None = None
            for cand in candidates:
                status_val = str(cand["status"])
                if status_val == JobStatus.PENDING.value:
                    chosen = cand
                    break
                retry_at = _opt_dt(cand["next_retry_at_utc"])
                if retry_at is None or retry_at <= now_dt:
                    chosen = cand
                    break

            if chosen is None:
                return None

            job_id = str(chosen["job_id"])
            current_attempts = int(chosen["attempt_count"])
            max_attempts = int(chosen["max_attempts"])
            if current_attempts >= max_attempts:
                raise IngestionJobError(
                    f"Job {job_id!r} cannot be claimed cleanly: attempts exhausted "
                    f"({current_attempts}/{max_attempts})."
                )

            cur_status = JobStatus(str(chosen["status"]))
            validate_job_transition(cur_status, JobStatus.RUNNING)
            prev_lease_token = (
                int(chosen["lease_token"]) if "lease_token" in set(chosen.keys()) else 0
            )
            next_lease_token = prev_lease_token + 1

            started_iso = (
                str(chosen["started_at_utc"]) if chosen["started_at_utc"] is not None else now_iso
            )
            cursor = conn.execute(
                """
                UPDATE ingestion_jobs
                SET status = 'RUNNING',
                    started_at_utc = ?,
                    updated_at_utc = ?,
                    next_retry_at_utc = NULL,
                    lease_owner = ?,
                    lease_expires_at_utc = ?,
                    lease_token = ?
                WHERE job_id = ? AND status = ? AND lease_token = ?
                """,
                (
                    started_iso,
                    now_iso,
                    clean_worker,
                    lease_exp_iso,
                    next_lease_token,
                    job_id,
                    cur_status.value,
                    prev_lease_token,
                ),
            )
            if cursor.rowcount != 1:  # pragma: no cover - single writer lock prevents race
                raise OperationalStoreError(f"Concurrent claim conflict on job {job_id!r}.")

            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:  # pragma: no cover - impossible inside write_tx
                raise OperationalStoreError(f"Claimed job {job_id!r} disappeared inside commit.")
            return _row_to_job(row)

    @staticmethod
    def _verify_active_fenced_lease(
        *,
        row: sqlite3.Row,
        job_id: str,
        worker_id: str,
        expected_lease_token: int | None,
        now_dt: datetime,
        allow_expired_recovery: bool = False,
    ) -> None:
        if str(row["status"]) != JobStatus.RUNNING.value:
            raise InvalidJobTransitionError(
                f"Job {job_id!r} is not RUNNING (status={row['status']}); lease invalidated."
            )
        if str(row["lease_owner"]) != worker_id:
            raise InvalidJobTransitionError(
                f"Worker {worker_id!r} does not hold lease for job {job_id!r} "
                f"(owned by {row['lease_owner']!r})."
            )
        actual_token = int(row["lease_token"]) if "lease_token" in set(row.keys()) else 0
        if expected_lease_token is not None and actual_token != expected_lease_token:
            raise InvalidJobTransitionError(
                f"Stale lease_token ({expected_lease_token}) rejected for job {job_id!r}; "
                f"current lease_token is {actual_token}."
            )
        if not allow_expired_recovery:
            lease_exp = _opt_dt(row["lease_expires_at_utc"])
            if lease_exp is None or now_dt >= lease_exp:
                raise InvalidJobTransitionError(
                    f"Worker {worker_id!r} lease for job {job_id!r} expired at "
                    f"{row['lease_expires_at_utc']}; cannot mutate job state."
                )

    def heartbeat_lease(
        self,
        *,
        job_id: str,
        worker_id: str,
        expected_lease_token: int | None = None,
        lease_seconds: int = 300,
        now_utc: datetime | None = None,
    ) -> IngestionJobRecord:
        """Extend an active fenced `RUNNING` worker lease if still valid and un-expired."""
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        new_exp = (now_dt + timedelta(seconds=lease_seconds)).isoformat()
        with self._db.write_tx() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise IngestionJobError(f"Unknown job_id {job_id!r}.")
            self._verify_active_fenced_lease(
                row=row,
                job_id=job_id,
                worker_id=worker_id,
                expected_lease_token=expected_lease_token,
                now_dt=now_dt,
            )
            conn.execute(
                """
                UPDATE ingestion_jobs
                SET lease_expires_at_utc = ?, updated_at_utc = ?
                WHERE job_id = ?
                """,
                (new_exp, now_dt.isoformat(), job_id),
            )
            updated = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if updated is None:  # pragma: no cover - impossible inside write_tx
                raise OperationalStoreError(f"Job {job_id!r} vanished during heartbeat.")
            return _row_to_job(updated)

    def record_attempt_dispatched(
        self,
        *,
        job_id: str,
        worker_id: str,
        expected_lease_token: int,
        now_utc: datetime | None = None,
    ) -> IngestionJobRecord:
        """Persist durable outbound-attempt allocation BEFORE transport dispatch."""
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        now_iso = now_dt.isoformat()
        with self._db.write_tx() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise IngestionJobError(f"Unknown job_id {job_id!r}.")
            self._verify_active_fenced_lease(
                row=row,
                job_id=job_id,
                worker_id=worker_id,
                expected_lease_token=expected_lease_token,
                now_dt=now_dt,
            )
            current_attempts = int(row["attempt_count"])
            max_attempts = int(row["max_attempts"])
            if current_attempts >= max_attempts:
                raise IngestionJobError(
                    f"Job {job_id!r} exceeded persistent attempt budget "
                    f"({current_attempts}/{max_attempts})."
                )
            next_attempt = current_attempts + 1
            conn.execute(
                """
                UPDATE ingestion_jobs
                SET attempt_count = ?, updated_at_utc = ?
                WHERE job_id = ? AND lease_token = ?
                """,
                (next_attempt, now_iso, job_id, expected_lease_token),
            )
            conn.execute(
                """
                INSERT INTO ingestion_job_attempts (
                    attempt_id, job_id, attempt_number, worker_id, started_at_utc,
                    finished_at_utc, lease_token, outcome, http_attempts_used,
                    failure_category, failure_detail
                ) VALUES (?, ?, ?, ?, ?, NULL, ?, 'DISPATCHED_INFLIGHT', 1, NULL, NULL)
                """,
                (
                    uuid.uuid4().hex,
                    job_id,
                    next_attempt,
                    worker_id,
                    now_iso,
                    expected_lease_token,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if updated is None:  # pragma: no cover - impossible inside write_tx
                raise OperationalStoreError(f"Job {job_id!r} vanished during attempt dispatch.")
            return _row_to_job(updated)

    def checkpoint_pre_publish(
        self,
        *,
        job_id: str,
        worker_id: str,
        expected_lease_token: int,
        now_utc: datetime | None = None,
        provenance: dict[str, Any] | None = None,
        returned_rows: int = 0,
        rejected_rows: int = 0,
        quarantined_rows: int = 0,
        returned_min_open_utc: datetime | None = None,
        returned_max_close_utc: datetime | None = None,
        published_min_open_utc: datetime | None = None,
        published_max_close_utc: datetime | None = None,
        bronze_artifact_id: str | None = None,
        validation_summary: dict[str, Any] | None = None,
    ) -> IngestionJobRecord:
        """Verify active lease fencing & persist quality verdict BEFORE Silver write."""
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        now_iso = now_dt.isoformat()
        with self._db.write_tx() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise IngestionJobError(f"Unknown job_id {job_id!r}.")
            self._verify_active_fenced_lease(
                row=row,
                job_id=job_id,
                worker_id=worker_id,
                expected_lease_token=expected_lease_token,
                now_dt=now_dt,
            )
            conn.execute(
                """
                UPDATE ingestion_jobs
                SET updated_at_utc = ?,
                    provenance_json = COALESCE(?, provenance_json),
                    returned_rows = ?,
                    rejected_rows = ?,
                    quarantined_rows = ?,
                    returned_min_open_utc = ?,
                    returned_max_close_utc = ?,
                    published_min_open_utc = ?,
                    published_max_close_utc = ?,
                    bronze_artifact_id = COALESCE(?, bronze_artifact_id),
                    validation_summary_json = ?
                WHERE job_id = ? AND lease_token = ?
                """,
                (
                    now_iso,
                    json.dumps(provenance, sort_keys=True) if provenance is not None else None,
                    returned_rows,
                    rejected_rows,
                    quarantined_rows,
                    returned_min_open_utc.astimezone(UTC).isoformat()
                    if returned_min_open_utc
                    else None,
                    returned_max_close_utc.astimezone(UTC).isoformat()
                    if returned_max_close_utc
                    else None,
                    published_min_open_utc.astimezone(UTC).isoformat()
                    if published_min_open_utc
                    else None,
                    published_max_close_utc.astimezone(UTC).isoformat()
                    if published_max_close_utc
                    else None,
                    bronze_artifact_id,
                    json.dumps(validation_summary, sort_keys=True)
                    if validation_summary is not None
                    else None,
                    job_id,
                    expected_lease_token,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if updated is None:  # pragma: no cover - impossible inside write_tx
                raise OperationalStoreError(f"Job {job_id!r} vanished during checkpoint.")
            return _row_to_job(updated)

    def assert_lease_active(
        self,
        *,
        job_id: str,
        worker_id: str,
        expected_lease_token: int,
        now_utc: datetime | None = None,
    ) -> None:
        """Read-only fenced lease check safe to run inside publication locks before commit."""
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        with self._db.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
        if row is None:
            raise IngestionJobError(f"Unknown job_id {job_id!r}.")
        self._verify_active_fenced_lease(
            row=row,
            job_id=job_id,
            worker_id=worker_id,
            expected_lease_token=expected_lease_token,
            now_dt=now_dt,
        )

    def renew_lease_for_publication(
        self,
        *,
        job_id: str,
        worker_id: str,
        expected_lease_token: int,
        lease_extension_seconds: int = 300,
        now_utc: datetime | None = None,
    ) -> IngestionJobRecord:
        """Verify fenced ownership and extend `lease_expires_at_utc` prior to Silver write."""
        if lease_extension_seconds < 1:
            raise IngestionJobError("lease_extension_seconds must be >= 1.")
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        new_expiry = (now_dt + timedelta(seconds=lease_extension_seconds)).isoformat()
        with self._db.write_tx() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise IngestionJobError(f"Unknown job_id {job_id!r}.")
            self._verify_active_fenced_lease(
                row=row,
                job_id=job_id,
                worker_id=worker_id,
                expected_lease_token=expected_lease_token,
                now_dt=now_dt,
            )
            conn.execute(
                """
                UPDATE ingestion_jobs
                SET lease_expires_at_utc = ?, updated_at_utc = ?
                WHERE job_id = ? AND lease_token = ?
                """,
                (new_expiry, now_dt.isoformat(), job_id, expected_lease_token),
            )
            updated = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if updated is None:  # pragma: no cover - impossible inside write_tx
                raise OperationalStoreError(f"Job {job_id!r} vanished during lease renewal.")
            return _row_to_job(updated)

    def transition_job(
        self,
        *,
        job_id: str,
        target_status: JobStatus,
        worker_id: str | None = None,
        expected_lease_token: int | None = None,
        allow_expired_recovery: bool = False,
        now_utc: datetime | None = None,
        attempt_increment: int = 0,
        next_retry_at_utc: datetime | None = None,
        failure_category: FailureCategory | None = None,
        failure_detail: str | None = None,
        provenance: dict[str, Any] | None = None,
        returned_rows: int | None = None,
        published_rows: int | None = None,
        rejected_rows: int | None = None,
        quarantined_rows: int | None = None,
        returned_min_open_utc: datetime | None = None,
        returned_max_close_utc: datetime | None = None,
        published_min_open_utc: datetime | None = None,
        published_max_close_utc: datetime | None = None,
        bronze_artifact_id: str | None = None,
        warehouse_batch_id: str | None = None,
        quarantine_id: str | None = None,
        validation_summary: dict[str, Any] | None = None,
        record_attempt: bool = True,
        attempt_started_at_utc: datetime | None = None,
    ) -> IngestionJobRecord:
        """Atomically transition a job's status, validate lease fencing, and finalize attempts."""
        if attempt_increment < 0:
            raise IngestionJobError("attempt_increment must be >= 0.")
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        now_iso = now_dt.isoformat()
        sanitized_detail = _sanitize_failure_text(failure_detail)

        with self._db.write_tx() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise IngestionJobError(f"Unknown job_id {job_id!r}.")

            current_status = JobStatus(str(row["status"]))
            validate_job_transition(current_status, target_status)

            if current_status == JobStatus.RUNNING and worker_id is not None:
                self._verify_active_fenced_lease(
                    row=row,
                    job_id=job_id,
                    worker_id=worker_id,
                    expected_lease_token=expected_lease_token,
                    now_dt=now_dt,
                    allow_expired_recovery=allow_expired_recovery,
                )

            lease_token_val = int(row["lease_token"]) if "lease_token" in set(row.keys()) else 0
            inflight_attempt = conn.execute(
                """
                SELECT * FROM ingestion_job_attempts
                WHERE job_id = ? AND lease_token = ? AND outcome = 'DISPATCHED_INFLIGHT'
                ORDER BY attempt_number DESC
                LIMIT 1
                """,
                (job_id, lease_token_val),
            ).fetchone()

            if inflight_attempt is not None:
                # 1 outbound attempt was already durably debited in record_attempt_dispatched().
                net_increment = max(0, attempt_increment - 1)
            else:
                net_increment = attempt_increment

            new_attempts = int(row["attempt_count"]) + net_increment
            completed_iso: str | None = (
                now_iso
                if target_status in TERMINAL_JOB_STATUSES
                else (str(row["completed_at_utc"]) if row["completed_at_utc"] is not None else None)
            )
            next_retry_iso = (
                next_retry_at_utc.astimezone(UTC).isoformat()
                if next_retry_at_utc is not None
                else None
            )

            clear_lease = target_status != JobStatus.RUNNING
            lease_owner_val = None if clear_lease else row["lease_owner"]
            lease_exp_val = None if clear_lease else row["lease_expires_at_utc"]

            conn.execute(
                """
                UPDATE ingestion_jobs
                SET status = ?,
                    attempt_count = ?,
                    completed_at_utc = ?,
                    updated_at_utc = ?,
                    next_retry_at_utc = ?,
                    lease_owner = ?,
                    lease_expires_at_utc = ?,
                    failure_category = ?,
                    failure_detail = ?,
                    provenance_json = COALESCE(?, provenance_json),
                    returned_rows = COALESCE(?, returned_rows),
                    published_rows = COALESCE(?, published_rows),
                    rejected_rows = COALESCE(?, rejected_rows),
                    quarantined_rows = COALESCE(?, quarantined_rows),
                    returned_min_open_utc = COALESCE(?, returned_min_open_utc),
                    returned_max_close_utc = COALESCE(?, returned_max_close_utc),
                    published_min_open_utc = COALESCE(?, published_min_open_utc),
                    published_max_close_utc = COALESCE(?, published_max_close_utc),
                    bronze_artifact_id = COALESCE(?, bronze_artifact_id),
                    warehouse_batch_id = COALESCE(?, warehouse_batch_id),
                    quarantine_id = COALESCE(?, quarantine_id),
                    validation_summary_json = COALESCE(?, validation_summary_json)
                WHERE job_id = ?
                """,
                (
                    target_status.value,
                    new_attempts,
                    completed_iso,
                    now_iso,
                    next_retry_iso,
                    lease_owner_val,
                    lease_exp_val,
                    failure_category.value if failure_category is not None else None,
                    sanitized_detail,
                    json.dumps(provenance, sort_keys=True) if provenance is not None else None,
                    returned_rows,
                    published_rows,
                    rejected_rows,
                    quarantined_rows,
                    returned_min_open_utc.astimezone(UTC).isoformat()
                    if returned_min_open_utc
                    else None,
                    returned_max_close_utc.astimezone(UTC).isoformat()
                    if returned_max_close_utc
                    else None,
                    published_min_open_utc.astimezone(UTC).isoformat()
                    if published_min_open_utc
                    else None,
                    published_max_close_utc.astimezone(UTC).isoformat()
                    if published_max_close_utc
                    else None,
                    bronze_artifact_id,
                    warehouse_batch_id,
                    quarantine_id,
                    json.dumps(validation_summary, sort_keys=True)
                    if validation_summary is not None
                    else None,
                    job_id,
                ),
            )

            if inflight_attempt is not None:
                conn.execute(
                    """
                    UPDATE ingestion_job_attempts
                    SET finished_at_utc = ?,
                        outcome = ?,
                        http_attempts_used = ?,
                        failure_category = ?,
                        failure_detail = ?
                    WHERE attempt_id = ?
                    """,
                    (
                        now_iso,
                        target_status.value,
                        max(1, attempt_increment),
                        failure_category.value if failure_category is not None else None,
                        sanitized_detail,
                        str(inflight_attempt["attempt_id"]),
                    ),
                )
            elif record_attempt and current_status == JobStatus.RUNNING:
                attempt_num = max(1, new_attempts)
                conn.execute(
                    """
                    INSERT INTO ingestion_job_attempts (
                        attempt_id, job_id, attempt_number, worker_id, started_at_utc,
                        finished_at_utc, lease_token, outcome, http_attempts_used,
                        failure_category, failure_detail
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        uuid.uuid4().hex,
                        job_id,
                        attempt_num,
                        worker_id or str(row["lease_owner"] or "unknown"),
                        (attempt_started_at_utc or now_dt).astimezone(UTC).isoformat(),
                        now_iso,
                        lease_token_val,
                        target_status.value,
                        attempt_increment,
                        failure_category.value if failure_category is not None else None,
                        sanitized_detail,
                    ),
                )

            updated = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if updated is None:  # pragma: no cover - impossible inside write_tx
                raise OperationalStoreError(f"Job {job_id!r} vanished during heartbeat.")
            return _row_to_job(updated)

    def recover_abandoned_jobs(
        self,
        *,
        now_utc: datetime | None = None,
        retry_delay_s: float = 1.0,
    ) -> list[IngestionJobRecord]:
        """Recover expired `RUNNING` worker leases without resetting or bypassing budgets."""
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        now_iso = now_dt.isoformat()
        with self._db.write_tx() as conn:
            running_rows = conn.execute(
                "SELECT * FROM ingestion_jobs WHERE status = 'RUNNING' ORDER BY job_id"
            ).fetchall()

            recovered: list[IngestionJobRecord] = []
            for row in running_rows:
                lease_exp = _opt_dt(row["lease_expires_at_utc"])
                if lease_exp is None or lease_exp > now_dt:
                    continue

                job_id = str(row["job_id"])
                attempts = int(row["attempt_count"])
                max_attempts = int(row["max_attempts"])
                lease_token_val = int(row["lease_token"]) if "lease_token" in set(row.keys()) else 0

                inflight_attempt = conn.execute(
                    """
                    SELECT * FROM ingestion_job_attempts
                    WHERE job_id = ? AND lease_token = ? AND outcome = 'DISPATCHED_INFLIGHT'
                    ORDER BY attempt_number DESC
                    LIMIT 1
                    """,
                    (job_id, lease_token_val),
                ).fetchone()

                # If worker already debited attempt before crashing mid-HTTP, keep exact debit;
                # otherwise debit 1 crash penalty so repeated pre-dispatch crashes stay bounded.
                next_attempts = attempts if inflight_attempt is not None else attempts + 1
                if next_attempts < max_attempts:
                    target = JobStatus.RETRY_SCHEDULED
                    next_retry_iso: str | None = (
                        now_dt + timedelta(seconds=max(0.0, retry_delay_s))
                    ).isoformat()
                    completed_iso: str | None = None
                else:
                    target = JobStatus.PERMANENTLY_FAILED
                    next_retry_iso = None
                    completed_iso = now_iso

                validate_job_transition(JobStatus.RUNNING, target)
                conn.execute(
                    """
                    UPDATE ingestion_jobs
                    SET status = ?,
                        attempt_count = ?,
                        completed_at_utc = COALESCE(?, completed_at_utc),
                        updated_at_utc = ?,
                        next_retry_at_utc = ?,
                        lease_owner = NULL,
                        lease_expires_at_utc = NULL,
                        failure_category = ?,
                        failure_detail = ?
                    WHERE job_id = ?
                    """,
                    (
                        target.value,
                        next_attempts,
                        completed_iso,
                        now_iso,
                        next_retry_iso,
                        FailureCategory.ABANDONED_LEASE_EXPIRED.value,
                        (
                            f"Worker lease expired for owner={row['lease_owner']!r}; "
                            f"recovered to {target.value}."
                        ),
                        job_id,
                    ),
                )
                if inflight_attempt is not None:
                    conn.execute(
                        """
                        UPDATE ingestion_job_attempts
                        SET finished_at_utc = ?,
                            outcome = ?,
                            failure_category = ?,
                            failure_detail = ?
                        WHERE attempt_id = ?
                        """,
                        (
                            now_iso,
                            target.value,
                            FailureCategory.ABANDONED_LEASE_EXPIRED.value,
                            "Abandoned in-flight attempt recovered after lease expiry.",
                            str(inflight_attempt["attempt_id"]),
                        ),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO ingestion_job_attempts (
                            attempt_id, job_id, attempt_number, worker_id, started_at_utc,
                            finished_at_utc, lease_token, outcome, http_attempts_used,
                            failure_category, failure_detail
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                        """,
                        (
                            uuid.uuid4().hex,
                            job_id,
                            next_attempts,
                            str(row["lease_owner"] or "expired-worker"),
                            now_iso,
                            now_iso,
                            lease_token_val,
                            target.value,
                            FailureCategory.ABANDONED_LEASE_EXPIRED.value,
                            "Worker lease expired prior to dispatch; recovered offline.",
                        ),
                    )
                updated = conn.execute(
                    "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
                ).fetchone()
                if updated is None:  # pragma: no cover - impossible inside write_tx
                    raise OperationalStoreError(f"Job {job_id!r} vanished during lease recovery.")
                recovered.append(_row_to_job(updated))
            return recovered

    def resume_auth_blocked_jobs(
        self,
        *,
        plan_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> list[IngestionJobRecord]:
        """Re-queue `AUTH_BLOCKED` jobs back to `PENDING` after manual token refresh."""
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        now_iso = now_dt.isoformat()
        with self._db.write_tx() as conn:
            blocked = conn.execute(
                """
                SELECT * FROM ingestion_jobs
                WHERE status = 'AUTH_BLOCKED'
                  AND (? IS NULL OR plan_id = ?)
                ORDER BY created_at_utc, job_id
                """,
                (plan_id, plan_id),
            ).fetchall()

            resumed: list[IngestionJobRecord] = []
            for row in blocked:
                job_id = str(row["job_id"])
                validate_job_transition(JobStatus.AUTH_BLOCKED, JobStatus.PENDING)
                conn.execute(
                    """
                    UPDATE ingestion_jobs
                    SET status = 'PENDING',
                        updated_at_utc = ?,
                        next_retry_at_utc = NULL,
                        failure_category = NULL,
                        failure_detail = NULL
                    WHERE job_id = ?
                    """,
                    (now_iso, job_id),
                )
                updated = conn.execute(
                    "SELECT * FROM ingestion_jobs WHERE job_id = ?", (job_id,)
                ).fetchone()
                if updated is None:  # pragma: no cover - impossible inside write_tx
                    raise OperationalStoreError(f"Job {job_id!r} vanished during auth resume.")
                resumed.append(_row_to_job(updated))
            return resumed

    def cancel_job(
        self,
        *,
        job_id: str,
        reason: str = "Cancelled by operator.",
        now_utc: datetime | None = None,
    ) -> IngestionJobRecord:
        """Cancel a non-terminal job without deleting any already-committed warehouse data."""
        return self.transition_job(
            job_id=job_id,
            target_status=JobStatus.CANCELLED,
            now_utc=now_utc,
            failure_category=FailureCategory.CANCELLED_BY_OPERATOR,
            failure_detail=reason,
            record_attempt=False,
        )

    def cancel_plan(
        self,
        *,
        plan_id: str,
        reason: str = "Plan cancelled by operator.",
        now_utc: datetime | None = None,
    ) -> list[IngestionJobRecord]:
        """Cancel all non-terminal jobs belonging to `plan_id`."""
        now_dt = (now_utc or datetime.now(UTC)).astimezone(UTC)
        cancelled: list[IngestionJobRecord] = []
        for job in self.list_jobs(plan_id=plan_id):
            if job.status not in TERMINAL_JOB_STATUSES:
                cancelled.append(self.cancel_job(job_id=job.job_id, reason=reason, now_utc=now_dt))
        return cancelled
