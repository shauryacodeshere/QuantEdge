"""Resumable, provider-independent historical ingestion orchestrator (Phase 1C.2).

Coordinates:
1. Execution mode & governance safety verification (no live execution, no unapproved real ingest).
2. Atomic job claiming with bounded worker leases in `ingestion_ops.sqlite`.
3. Crash-safe pre-fetch reconciliation against committed Silver batches in `HistoricalWarehouse`.
4. Authentication readiness checks (pausing jobs cleanly to `AUTH_BLOCKED` on expiry/error).
5. Provider fetch (whose transport layer enforces `PersistentSQLiteRateLimiter`).
6. Secret-free, checksum-verified Bronze archival (`BronzeStore` / `HistoricalWarehouse`).
7. Existing canonical normalization (`HistoricalDataProvider`) + validation (`partition_candles`).
8. Clean/quarantine splitting and atomic Silver publication into `BUILDING` warehouse datasets.
9. Explicit coverage metadata & terminal/retry transitions without auto-sealing datasets.
"""

from __future__ import annotations

import fcntl
import random
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from quantedge.core import AppSettings, ExecutionMode, UnsafeExecutionModeError
from quantedge.ingestion.contracts import (
    AuthStatus,
    HistoricalCandleRequest,
    HistoricalCandleResponse,
    HistoricalDataProvider,
    ResponseStatus,
)
from quantedge.ingestion.exceptions import (
    InvalidHistoryRequestError,
    InvalidSymbolError,
    ProviderAuthenticationError,
    ProviderNetworkError,
    ProviderPermissionError,
    ProviderRateLimitError,
    ProviderResponseError,
)
from quantedge.ingestion.http import HttpxTransport
from quantedge.ingestion.job_store import SQLiteJobStore
from quantedge.ingestion.jobs import (
    FailureCategory,
    IngestionGovernanceError,
    IngestionJobError,
    IngestionJobRecord,
    JobStatus,
)
from quantedge.market_data import (
    CANDLE_SCHEMA_VERSION,
    AdjustmentStatus,
    ExchangeCalendar,
    InstrumentRegistry,
    MarketDataValidationError,
    partition_candles,
)
from quantedge.storage import (
    BronzeArchiveRequest,
    BronzePayloadSpec,
    DatasetIdentity,
    HistoricalWarehouse,
    WarehouseConflictError,
    WarehouseCorruptionError,
    WarehouseLayer,
    WriteOutcome,
)


def _sanitized_exception_message(exc: Exception) -> str:
    return f"{type(exc).__name__}: {str(exc)[:300]}"


class OrchestrationRunSummary(BaseModel):
    """Aggregate summary returned after a bounded single-worker orchestration run."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    worker_id: str
    jobs_processed: int = Field(ge=0)
    reconciled_without_fetch: int = Field(ge=0)
    completed: int = Field(ge=0)
    partial_or_quality_blocked: int = Field(ge=0)
    no_data: int = Field(ge=0)
    retry_scheduled: int = Field(ge=0)
    auth_blocked: int = Field(ge=0)
    permanently_failed: int = Field(ge=0)
    job_ids: tuple[str, ...] = Field(default=())


class IngestionOrchestrator:
    """Provider-independent orchestrator linking job store, quota, Bronze, and Silver."""

    def __init__(
        self,
        *,
        settings: AppSettings,
        job_store: SQLiteJobStore,
        warehouse: HistoricalWarehouse,
        provider: HistoricalDataProvider,
        registry: InstrumentRegistry | None = None,
        calendar: ExchangeCalendar | None = None,
        provider_is_mocked: bool = False,
        archive_bronze: bool = True,
        backoff_base_s: float = 2.0,
        max_backoff_s: float = 60.0,
        jitter_fn: Callable[[float], float] = lambda cap: random.uniform(0.0, cap),  # noqa: S311
        now_fn: Callable[[], datetime] = lambda: datetime.now(UTC),
        fault_hook: Callable[[str], None] | None = None,
        warehouse_fault_hook: Callable[[str], None] | None = None,
        enforce_single_worker_lock: bool = True,
    ) -> None:
        if settings.execution_mode == ExecutionMode.LIVE:
            raise UnsafeExecutionModeError(
                "IngestionOrchestrator refuses LIVE execution mode by safety policy."
            )

        if (
            settings.execution_mode == ExecutionMode.PAPER
            and provider.capabilities.provider_name.casefold() == "fyers"
        ):
            raise IngestionGovernanceError(
                "FYERS data usage for paper or virtual trading is prohibited, including "
                "private real-time simulation and forward-testing."
            )

        # Fail closed against caller-supplied `provider_is_mocked=True` spoofing real transport.
        raw_client = getattr(provider, "_client", None)
        raw_transport = getattr(raw_client, "_transport", None) if raw_client else None
        uses_real_net = bool(getattr(provider, "uses_real_network_transport", False)) or isinstance(
            raw_transport, HttpxTransport
        )
        if uses_real_net and not settings.ingestion_allow_real_provider_execution:
            raise IngestionGovernanceError(
                "Real historical provider transport detected; execution is disabled in Phase 1C.2 "
                "and cannot be bypassed with provider_is_mocked=True."
            )
        if not provider_is_mocked and not settings.ingestion_allow_real_provider_execution:
            raise IngestionGovernanceError(
                "Real historical provider ingestion is disabled in Phase 1C.2 pending "
                "explicit governance approval."
            )

        # Enforce one-attempt HTTP policy rather than merely assuming it.
        adapter_retries = getattr(provider, "client_max_retries", None)
        client_retries = getattr(raw_client, "max_retries", None) if raw_client else None
        for r_val in (adapter_retries, client_retries):
            if isinstance(r_val, int) and r_val > 0:
                raise IngestionJobError(
                    "IngestionOrchestrator enforces a single-attempt HTTP policy "
                    "(client max_retries must be 0 so SQLiteJobStore owns retry budgets)."
                )
        self._settings = settings
        self._job_store = job_store
        self._warehouse = warehouse
        self._provider = provider
        self._registry = registry
        self._calendar = calendar
        self._provider_is_mocked = provider_is_mocked
        self._archive_bronze = archive_bronze
        self._backoff_base_s = backoff_base_s
        self._max_backoff_s = max_backoff_s
        self._jitter_fn = jitter_fn
        self._now_fn = now_fn
        self._fault_hook = fault_hook
        self._warehouse_fault_hook = warehouse_fault_hook
        self._enforce_single_worker_lock = enforce_single_worker_lock
        self._worker_lock_path = self._job_store.db.db_path.with_suffix(".worker.lock")
        self._host_lock_depth = 0

    @contextmanager
    def _single_worker_host_lock(self) -> Iterator[None]:
        if not self._enforce_single_worker_lock or self._host_lock_depth > 0:
            yield
            return
        self._worker_lock_path.parent.mkdir(parents=True, exist_ok=True)
        with self._worker_lock_path.open("a+", encoding="utf-8") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            self._host_lock_depth += 1
            try:
                yield
            finally:
                self._host_lock_depth -= 1
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    @staticmethod
    def write_idempotency_key_for_job(job: IngestionJobRecord) -> str:
        """Return deterministic warehouse batch idempotency key for `job`."""
        return f"ingest:{job.dataset_id}:{job.dataset_version}:{job.dedupe_key}"

    def _compute_retry_delay_s(self, attempt_count: int, retry_after_s: float | None) -> float:
        base: float = float(self._backoff_base_s * (2 ** max(0, attempt_count - 1)))
        jitter = float(self._jitter_fn(base * 0.25))
        delay = base + jitter
        if retry_after_s is not None:
            delay = max(delay, retry_after_s)
        return float(min(delay, self._max_backoff_s))

    def _trigger_fault(self, stage: str) -> None:
        if self._fault_hook is not None:
            self._fault_hook(stage)

    def _archive_sanitized_bronze(
        self,
        *,
        job: IngestionJobRecord,
        response: HistoricalCandleResponse,
        retrieved_at_utc: datetime,
    ) -> str | None:
        if not self._archive_bronze:
            return None

        prov = response.provenance
        raw_payload: dict[str, Any] | list[Any]
        if response.sanitized_raw_payload is not None:
            raw_payload = dict(response.sanitized_raw_payload)
        else:
            raw_payload = {
                "status": response.status.value,
                "raw_record_count": prov.raw_record_count,
                "candles_height": response.candles.height,
            }

        spec = BronzePayloadSpec(
            provider=prov.provider,
            source_endpoint="/data/history",
            request_id=prov.request_id,
            provider_symbol=prov.provider_symbol,
            timeframe=job.timeframe,
            received_at_utc=prov.received_at_utc,
            http_status=prov.http_status,
            sanitized_query_params={
                "symbol": prov.provider_symbol,
                "timeframe": job.timeframe.value,
                "range_from_epoch": job.provider_range_from_epoch,
                "range_to_epoch": job.provider_range_to_epoch,
            },
            raw_row_count=prov.raw_record_count,
        )
        req = BronzeArchiveRequest(
            spec=spec,
            range_from_utc=job.start_time_utc,
            range_to_utc=job.end_time_utc,
            retrieved_at_utc=retrieved_at_utc,
            schema_version="1.0.0",
            adapter_version="1.0.0",
            raw_payload=raw_payload,
            sanitized_response_meta={
                "status": response.status.value,
                "plan": prov.plan,
                "timestamp_convention": prov.timestamp_convention,
                "notes": list(prov.notes),
            },
            is_synthetic_or_mocked=self._provider_is_mocked,
            allow_real_provider_archival=self._settings.ingestion_allow_real_provider_archival,
        )
        archived = self._warehouse.archive_bronze_payload(req)
        return archived.record.artifact_id

    def _reconcile_committed_warehouse_batch(
        self,
        *,
        job: IngestionJobRecord,
        worker_id: str,
        attempt_started_utc: datetime,
        idempotency_key: str,
        allow_expired_recovery: bool = False,
    ) -> IngestionJobRecord | None:
        summary = self._warehouse.get_committed_batch_summary(
            dataset_id=job.dataset_id,
            dataset_version=job.dataset_version,
            write_idempotency_key=idempotency_key,
        )
        quar_rec = (
            summary.quarantine_record
            if summary is not None and summary.quarantine_record is not None
            else self._warehouse.get_quarantine_by_idempotency_key(
                dataset_id=job.dataset_id,
                dataset_version=job.dataset_version,
                write_idempotency_key=idempotency_key,
            )
        )
        if summary is None and quar_rec is None:
            return None

        val_clean = (
            bool(job.validation_summary.get("is_clean", True))
            if job.validation_summary is not None
            else True
        )
        has_quality_issues = (
            quar_rec is not None
            or job.quarantined_rows > 0
            or job.rejected_rows > 0
            or not val_clean
            or summary is None
        )
        target_status = (
            JobStatus.PARTIAL_OR_QUALITY_BLOCKED if has_quality_issues else JobStatus.COMPLETED
        )
        pub_rows = summary.total_published_rows if summary is not None else 0
        q_rows = (
            job.quarantined_rows
            if job.quarantined_rows > 0
            else (quar_rec.quarantined_rows if quar_rec is not None else 0)
        )
        r_rows = (
            job.rejected_rows
            if job.rejected_rows > 0
            else (quar_rec.rejected_rows if quar_rec is not None else 0)
        )
        ret_rows = (
            job.returned_rows
            if job.returned_rows > 0
            else pub_rows + (quar_rec.row_count if quar_rec is not None else 0)
        )
        merged_val_summary = (
            {**job.validation_summary, "reconciled_from_committed_warehouse": True}
            if job.validation_summary is not None
            else {
                "reconciled_from_committed_warehouse": True,
                "is_clean": not has_quality_issues,
                "issue_counts": dict(quar_rec.issue_counts) if quar_rec is not None else {},
            }
        )
        return self._job_store.transition_job(
            job_id=job.job_id,
            target_status=target_status,
            worker_id=worker_id,
            expected_lease_token=job.lease_token,
            allow_expired_recovery=allow_expired_recovery,
            now_utc=self._now_fn().astimezone(UTC),
            attempt_increment=0,
            failure_category=(
                FailureCategory.VALIDATION_OR_QUALITY_BLOCKED if has_quality_issues else None
            ),
            failure_detail=(
                f"Reconciled partial/quality-blocked batch ({merged_val_summary})"
                if has_quality_issues
                else None
            ),
            returned_rows=ret_rows,
            published_rows=pub_rows,
            rejected_rows=r_rows,
            quarantined_rows=q_rows,
            published_min_open_utc=summary.min_bar_open_utc if summary is not None else None,
            published_max_close_utc=summary.max_bar_close_utc if summary is not None else None,
            bronze_artifact_id=(
                (summary.batch.bronze_artifact_id if summary is not None else None)
                or job.bronze_artifact_id
            ),
            warehouse_batch_id=summary.batch.batch_id if summary is not None else None,
            quarantine_id=quar_rec.quarantine_id if quar_rec is not None else job.quarantine_id,
            validation_summary=merged_val_summary,
            attempt_started_at_utc=attempt_started_utc,
        )

    def _classify_provider_error(
        self, exc: Exception
    ) -> tuple[FailureCategory, bool, float | None]:
        """Return `(category, retryable, retry_after_s)` for an adapter/client exception."""
        if isinstance(exc, ProviderAuthenticationError):
            return FailureCategory.AUTH_EXPIRED_OR_INVALID, False, None
        if isinstance(exc, ProviderPermissionError):
            return FailureCategory.PERMISSION_DENIED, False, None
        if isinstance(exc, InvalidSymbolError):
            return FailureCategory.INVALID_SYMBOL, False, None
        if isinstance(exc, InvalidHistoryRequestError):
            msg_l = str(exc).lower()
            if "-50" in msg_l or "422" in msg_l or "depth" in msg_l:
                return FailureCategory.UNSUPPORTED_DEPTH, False, None
            return FailureCategory.INVALID_REQUEST, False, None
        if isinstance(exc, ProviderRateLimitError):
            return FailureCategory.RATE_LIMITED, True, exc.retry_after_s
        if isinstance(exc, ProviderNetworkError):
            return FailureCategory.TRANSIENT_NETWORK, True, None
        if isinstance(exc, ProviderResponseError):
            msg_l = str(exc).lower()
            if "http 5" in msg_l or "transient server" in msg_l:
                return FailureCategory.TRANSIENT_SERVER, True, None
            return FailureCategory.MALFORMED_RESPONSE, False, None
        return FailureCategory.MALFORMED_RESPONSE, False, None

    def run_next_job(
        self,
        *,
        worker_id: str = "worker-1",
        plan_id: str | None = None,
    ) -> tuple[IngestionJobRecord, bool] | None:
        """Claim and execute at most one eligible job.

        Returns `(final_job_record, reconciled_without_fetch)` or `None` if queue is empty.
        """
        with self._single_worker_host_lock():
            return self._run_next_job_locked(worker_id=worker_id, plan_id=plan_id)

    def _run_next_job_locked(
        self,
        *,
        worker_id: str = "worker-1",
        plan_id: str | None = None,
    ) -> tuple[IngestionJobRecord, bool] | None:
        now_utc = self._now_fn().astimezone(UTC)
        job = self._job_store.claim_next_job(
            worker_id=worker_id,
            lease_seconds=self._settings.ingestion_job_lease_seconds,
            now_utc=now_utc,
            plan_id=plan_id,
        )
        if job is None:
            return None

        attempt_started_utc = now_utc
        self._trigger_fault("after_claim")

        idempotency_key = self.write_idempotency_key_for_job(job)
        reconciled = self._reconcile_committed_warehouse_batch(
            job=job,
            worker_id=worker_id,
            attempt_started_utc=attempt_started_utc,
            idempotency_key=idempotency_key,
        )
        if reconciled is not None:
            return reconciled, True

        # Recover any leftover interrupted warehouse STAGING batch before continuing.
        if self._warehouse.catalog.list_staging_batches(
            dataset_id=job.dataset_id, dataset_version=job.dataset_version
        ):
            self._warehouse.recover_interrupted_writes()

        auth_state = self._provider.auth_state()
        if auth_state.status != AuthStatus.AUTHENTICATED:
            blocked = self._job_store.transition_job(
                job_id=job.job_id,
                target_status=JobStatus.AUTH_BLOCKED,
                worker_id=worker_id,
                expected_lease_token=job.lease_token,
                now_utc=self._now_fn().astimezone(UTC),
                attempt_increment=0,
                failure_category=FailureCategory.AUTH_EXPIRED_OR_INVALID,
                failure_detail=(
                    f"Provider {job.provider!r} authentication is {auth_state.status.value}: "
                    f"{auth_state.detail}"
                ),
                attempt_started_at_utc=attempt_started_utc,
            )
            return blocked, False

        req = HistoricalCandleRequest(
            instrument_id=job.instrument_id,
            timeframe=job.timeframe,
            start_time_utc=job.start_time_utc,
            end_time_utc=job.end_time_utc,
        )
        self._trigger_fault("before_provider_fetch")
        # Durably debit outbound attempt BEFORE dispatch so crashes cannot reset budget.
        job = self._job_store.record_attempt_dispatched(
            job_id=job.job_id,
            worker_id=worker_id,
            expected_lease_token=job.lease_token,
            now_utc=self._now_fn().astimezone(UTC),
        )
        self._trigger_fault("after_attempt_dispatched")
        try:
            response = self._provider.fetch_historical_candles(req)
        except Exception as exc:
            attempts_used = int(getattr(exc, "http_attempts_used", 1))
            category, retryable, retry_after_s = self._classify_provider_error(exc)
            fin_utc = self._now_fn().astimezone(UTC)

            if category == FailureCategory.AUTH_EXPIRED_OR_INVALID:
                return (
                    self._job_store.transition_job(
                        job_id=job.job_id,
                        target_status=JobStatus.AUTH_BLOCKED,
                        worker_id=worker_id,
                        expected_lease_token=job.lease_token,
                        now_utc=fin_utc,
                        attempt_increment=attempts_used,
                        failure_category=category,
                        failure_detail=_sanitized_exception_message(exc),
                        attempt_started_at_utc=attempt_started_utc,
                    ),
                    False,
                )

            # Note: 1 attempt was already debited via record_attempt_dispatched().
            extra_attempts = max(0, attempts_used - 1)
            projected_attempts = job.attempt_count + extra_attempts
            if retryable and projected_attempts < job.max_attempts:
                delay_s = self._compute_retry_delay_s(projected_attempts, retry_after_s)
                return (
                    self._job_store.transition_job(
                        job_id=job.job_id,
                        target_status=JobStatus.RETRY_SCHEDULED,
                        worker_id=worker_id,
                        expected_lease_token=job.lease_token,
                        now_utc=fin_utc,
                        attempt_increment=attempts_used,
                        next_retry_at_utc=fin_utc + timedelta(seconds=delay_s),
                        failure_category=category,
                        failure_detail=_sanitized_exception_message(exc),
                        attempt_started_at_utc=attempt_started_utc,
                    ),
                    False,
                )

            return (
                self._job_store.transition_job(
                    job_id=job.job_id,
                    target_status=JobStatus.PERMANENTLY_FAILED,
                    worker_id=worker_id,
                    expected_lease_token=job.lease_token,
                    now_utc=fin_utc,
                    attempt_increment=attempts_used,
                    failure_category=category,
                    failure_detail=_sanitized_exception_message(exc),
                    attempt_started_at_utc=attempt_started_utc,
                ),
                False,
            )

        self._trigger_fault("after_provider_fetch")
        attempts_used = response.provenance.http_attempts
        if attempts_used > 1:
            return (
                self._job_store.transition_job(
                    job_id=job.job_id,
                    target_status=JobStatus.PERMANENTLY_FAILED,
                    worker_id=worker_id,
                    expected_lease_token=job.lease_token,
                    now_utc=self._now_fn().astimezone(UTC),
                    attempt_increment=attempts_used,
                    failure_category=FailureCategory.GOVERNANCE_BLOCKED,
                    failure_detail=(
                        f"Provider violated single-attempt HTTP policy ({attempts_used} attempts)."
                    ),
                    provenance=response.provenance.model_dump(mode="json"),
                    attempt_started_at_utc=attempt_started_utc,
                ),
                False,
            )
        prov_dict = response.provenance.model_dump(mode="json")

        try:
            bronze_artifact_id = self._archive_sanitized_bronze(
                job=job,
                response=response,
                retrieved_at_utc=self._now_fn().astimezone(UTC),
            )
        except Exception as exc:
            return (
                self._job_store.transition_job(
                    job_id=job.job_id,
                    target_status=JobStatus.PERMANENTLY_FAILED,
                    worker_id=worker_id,
                    expected_lease_token=job.lease_token,
                    now_utc=self._now_fn().astimezone(UTC),
                    attempt_increment=attempts_used,
                    failure_category=FailureCategory.GOVERNANCE_BLOCKED,
                    failure_detail=_sanitized_exception_message(exc),
                    provenance=prov_dict,
                    attempt_started_at_utc=attempt_started_utc,
                ),
                False,
            )

        self._trigger_fault("after_bronze_archive")

        if response.status == ResponseStatus.NO_DATA or (
            response.candles.height == 0 and response.provenance.raw_record_count == 0
        ):
            return (
                self._job_store.transition_job(
                    job_id=job.job_id,
                    target_status=JobStatus.NO_DATA,
                    worker_id=worker_id,
                    expected_lease_token=job.lease_token,
                    now_utc=self._now_fn().astimezone(UTC),
                    attempt_increment=attempts_used,
                    provenance=prov_dict,
                    returned_rows=0,
                    published_rows=0,
                    bronze_artifact_id=bronze_artifact_id,
                    validation_summary={"status": "NO_DATA", "is_clean": True},
                    attempt_started_at_utc=attempt_started_utc,
                ),
                False,
            )

        clean_df, flagged_df, report = partition_candles(
            response.candles,
            registry=self._registry,
            calendar=self._calendar,
        )
        # Honor stricter provider report if adapter checked registry/calendar.
        if (
            self._registry is None
            and self._calendar is None
            and not response.validation_report.is_clean
            and report.is_clean
        ):
            report = response.validation_report

        ret_min_open = (
            response.candles["bar_open_time"].min() if response.candles.height > 0 else None
        )
        ret_max_close = (
            response.candles["bar_close_time"].max() if response.candles.height > 0 else None
        )
        pub_min_open = clean_df["bar_open_time"].min() if clean_df.height > 0 else None
        pub_max_close = clean_df["bar_close_time"].max() if clean_df.height > 0 else None

        # Fence lease AND persist pre-publish validation/coverage checkpoint BEFORE touching Silver.
        job = self._job_store.checkpoint_pre_publish(
            job_id=job.job_id,
            worker_id=worker_id,
            expected_lease_token=job.lease_token,
            now_utc=self._now_fn().astimezone(UTC),
            provenance=prov_dict,
            returned_rows=response.candles.height,
            rejected_rows=report.rejected_rows,
            quarantined_rows=report.quarantined_rows,
            returned_min_open_utc=ret_min_open if isinstance(ret_min_open, datetime) else None,
            returned_max_close_utc=ret_max_close if isinstance(ret_max_close, datetime) else None,
            published_min_open_utc=pub_min_open if isinstance(pub_min_open, datetime) else None,
            published_max_close_utc=pub_max_close if isinstance(pub_max_close, datetime) else None,
            bronze_artifact_id=bronze_artifact_id,
            validation_summary=report.model_dump(mode="json"),
        )

        dataset = DatasetIdentity(
            dataset_id=job.dataset_id,
            dataset_version=job.dataset_version,
            layer=WarehouseLayer.SILVER,
            source=job.provider,
            adjustment_status=AdjustmentStatus(response.candles["adjustment_status"][0])
            if response.candles.height
            else AdjustmentStatus.UNVERIFIED,
            candle_schema_version=response.candles["schema_version"][0]
            if response.candles.height
            else CANDLE_SCHEMA_VERSION,
        )

        self._trigger_fault("before_silver_write")
        job = self._job_store.renew_lease_for_publication(
            job_id=job.job_id,
            worker_id=worker_id,
            expected_lease_token=job.lease_token,
            lease_extension_seconds=self._settings.ingestion_job_lease_seconds,
            now_utc=self._now_fn().astimezone(UTC),
        )
        try:
            write_res = self._warehouse.write_silver_candles(
                response.candles,
                dataset=dataset,
                registry=self._registry,
                calendar=self._calendar,
                require_full_validation=False,
                quarantine_dirty_rows=True,
                write_idempotency_key=idempotency_key,
                bronze_artifact_id=bronze_artifact_id,
                transformation_provenance="ingestion_orchestrator_v1",
                fault_hook=self._warehouse_fault_hook,
                pre_publish_fence=lambda: self._job_store.assert_lease_active(
                    job_id=job.job_id,
                    worker_id=worker_id,
                    expected_lease_token=job.lease_token,
                    now_utc=self._now_fn().astimezone(UTC),
                ),
            )
        except (WarehouseConflictError, WarehouseCorruptionError, MarketDataValidationError) as exc:
            cat = (
                FailureCategory.WAREHOUSE_CONFLICT
                if isinstance(exc, WarehouseConflictError)
                else (
                    FailureCategory.WAREHOUSE_CORRUPTION
                    if isinstance(exc, WarehouseCorruptionError)
                    else FailureCategory.VALIDATION_OR_QUALITY_BLOCKED
                )
            )
            return (
                self._job_store.transition_job(
                    job_id=job.job_id,
                    target_status=JobStatus.PERMANENTLY_FAILED,
                    worker_id=worker_id,
                    expected_lease_token=job.lease_token,
                    now_utc=self._now_fn().astimezone(UTC),
                    attempt_increment=attempts_used,
                    failure_category=cat,
                    failure_detail=_sanitized_exception_message(exc),
                    provenance=prov_dict,
                    returned_rows=response.candles.height,
                    returned_min_open_utc=(
                        ret_min_open if isinstance(ret_min_open, datetime) else None
                    ),
                    returned_max_close_utc=(
                        ret_max_close if isinstance(ret_max_close, datetime) else None
                    ),
                    bronze_artifact_id=bronze_artifact_id,
                    validation_summary=report.model_dump(mode="json"),
                    attempt_started_at_utc=attempt_started_utc,
                ),
                False,
            )

        self._trigger_fault("after_silver_commit")

        # Never treat HTTP 200 with rejected/quarantined rows or 0 clean rows as COMPLETED.
        has_quality_issues = (
            not report.is_clean
            or flagged_df.height > 0
            or write_res.outcome == WriteOutcome.QUARANTINED_ONLY
            or clean_df.height == 0
        )
        final_status = (
            JobStatus.PARTIAL_OR_QUALITY_BLOCKED if has_quality_issues else JobStatus.COMPLETED
        )
        fail_cat = FailureCategory.VALIDATION_OR_QUALITY_BLOCKED if has_quality_issues else None
        fail_msg = (
            f"Validation/quarantine issues blocked full completion: {report.issue_counts}"
            if has_quality_issues
            else None
        )

        # In case of IDEMPOTENT_NOOP when warehouse already held the committed rows cleanly:
        published_count = write_res.clean_rows_written
        if write_res.outcome == WriteOutcome.IDEMPOTENT_NOOP and clean_df.height > 0:
            published_count = clean_df.height

        finalized = self._job_store.transition_job(
            job_id=job.job_id,
            target_status=final_status,
            worker_id=worker_id,
            expected_lease_token=job.lease_token,
            now_utc=self._now_fn().astimezone(UTC),
            attempt_increment=attempts_used,
            failure_category=fail_cat,
            failure_detail=fail_msg,
            provenance=prov_dict,
            returned_rows=response.candles.height,
            published_rows=published_count,
            rejected_rows=report.rejected_rows,
            quarantined_rows=report.quarantined_rows,
            returned_min_open_utc=ret_min_open if isinstance(ret_min_open, datetime) else None,
            returned_max_close_utc=ret_max_close if isinstance(ret_max_close, datetime) else None,
            published_min_open_utc=pub_min_open if isinstance(pub_min_open, datetime) else None,
            published_max_close_utc=pub_max_close if isinstance(pub_max_close, datetime) else None,
            bronze_artifact_id=bronze_artifact_id,
            warehouse_batch_id=write_res.batch_id,
            quarantine_id=(
                write_res.quarantine_record.quarantine_id
                if write_res.quarantine_record is not None
                else None
            ),
            validation_summary=report.model_dump(mode="json"),
            attempt_started_at_utc=attempt_started_utc,
        )
        return finalized, False

    def reconcile_interrupted_jobs(
        self,
        *,
        now_utc: datetime | None = None,
        retry_delay_s: float = 1.0,
    ) -> dict[str, list[str]]:
        """Reconcile expired RUNNING leases against committed Silver/Quarantine, then recover."""
        now_dt = (now_utc or self._now_fn()).astimezone(UTC)
        reconciled_completed_ids: list[str] = []
        reconciled_partial_ids: list[str] = []
        for job in self._job_store.list_jobs(status=JobStatus.RUNNING):
            if job.lease_expires_at_utc is not None and job.lease_expires_at_utc <= now_dt:
                idk = self.write_idempotency_key_for_job(job)
                done = self._reconcile_committed_warehouse_batch(
                    job=job,
                    worker_id=job.lease_owner or "recovery",
                    attempt_started_utc=job.started_at_utc or now_dt,
                    idempotency_key=idk,
                    allow_expired_recovery=True,
                )
                if done is not None:
                    if done.status == JobStatus.COMPLETED:
                        reconciled_completed_ids.append(done.job_id)
                    else:
                        reconciled_partial_ids.append(done.job_id)

        recovered = self._job_store.recover_abandoned_jobs(
            now_utc=now_dt, retry_delay_s=retry_delay_s
        )
        return {
            "reconciled_completed_job_ids": reconciled_completed_ids,
            "reconciled_partial_or_quality_blocked_ids": reconciled_partial_ids,
            "recovered_lease_job_ids": [j.job_id for j in recovered],
        }

    def run_plan(
        self,
        *,
        plan_id: str | None = None,
        worker_id: str = "worker-1",
        max_jobs: int = 100,
    ) -> OrchestrationRunSummary:
        """Execute eligible jobs sequentially for `plan_id` up to `max_jobs`."""
        processed_ids: list[str] = []
        reconciled_count = 0
        counts: dict[JobStatus, int] = {s: 0 for s in JobStatus}

        with self._single_worker_host_lock():
            for _ in range(max_jobs):
                res = self.run_next_job(worker_id=worker_id, plan_id=plan_id)
                if res is None:
                    break
                job, was_reconciled = res
                processed_ids.append(job.job_id)
                if was_reconciled:
                    reconciled_count += 1
                counts[job.status] = counts.get(job.status, 0) + 1

        return OrchestrationRunSummary(
            worker_id=worker_id,
            jobs_processed=len(processed_ids),
            reconciled_without_fetch=reconciled_count,
            completed=counts[JobStatus.COMPLETED],
            partial_or_quality_blocked=counts[JobStatus.PARTIAL_OR_QUALITY_BLOCKED],
            no_data=counts[JobStatus.NO_DATA],
            retry_scheduled=counts[JobStatus.RETRY_SCHEDULED],
            auth_blocked=counts[JobStatus.AUTH_BLOCKED],
            permanently_failed=counts[JobStatus.PERMANENTLY_FAILED],
            job_ids=tuple(processed_ids),
        )


def build_default_ops_db_from_settings(settings: AppSettings) -> Path:
    """Resolve `ingestion_ops.sqlite` path cleanly from immutable settings."""
    _ = time.time()  # no-op anchor to ensure module runtime parity
    return settings.resolved_ingestion_ops_db_path
