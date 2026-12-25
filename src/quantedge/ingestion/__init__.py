"""External market data provider adapters and read-only historical acquisition ports.

Dependency boundaries:
- Depends on `core` and `market_data` domain contracts/ports.
- Must NOT depend on `strategies`, `portfolio`, `risk`, or `execution`.
"""

from importlib import import_module
from typing import TYPE_CHECKING

from quantedge.ingestion.contracts import (
    AuthenticationState,
    AuthStatus,
    HistoricalCandleRequest,
    HistoricalCandleResponse,
    HistoricalDataProvider,
    ProviderCapabilities,
    ProviderSymbolResolver,
    RegistrySymbolResolver,
    RequestProvenance,
    ResponseStatus,
)
from quantedge.ingestion.exceptions import (
    DataUnavailableError,
    IngestionError,
    InvalidHistoryRequestError,
    InvalidSymbolError,
    ProviderAuthenticationError,
    ProviderNetworkError,
    ProviderPermissionError,
    ProviderRateLimitError,
    ProviderResponseError,
)
from quantedge.ingestion.job_store import SQLiteJobStore
from quantedge.ingestion.jobs import (
    ALLOWED_JOB_TRANSITIONS,
    TERMINAL_JOB_STATUSES,
    DuplicateJobError,
    FailureCategory,
    IngestionGovernanceError,
    IngestionJobAttemptRecord,
    IngestionJobError,
    IngestionJobRecord,
    InvalidJobTransitionError,
    JobStatus,
    PlanStatusSummary,
    validate_job_transition,
)
from quantedge.ingestion.ops_db import (
    SUPPORTED_OPS_SCHEMA_VERSIONS,
    IngestionOpsDatabase,
    OperationalStoreError,
)
from quantedge.ingestion.planner import (
    IngestionPlan,
    IngestionPlanner,
    IngestionPlanSpec,
    PlannedIngestionJob,
    SuspendedIntervalExclusion,
    SuspensionPolicy,
    compute_unfinished_candle_cutoff_utc,
    translate_interval_to_provider_epochs,
)
from quantedge.ingestion.rate_limiter import (
    MultiWindowRateLimiter,
    PersistentSQLiteRateLimiter,
    QuotaAttemptOutcome,
    QuotaStatus,
    RateLimiter,
    RateLimiterSnapshot,
    RateLimitPolicy,
    rate_limit_policy_for_plan,
)

if TYPE_CHECKING:
    from quantedge.ingestion.fyers_adapter import (
        FyersHistoricalDataProvider,
        FyersTimestampConvention,
    )
    from quantedge.ingestion.fyers_auth import (
        FileAuthStateStore,
        FileTokenStore,
        FyersAuthService,
        FyersAuthSession,
        FyersTokenRecord,
        PendingAuthStateRecord,
        compute_app_id_hash,
        compute_fyers_daily_expiry_utc,
    )
    from quantedge.ingestion.fyers_client import FyersHistoryRawResponse, FyersRestClient
    from quantedge.ingestion.http import HttpResponse, HttpTransport, HttpxTransport
    from quantedge.ingestion.orchestrator import IngestionOrchestrator, OrchestrationRunSummary
    from quantedge.ingestion.probe import (
        DEFAULT_PROBE_TARGET_IDS,
        CoverageProbeReport,
        CoverageProbeSpec,
        ProbeCheckResult,
        run_coverage_probe,
    )


# Inspection can load SQLite readers without importing provider transports.
_LAZY_EXPORTS = {
    "CoverageProbeReport": "probe",
    "CoverageProbeSpec": "probe",
    "DEFAULT_PROBE_TARGET_IDS": "probe",
    "FileAuthStateStore": "fyers_auth",
    "FileTokenStore": "fyers_auth",
    "FyersAuthService": "fyers_auth",
    "FyersAuthSession": "fyers_auth",
    "FyersHistoricalDataProvider": "fyers_adapter",
    "FyersHistoryRawResponse": "fyers_client",
    "FyersRestClient": "fyers_client",
    "FyersTimestampConvention": "fyers_adapter",
    "FyersTokenRecord": "fyers_auth",
    "HttpResponse": "http",
    "HttpTransport": "http",
    "HttpxTransport": "http",
    "IngestionOrchestrator": "orchestrator",
    "OrchestrationRunSummary": "orchestrator",
    "PendingAuthStateRecord": "fyers_auth",
    "ProbeCheckResult": "probe",
    "compute_app_id_hash": "fyers_auth",
    "compute_fyers_daily_expiry_utc": "fyers_auth",
    "run_coverage_probe": "probe",
}


def __getattr__(name: str) -> object:
    if name not in _LAZY_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = import_module(f".{_LAZY_EXPORTS[name]}", __name__)
    value: object = getattr(module, name)
    globals()[name] = value
    return value


__all__ = [
    "ALLOWED_JOB_TRANSITIONS",
    "DEFAULT_PROBE_TARGET_IDS",
    "SUPPORTED_OPS_SCHEMA_VERSIONS",
    "TERMINAL_JOB_STATUSES",
    "AuthStatus",
    "AuthenticationState",
    "CoverageProbeReport",
    "CoverageProbeSpec",
    "DataUnavailableError",
    "DuplicateJobError",
    "FailureCategory",
    "FileAuthStateStore",
    "FileTokenStore",
    "FyersAuthService",
    "FyersAuthSession",
    "FyersHistoricalDataProvider",
    "FyersHistoryRawResponse",
    "FyersRestClient",
    "FyersTimestampConvention",
    "FyersTokenRecord",
    "HistoricalCandleRequest",
    "HistoricalCandleResponse",
    "HistoricalDataProvider",
    "HttpResponse",
    "HttpTransport",
    "HttpxTransport",
    "IngestionError",
    "IngestionGovernanceError",
    "IngestionJobAttemptRecord",
    "IngestionJobError",
    "IngestionJobRecord",
    "IngestionOpsDatabase",
    "IngestionOrchestrator",
    "IngestionPlan",
    "IngestionPlanSpec",
    "IngestionPlanner",
    "InvalidHistoryRequestError",
    "InvalidJobTransitionError",
    "InvalidSymbolError",
    "JobStatus",
    "MultiWindowRateLimiter",
    "OperationalStoreError",
    "OrchestrationRunSummary",
    "PendingAuthStateRecord",
    "PersistentSQLiteRateLimiter",
    "PlanStatusSummary",
    "PlannedIngestionJob",
    "ProbeCheckResult",
    "ProviderAuthenticationError",
    "ProviderCapabilities",
    "ProviderNetworkError",
    "ProviderPermissionError",
    "ProviderRateLimitError",
    "ProviderResponseError",
    "ProviderSymbolResolver",
    "QuotaAttemptOutcome",
    "QuotaStatus",
    "RateLimitPolicy",
    "RateLimiter",
    "RateLimiterSnapshot",
    "RegistrySymbolResolver",
    "RequestProvenance",
    "ResponseStatus",
    "SQLiteJobStore",
    "SuspendedIntervalExclusion",
    "SuspensionPolicy",
    "compute_app_id_hash",
    "compute_fyers_daily_expiry_utc",
    "compute_unfinished_candle_cutoff_utc",
    "rate_limit_policy_for_plan",
    "run_coverage_probe",
    "translate_interval_to_provider_epochs",
    "validate_job_transition",
]
