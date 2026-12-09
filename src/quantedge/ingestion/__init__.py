"""External market data provider adapters and read-only historical acquisition ports.

Dependency boundaries:
- Depends on `core` and `market_data` domain contracts/ports.
- Must NOT depend on `strategies`, `portfolio`, `risk`, or `execution`.
"""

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
from quantedge.ingestion.probe import (
    DEFAULT_PROBE_TARGET_IDS,
    CoverageProbeReport,
    CoverageProbeSpec,
    ProbeCheckResult,
    run_coverage_probe,
)
from quantedge.ingestion.rate_limiter import (
    MultiWindowRateLimiter,
    RateLimiterSnapshot,
    RateLimitPolicy,
    rate_limit_policy_for_plan,
)

__all__ = [
    "DEFAULT_PROBE_TARGET_IDS",
    "AuthStatus",
    "AuthenticationState",
    "CoverageProbeReport",
    "CoverageProbeSpec",
    "DataUnavailableError",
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
    "InvalidHistoryRequestError",
    "InvalidSymbolError",
    "MultiWindowRateLimiter",
    "PendingAuthStateRecord",
    "ProbeCheckResult",
    "ProviderAuthenticationError",
    "ProviderCapabilities",
    "ProviderNetworkError",
    "ProviderPermissionError",
    "ProviderRateLimitError",
    "ProviderResponseError",
    "ProviderSymbolResolver",
    "RateLimitPolicy",
    "RateLimiterSnapshot",
    "RegistrySymbolResolver",
    "RequestProvenance",
    "ResponseStatus",
    "compute_app_id_hash",
    "compute_fyers_daily_expiry_utc",
    "rate_limit_policy_for_plan",
    "run_coverage_probe",
]
