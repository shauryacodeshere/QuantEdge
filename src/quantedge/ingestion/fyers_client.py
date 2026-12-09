"""Minimal read-only FYERS API v3 REST client (ADR-014).

Exposes ONLY historical market data retrieval (`GET /data/history`).
Order placement, modification, cancellation, and live streaming are intentionally absent.
"""

from __future__ import annotations

import json
import logging
import random
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from quantedge.ingestion.contracts import ResponseStatus
from quantedge.ingestion.exceptions import (
    InvalidHistoryRequestError,
    InvalidSymbolError,
    ProviderAuthenticationError,
    ProviderNetworkError,
    ProviderPermissionError,
    ProviderRateLimitError,
    ProviderResponseError,
)
from quantedge.ingestion.fyers_auth import FyersAuthService
from quantedge.ingestion.http import HttpResponse, HttpTransport
from quantedge.ingestion.rate_limiter import MultiWindowRateLimiter

_LOGGER = logging.getLogger("quantedge.ingestion.fyers")
_AUTH_ERROR_CODES = frozenset({-8, -15, -16, -17})
_SYMBOL_ERROR_CODES = frozenset({-300, -301})


@dataclass(frozen=True)
class FyersHistoryRawResponse:
    """Parsed raw FYERS `/data/history` payload using exact `Decimal` numeric values."""

    status: ResponseStatus
    candles: tuple[tuple[Decimal, ...], ...]
    http_status: int
    request_id: str
    requested_at_utc: datetime
    received_at_utc: datetime


def _parse_retry_after(headers: Any) -> float | None:
    raw = headers.get("retry-after") if headers else None
    if raw is None:
        return None
    try:
        delay = float(str(raw).strip())
        return max(0.0, min(delay, 60.0))
    except ValueError:
        return None


class FyersRestClient:
    """Typed, read-only FYERS v3 REST client with retries, backoff, and rate limiting."""

    def __init__(
        self,
        *,
        auth_service: FyersAuthService,
        transport: HttpTransport,
        rate_limiter: MultiWindowRateLimiter,
        api_base_url: str = "https://api-t1.fyers.in",
        timeout_s: float = 15.0,
        max_retries: int = 3,
        backoff_base_s: float = 0.5,
        jitter_fn: Callable[[float], float] = lambda cap: random.uniform(0.0, cap),  # noqa: S311
        sleep_fn: Callable[[float], None] = time.sleep,
        now_fn: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._auth = auth_service
        self._transport = transport
        self._limiter = rate_limiter
        self._api_base_url = api_base_url.rstrip("/")
        self._timeout_s = timeout_s
        self._max_retries = max_retries
        self._backoff_base_s = backoff_base_s
        self._jitter_fn = jitter_fn
        self._sleep_fn = sleep_fn
        self._now_fn = now_fn

    def _compute_backoff(self, attempt: int, retry_after_s: float | None) -> float:
        base: float = float(self._backoff_base_s * (2**attempt))
        jitter = float(self._jitter_fn(base * 0.25))
        delay = base + jitter
        if retry_after_s is not None:
            delay = max(delay, retry_after_s)
        return float(min(delay, 30.0))

    def _classify_error(self, resp: HttpResponse, payload: dict[str, Any]) -> Exception:
        status_code = resp.status_code
        fyers_code = payload.get("code")
        msg = str(payload.get("message", "")).strip()
        msg_lower = msg.lower()

        if (
            status_code == 401
            or fyers_code in _AUTH_ERROR_CODES
            or ("token" in msg_lower and "expire" in msg_lower)
        ):
            return ProviderAuthenticationError(
                f"FYERS authentication failed (http={status_code}, code={fyers_code})."
            )
        if (
            status_code == 403
            or "permission" in msg_lower
            or "plan" in msg_lower
            or "entitlement" in msg_lower
        ):
            return ProviderPermissionError(
                f"FYERS permission/plan restriction (http={status_code}, code={fyers_code})."
            )
        if status_code == 429 or "rate limit" in msg_lower or "limit reached" in msg_lower:
            return ProviderRateLimitError(
                f"FYERS rate limit exceeded (http={status_code}, code={fyers_code}).",
                retry_after_s=_parse_retry_after(resp.headers),
            )
        if fyers_code in _SYMBOL_ERROR_CODES or "invalid symbol" in msg_lower:
            return InvalidSymbolError(
                f"FYERS rejected symbol (http={status_code}, code={fyers_code})."
            )
        if (
            status_code in (400, 422)
            or fyers_code == -50
            or (
                "invalid" in msg_lower
                and ("range" in msg_lower or "resolution" in msg_lower or "date" in msg_lower)
            )
        ):
            return InvalidHistoryRequestError(
                f"FYERS rejected request parameters (http={status_code}, code={fyers_code})."
            )
        return ProviderResponseError(
            f"FYERS historical request failed (http={status_code}, code={fyers_code})."
        )

    def fetch_history(
        self,
        *,
        symbol: str,
        resolution: str,
        range_from_epoch: int,
        range_to_epoch: int,
        cont_flag: int = 0,
        oi_flag: int = 0,
    ) -> FyersHistoryRawResponse:
        """Fetch historical OHLCV bars from `GET /data/history` with exact `Decimal` parsing."""
        auth_header = self._auth.get_authorization_header()
        request_id = uuid.uuid4().hex[:12]
        url = f"{self._api_base_url}/data/history"
        params: dict[str, str | int] = {
            "symbol": symbol,
            "resolution": resolution,
            "date_format": 0,
            "range_from": range_from_epoch,
            "range_to": range_to_epoch,
            "cont_flag": cont_flag,
            "oi_flag": oi_flag,
        }

        last_transient: Exception | None = None
        for attempt in range(self._max_retries + 1):
            self._limiter.acquire()
            requested_at = self._now_fn().astimezone(UTC)
            try:
                resp = self._transport.request(
                    "GET",
                    url,
                    headers={"Authorization": auth_header.get_secret_value()},
                    params=params,
                    timeout_s=self._timeout_s,
                )
            except ProviderNetworkError as exc:
                last_transient = exc
                _LOGGER.warning(
                    "Transient network error during FYERS history fetch",
                    extra={"request_id": request_id, "symbol": symbol, "attempt": attempt},
                )
                if attempt < self._max_retries:
                    self._sleep_fn(self._compute_backoff(attempt, None))
                    continue
                raise

            received_at = self._now_fn().astimezone(UTC)

            if resp.status_code == 429:
                retry_after = _parse_retry_after(resp.headers)
                if retry_after is not None:
                    self._limiter.record_retry_after(retry_after)
                last_transient = ProviderRateLimitError(
                    "FYERS HTTP 429 rate limit exceeded.", retry_after_s=retry_after
                )
                if attempt < self._max_retries:
                    self._sleep_fn(self._compute_backoff(attempt, retry_after))
                    continue
                raise last_transient

            if 500 <= resp.status_code <= 599:
                last_transient = ProviderResponseError(
                    f"FYERS transient server error (HTTP {resp.status_code})."
                )
                if attempt < self._max_retries:
                    self._sleep_fn(self._compute_backoff(attempt, None))
                    continue
                raise last_transient

            try:
                payload = json.loads(
                    resp.body_text,
                    parse_float=Decimal,
                    parse_int=Decimal,
                )
            except json.JSONDecodeError:
                raise ProviderResponseError(
                    f"Malformed JSON from FYERS history endpoint (HTTP {resp.status_code})."
                ) from None

            if not isinstance(payload, dict):
                raise ProviderResponseError(
                    "Unexpected non-object JSON payload from FYERS history."
                )

            status_flag = payload.get("s")
            if resp.status_code != 200 or status_flag == "error":
                err = self._classify_error(resp, payload)
                if isinstance(err, ProviderRateLimitError) and attempt < self._max_retries:
                    if err.retry_after_s is not None:
                        self._limiter.record_retry_after(err.retry_after_s)
                    last_transient = err
                    self._sleep_fn(self._compute_backoff(attempt, err.retry_after_s))
                    continue
                raise err

            if status_flag == "no_data":
                _LOGGER.info(
                    "FYERS history returned no_data",
                    extra={
                        "request_id": request_id,
                        "symbol": symbol,
                        "resolution": resolution,
                        "http_status": resp.status_code,
                    },
                )
                return FyersHistoryRawResponse(
                    status=ResponseStatus.NO_DATA,
                    candles=(),
                    http_status=resp.status_code,
                    request_id=request_id,
                    requested_at_utc=requested_at,
                    received_at_utc=received_at,
                )

            if status_flag != "ok":
                raise ProviderResponseError(
                    f"Unexpected FYERS history status flag: {status_flag!r}"
                )

            raw_candles = payload.get("candles")
            if not isinstance(raw_candles, list):
                raise ProviderResponseError("FYERS history 'candles' field must be a list.")

            parsed_rows: list[tuple[Decimal, ...]] = []
            for row in raw_candles:
                if not isinstance(row, list) or len(row) < 6:
                    raise ProviderResponseError("Malformed candle row in FYERS history payload.")
                try:
                    decimals = tuple(
                        item if isinstance(item, Decimal) else Decimal(str(item))
                        for item in row[:6]
                    )
                except Exception as exc:
                    raise ProviderResponseError("Non-numeric field in FYERS candle row.") from exc
                if any(not val.is_finite() for val in decimals):
                    raise ProviderResponseError("Non-finite numeric value in FYERS candle row.")
                parsed_rows.append(decimals)

            _LOGGER.info(
                "FYERS history fetch succeeded",
                extra={
                    "request_id": request_id,
                    "symbol": symbol,
                    "resolution": resolution,
                    "http_status": resp.status_code,
                    "row_count": len(parsed_rows),
                },
            )
            return FyersHistoryRawResponse(
                status=ResponseStatus.OK,
                candles=tuple(parsed_rows),
                http_status=resp.status_code,
                request_id=request_id,
                requested_at_utc=requested_at,
                received_at_utc=received_at,
            )

        if last_transient is not None:
            raise last_transient
        raise ProviderResponseError("FYERS history request failed after exhausting retries.")
