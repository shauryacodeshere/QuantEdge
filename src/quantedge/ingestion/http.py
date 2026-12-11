"""Minimal HTTP transport abstraction and `httpx` implementation for read-only ingestion."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

import httpx

from quantedge.ingestion.exceptions import ProviderNetworkError


@dataclass(frozen=True)
class HttpResponse:
    """Immutable HTTP response snapshot."""

    status_code: int
    headers: Mapping[str, str]
    body_text: str


@runtime_checkable
class HttpTransport(Protocol):
    """Injectable HTTP transport port enabling deterministic mocked integration tests."""

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, str | int] | None = None,
        json_body: Mapping[str, Any] | None = None,
        timeout_s: float = 15.0,
    ) -> HttpResponse:
        """Execute a single HTTP request and return an `HttpResponse`."""


class HttpxTransport:
    """Production `HttpTransport` backed by `httpx.Client` with TLS verification enabled."""

    is_real_network_transport: bool = True

    def __init__(self, *, client: httpx.Client | None = None) -> None:
        self._owns_client = client is None
        self._client = (
            client if client is not None else httpx.Client(verify=True, follow_redirects=False)
        )

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, str | int] | None = None,
        json_body: Mapping[str, Any] | None = None,
        timeout_s: float = 15.0,
    ) -> HttpResponse:
        """Execute HTTP request via `httpx`, translating transport errors cleanly."""
        try:
            response = self._client.request(
                method=method.upper(),
                url=url,
                headers=dict(headers) if headers is not None else None,
                params=dict(params) if params is not None else None,
                json=dict(json_body) if json_body is not None else None,
                timeout=timeout_s,
            )
        except httpx.TimeoutException:
            raise ProviderNetworkError(f"HTTP request timed out after {timeout_s}s.") from None
        except httpx.HTTPError as exc:
            raise ProviderNetworkError(f"HTTP transport error ({type(exc).__name__}).") from None

        return HttpResponse(
            status_code=response.status_code,
            headers={k.lower(): v for k, v in response.headers.items()},
            body_text=response.text,
        )

    def close(self) -> None:
        """Close underlying `httpx.Client` if owned by this transport."""
        if self._owns_client:
            self._client.close()
