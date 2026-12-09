"""Unit tests for FYERS individual-app authentication and multi-window rate limiting."""

from __future__ import annotations

import json
import os
import stat
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from quantedge.core.config import FyersPlan
from quantedge.ingestion import (
    AuthStatus,
    FileTokenStore,
    FyersAuthService,
    HttpResponse,
    HttpxTransport,
    MultiWindowRateLimiter,
    ProviderAuthenticationError,
    ProviderNetworkError,
    ProviderRateLimitError,
    RateLimiterSnapshot,
    compute_app_id_hash,
    compute_fyers_daily_expiry_utc,
    rate_limit_policy_for_plan,
)


class _MockTransport:
    def __init__(self, responses: list[HttpResponse]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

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
        self.calls.append(
            {
                "method": method,
                "url": url,
                "headers": dict(headers or {}),
                "params": dict(params or {}),
                "json_body": dict(json_body or {}),
                "timeout_s": timeout_s,
            }
        )
        return self._responses.pop(0)


@pytest.mark.unit
def test_fyers_daily_expiry_calculation_ist_boundary() -> None:
    # 00:30 UTC == 06:00 IST (before 06:30 IST -> expires same day 06:30 IST == 01:00 UTC)
    before_cutoff = datetime(2026, 3, 10, 0, 30, tzinfo=UTC)
    assert compute_fyers_daily_expiry_utc(before_cutoff) == datetime(2026, 3, 10, 1, 0, tzinfo=UTC)

    # 04:00 UTC == 09:30 IST (after 06:30 IST -> expires next day 06:30 IST == 01:00 UTC)
    after_cutoff = datetime(2026, 3, 10, 4, 0, tzinfo=UTC)
    assert compute_fyers_daily_expiry_utc(after_cutoff) == datetime(2026, 3, 11, 1, 0, tzinfo=UTC)


@pytest.mark.unit
def test_fyers_auth_flow_csrf_hash_token_permissions_and_expiry(tmp_path: Path) -> None:
    now = datetime(2026, 3, 10, 4, 0, tzinfo=UTC)
    clock = [now]
    token_path = tmp_path / "secrets" / "fyers_token.json"
    transport = _MockTransport(
        [
            HttpResponse(
                status_code=200,
                headers={"content-type": "application/json"},
                body_text=json.dumps(
                    {
                        "s": "ok",
                        "code": 200,
                        "message": "",
                        "access_token": "DUMMY_ACCESS_TOKEN_ABC123",
                    }
                ),
            )
        ]
    )
    app_id = SecretStr("DUMMYAPP1-100")
    secret_key = SecretStr("DUMMY_SECRET_KEY_XYZ")
    redirect_uri = "https://trade.fyers.in/api-login/redirect-uri/index.html"

    service = FyersAuthService(
        app_id=app_id,
        secret_key=secret_key,
        redirect_uri=redirect_uri,
        plan=FyersPlan.STANDARD,
        token_store=FileTokenStore(token_path),
        transport=transport,
        now_fn=lambda: clock[0],
    )

    assert service.auth_state().status == AuthStatus.UNAUTHENTICATED
    session = service.start_authorization(state="fixed-csrf-state-123")
    assert "response_type=code" in session.authorization_url
    assert "DUMMY_SECRET_KEY_XYZ" not in session.authorization_url

    auth_state_path = token_path.with_name(f"{token_path.stem}.auth_state.json")
    assert auth_state_path.is_file()
    assert stat.S_IMODE(auth_state_path.stat().st_mode) == 0o600

    redirected = (
        f"{redirect_uri}?s=ok&code=200&auth_code=DUMMY_ONE_TIME_CODE&state=fixed-csrf-state-123"
    )
    bad_redirect = (
        f"{redirect_uri}?s=ok&code=200&auth_code=DUMMY_ONE_TIME_CODE&state=wrong-state-123"
    )

    # Forged expected_state or mismatched redirect state rejected against persisted state
    with pytest.raises(ProviderAuthenticationError, match="CSRF"):
        service.extract_auth_code_from_redirect(redirected, expected_state="wrong-state-123")
    with pytest.raises(ProviderAuthenticationError, match="CSRF"):
        service.extract_auth_code_from_redirect(bad_redirect)

    # Valid redirect succeeds once and consumes pending state atomically (single-use)
    code = service.extract_auth_code_from_redirect(redirected)
    assert code.get_secret_value() == "DUMMY_ONE_TIME_CODE"
    assert not auth_state_path.exists()

    # Replaying the exact same redirect URL is rejected immediately
    with pytest.raises(ProviderAuthenticationError, match=r"already been used|No pending"):
        service.extract_auth_code_from_redirect(redirected)

    state = service.exchange_auth_code(code)
    assert state.status == AuthStatus.AUTHENTICATED
    assert len(transport.calls) == 1
    assert transport.calls[0]["json_body"]["appIdHash"] == compute_app_id_hash(app_id, secret_key)
    assert "DUMMY_ACCESS_TOKEN_ABC123" not in json.dumps(state.model_dump(mode="json"))

    # File permissions must be owner-only (0600)
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600
    assert (
        service.get_authorization_header().get_secret_value()
        == "DUMMYAPP1-100:DUMMY_ACCESS_TOKEN_ABC123"
    )

    # Advance past 06:30 IST next day -> EXPIRED
    clock[0] = datetime(2026, 3, 11, 1, 5, tzinfo=UTC)
    assert service.auth_state().status == AuthStatus.EXPIRED
    with pytest.raises(ProviderAuthenticationError, match="EXPIRED"):
        service.get_authorization_header()

    # Overly permissive token file permissions rejected fail-closed
    os.chmod(token_path, 0o644)
    assert service.auth_state().status == AuthStatus.INVALID


@pytest.mark.unit
def test_fyers_auth_state_expiry_enforced(tmp_path: Path) -> None:
    clock = [datetime(2026, 3, 10, 4, 0, tzinfo=UTC)]
    token_path = tmp_path / "secrets" / "fyers_token.json"
    redirect_uri = "https://trade.fyers.in/api-login/redirect-uri/index.html"
    service = FyersAuthService(
        app_id=SecretStr("DUMMYAPP1-100"),
        secret_key=SecretStr("DUMMY_SECRET_KEY_XYZ"),
        redirect_uri=redirect_uri,
        plan=FyersPlan.STANDARD,
        token_store=FileTokenStore(token_path),
        transport=_MockTransport([]),
        auth_state_ttl_s=300.0,
        now_fn=lambda: clock[0],
    )
    session = service.start_authorization()
    redirected = f"{redirect_uri}?s=ok&code=200&auth_code=DUMMY_CODE_999&state={session.state}"

    clock[0] = clock[0] + timedelta(seconds=301)
    with pytest.raises(ProviderAuthenticationError, match="expired"):
        service.extract_auth_code_from_redirect(redirected)

    # Expired state file must also be cleared
    auth_state_path = token_path.with_name(f"{token_path.stem}.auth_state.json")
    assert not auth_state_path.exists()


@pytest.mark.unit
def test_httpx_transport_suppresses_raw_request_headers_from_exceptions() -> None:
    secret_header = "DUMMYAPP1-100:DUMMY_RAW_BEARER_ACCESS_TOKEN"

    def _failing_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection reset", request=request)

    client = httpx.Client(transport=httpx.MockTransport(_failing_handler))
    transport = HttpxTransport(client=client)
    try:
        with pytest.raises(ProviderNetworkError) as exc_info:
            transport.request(
                "GET",
                "https://api-t1.fyers.in/data/history",
                headers={"Authorization": secret_header},
            )
        assert exc_info.value.__cause__ is None
        assert secret_header not in str(exc_info.value)
        assert secret_header not in repr(exc_info.value)
    finally:
        client.close()


@pytest.mark.unit
def test_rate_limiter_standard_vs_prime_and_window_enforcement() -> None:
    std_policy = rate_limit_policy_for_plan(FyersPlan.STANDARD)
    prime_policy = rate_limit_policy_for_plan(FyersPlan.PRIME)
    assert std_policy.requests_per_second < std_policy.provider_max_rps
    assert std_policy.requests_per_minute < std_policy.provider_max_rpm
    assert std_policy.requests_per_day < std_policy.provider_max_rpd
    assert prime_policy.requests_per_minute > std_policy.requests_per_minute

    # Exceeding provider ceiling rejected
    with pytest.raises(ValueError, match="cannot exceed provider maximum"):
        rate_limit_policy_for_plan(FyersPlan.STANDARD, rps_override=10.0)

    # Simulated clock tests 1s spacing, Retry-After, and daily quota without real sleeping
    sim_time = [1_000.0]
    sleeps: list[float] = []

    def _sleep(dt: float) -> None:
        sleeps.append(dt)
        sim_time[0] += dt

    policy = rate_limit_policy_for_plan(
        FyersPlan.STANDARD, rps_override=2.0, rpm_override=10, rpd_override=3
    )
    limiter = MultiWindowRateLimiter(policy, monotonic_fn=lambda: sim_time[0], sleep_fn=_sleep)

    limiter.acquire()
    limiter.acquire()  # sleeps 0.5s due to 2 rps spacing
    assert sleeps == [0.5]

    limiter.record_retry_after(2.0)
    limiter.acquire()  # sleeps 2.0s due to Retry-After
    assert sleeps[-1] == 2.0

    # 4th call exhausts daily quota (rpd_override=3)
    with pytest.raises(ProviderRateLimitError, match="Daily rate-limit quota exhausted"):
        limiter.acquire()

    snap = limiter.snapshot()
    assert isinstance(snap, RateLimiterSnapshot)
    assert len(snap.daily_timestamps) == 3

    # Restoring snapshot after restart preserves daily quota usage
    restored = MultiWindowRateLimiter(policy, monotonic_fn=lambda: sim_time[0], sleep_fn=_sleep)
    restored.restore_snapshot(snap)
    assert restored.remaining_daily_quota() == 0
    sim_time[0] += timedelta(hours=25).total_seconds()
    assert restored.remaining_daily_quota() == 3
