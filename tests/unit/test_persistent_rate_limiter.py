"""Unit tests for persistent cross-process SQLite rate limiting and retry accounting."""

from __future__ import annotations

import json
import multiprocessing as mp
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import SecretStr

from quantedge.core.config import FyersPlan
from quantedge.ingestion import (
    FileAuthStateStore,
    FileTokenStore,
    FyersAuthService,
    FyersRestClient,
    HttpResponse,
    HttpTransport,
    IngestionOpsDatabase,
    PersistentSQLiteRateLimiter,
    ProviderNetworkError,
    ProviderRateLimitError,
    QuotaAttemptOutcome,
    RateLimitPolicy,
    rate_limit_policy_for_plan,
)


def _acquire_worker_proc(
    db_path_str: str,
    now_iso: str,
    daily_limit: int,
    attempts: int,
    out_q: mp.Queue[int],
) -> None:
    db = IngestionOpsDatabase(Path(db_path_str))
    policy = RateLimitPolicy(
        plan=FyersPlan.STANDARD,
        requests_per_second=100.0,
        requests_per_minute=50,
        requests_per_day=daily_limit,
        provider_max_rps=100.0,
        provider_max_rpm=50,
        provider_max_rpd=daily_limit,
    )
    now_dt = [datetime.fromisoformat(now_iso)]

    def _sleep(sec: float) -> None:
        now_dt[0] = now_dt[0] + timedelta(seconds=sec)

    limiter = PersistentSQLiteRateLimiter(
        db=db,
        policy=policy,
        provider="fyers",
        wall_clock_fn=lambda: now_dt[0],
        sleep_fn=_sleep,
    )
    succeeded = 0
    for _ in range(attempts):
        try:
            slot_id = limiter.acquire(max_wait_s=0.5)
            limiter.finalize_reservation(
                slot_id, outcome=QuotaAttemptOutcome.CONFIRMED_RESPONSE, http_status=200
            )
            now_dt[0] = now_dt[0] + timedelta(milliseconds=15)
            succeeded += 1
        except ProviderRateLimitError:
            break
    out_q.put(succeeded)


class _RetrySequenceTransport(HttpTransport):
    def __init__(self, events: list[HttpResponse | Exception]) -> None:
        self._events = list(events)
        self.calls = 0

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        params: dict[str, str | int] | None = None,
        json_body: dict[str, object] | None = None,
        timeout_s: float = 15.0,
    ) -> HttpResponse:
        _ = (method, url, headers, params, json_body, timeout_s)
        self.calls += 1
        ev = self._events.pop(0)
        if isinstance(ev, Exception):
            raise ev
        return ev


@pytest.mark.unit
def test_persistent_quota_survives_restart_crash_and_clock_rollback(tmp_path: Path) -> None:
    db_path = tmp_path / "ops_rl.sqlite"
    sim_now = [datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)]
    slept: list[float] = []

    def _sleep(sec: float) -> None:
        slept.append(sec)
        sim_now[0] = sim_now[0] + timedelta(seconds=sec)

    policy = rate_limit_policy_for_plan(FyersPlan.STANDARD, rps_override=2.0, rpm_override=4)
    assert policy.requests_per_day == 4000

    # Process A reserves 3 slots cleanly + leaves 1 RESERVED_INFLIGHT crash residue
    limiter_a = PersistentSQLiteRateLimiter(
        db=IngestionOpsDatabase(db_path),
        policy=policy,
        provider="fyers",
        wall_clock_fn=lambda: sim_now[0],
        sleep_fn=_sleep,
    )
    for _ in range(3):
        rid = limiter_a.acquire(max_wait_s=5.0)
        limiter_a.finalize_reservation(
            rid, outcome=QuotaAttemptOutcome.CONFIRMED_RESPONSE, http_status=200
        )
    # 4th slot simulates crash BEFORE finalize_reservation (stays RESERVED_INFLIGHT)
    _crashed_rid = limiter_a.acquire(max_wait_s=5.0)

    # Fresh Process B instance with exact same DB MUST remember all 4/min used & never reset!
    limiter_b = PersistentSQLiteRateLimiter(
        db=IngestionOpsDatabase(db_path),
        policy=policy,
        provider="fyers",
        wall_clock_fn=lambda: sim_now[0],
        sleep_fn=_sleep,
    )
    status_b = limiter_b.quota_status()
    assert status_b.used_24h == 4
    assert status_b.confirmed_24h == 3
    assert status_b.uncertain_or_inflight_24h == 1
    assert status_b.remaining_24h == 3996

    # Minute limit (4/min) rejects immediate 5th request when max_wait_s=5.0 (< ~59s left)
    with pytest.raises(ProviderRateLimitError, match="exceeds max_wait_s"):
        limiter_b.acquire(max_wait_s=5.0)

    # Clock rollback backward by 2 minutes MUST NOT clear the 4 active reservations!
    sim_now[0] = sim_now[0] - timedelta(minutes=2)
    with pytest.raises(ProviderRateLimitError, match="exceeds max_wait_s"):
        limiter_b.acquire(max_wait_s=5.0)
    rolled_status = limiter_b.quota_status()
    assert rolled_status.clock_rollback_events >= 1
    assert rolled_status.used_24h == 4

    # Persisted Retry-After survives fresh process restart cleanly
    sim_now[0] = datetime(2026, 12, 9, 10, 5, 0, tzinfo=UTC)
    limiter_b.record_retry_after(20.0, reason="http_429")
    limiter_c = PersistentSQLiteRateLimiter(
        db=IngestionOpsDatabase(db_path),
        policy=policy,
        provider="fyers",
        wall_clock_fn=lambda: sim_now[0],
        sleep_fn=_sleep,
    )
    with pytest.raises(ProviderRateLimitError) as exc_info:
        limiter_c.acquire(max_wait_s=1.0)
    assert exc_info.value.retry_after_s is not None and exc_info.value.retry_after_s >= 19.0


@pytest.mark.unit
def test_concurrent_multiprocess_quota_never_oversubscribes(tmp_path: Path) -> None:
    db_path = tmp_path / "ops_conc_rl.sqlite"
    IngestionOpsDatabase(db_path).initialize()
    now_iso = datetime(2026, 12, 9, 11, 0, 0, tzinfo=UTC).isoformat()

    ctx = mp.get_context("spawn")
    q: mp.Queue[int] = ctx.Queue()
    # 4 competing processes each try to grab 5 slots under shared daily ceiling = 7
    procs = [
        ctx.Process(
            target=_acquire_worker_proc,
            args=(str(db_path), now_iso, 7, 5, q),
        )
        for _ in range(4)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=20)
        assert p.exitcode == 0

    total_acquired = sum(q.get(timeout=5) for _ in range(4))
    assert total_acquired == 7


@pytest.mark.unit
def test_fyers_client_records_every_retry_and_ambiguous_outcome_in_sqlite(tmp_path: Path) -> None:
    token_path = tmp_path / "fyers_token.json"
    sim_now = [datetime(2026, 12, 9, 6, 0, 0, tzinfo=UTC)]

    transport = _RetrySequenceTransport(
        [
            ProviderNetworkError("simulated socket drop"),
            HttpResponse(
                status_code=429,
                body_text='{"s":"error","code":-1,"message":"rate limit"}',
                headers={"retry-after": "2"},
            ),
            HttpResponse(
                status_code=200,
                body_text='{"s":"ok","candles":[[1765242900,100.0,101.0,99.5,100.5,500]]}',
                headers={},
            ),
        ]
    )
    auth = FyersAuthService(
        app_id=SecretStr("DUMMYAPP-100"),
        secret_key=SecretStr("DUMMYSECRET"),
        redirect_uri="https://trade.fyers.in/api-login/redirect-uri/index.html",
        plan=FyersPlan.STANDARD,
        token_store=FileTokenStore(token_path),
        auth_state_store=FileAuthStateStore(tmp_path / "auth_state.json"),
        transport=transport,
        now_fn=lambda: sim_now[0],
    )
    # Seed valid token record via private file permissions
    import hashlib

    token_path.parent.mkdir(parents=True, exist_ok=True)
    token_path.write_text(
        json.dumps(
            {
                "access_token": "DUMMY_ACCESS_TOKEN_SAFE",
                "created_at_utc": sim_now[0].isoformat(),
                "expires_at_utc": (sim_now[0] + timedelta(hours=12)).isoformat(),
                "plan": "standard",
                "app_id_fingerprint": hashlib.sha256(b"DUMMYAPP-100").hexdigest()[:12],
            }
        ),
        encoding="utf-8",
    )
    token_path.chmod(0o600)

    def _advance(sec: float) -> None:
        sim_now[0] = sim_now[0] + timedelta(seconds=sec)

    ops_db = IngestionOpsDatabase(tmp_path / "ops_client.sqlite")
    limiter = PersistentSQLiteRateLimiter(
        db=ops_db,
        policy=rate_limit_policy_for_plan(FyersPlan.STANDARD),
        provider="fyers",
        wall_clock_fn=lambda: sim_now[0],
        sleep_fn=_advance,
    )
    client = FyersRestClient(
        auth_service=auth,
        transport=transport,
        rate_limiter=limiter,
        max_retries=2,
        backoff_base_s=0.5,
        jitter_fn=lambda _cap: 0.0,
        sleep_fn=_advance,
        now_fn=lambda: sim_now[0],
    )

    raw = client.fetch_history(
        symbol="NSE:SYNTH-EQ",
        resolution="1",
        range_from_epoch=1765242900,
        range_to_epoch=1765242960,
    )
    assert raw.attempts_used == 3
    status = limiter.quota_status()
    # 1 ambiguous network error + 1 confirmed HTTP 429 + 1 confirmed HTTP 200 = 3 total slots
    assert status.used_24h == 3
    assert status.confirmed_24h == 2
    assert status.uncertain_or_inflight_24h == 1
