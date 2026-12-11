"""Configurable multi-window rate limiting for Standard and Prime data API plans.

Persistence & concurrency note:
- Phase 1B.1 implements an in-process thread-safe sliding-window rate limiter with
  `snapshot()` / `restore_snapshot()` hooks.
- Phase 1C (bulk historical acquisition across restarts or multiple worker processes)
  must persist daily quota counters externally (e.g. SQLite/PostgreSQL/lockfile) so
  restarting a downloader mid-day preserves accurate 24-hour quota accounting.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.core.config import FyersPlan
from quantedge.ingestion.exceptions import ProviderRateLimitError
from quantedge.ingestion.ops_db import IngestionOpsDatabase

# Verified against official FYERS Data API documentation (2026-12-09):
# Standard: 5 req/s, 50 req/min, 5,000 req/day
# Prime:   10 req/s, 500 req/min, 500,000 req/day
_PLAN_CEILINGS: dict[FyersPlan, tuple[float, int, int]] = {
    FyersPlan.STANDARD: (5.0, 50, 5_000),
    FyersPlan.PRIME: (10.0, 500, 500_000),
}

# Conservative defaults intentionally below provider maximums to avoid hitting 429s.
_PLAN_CONSERVATIVE_DEFAULTS: dict[FyersPlan, tuple[float, int, int]] = {
    FyersPlan.STANDARD: (4.0, 40, 4_000),
    FyersPlan.PRIME: (8.0, 400, 400_000),
}


class RateLimitPolicy(BaseModel):
    """Plan-scoped sliding-window rate-limit configuration."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    plan: FyersPlan
    requests_per_second: float = Field(gt=0.0)
    requests_per_minute: int = Field(ge=1)
    requests_per_day: int = Field(ge=1)
    provider_max_rps: float = Field(gt=0.0)
    provider_max_rpm: int = Field(ge=1)
    provider_max_rpd: int = Field(ge=1)

    @model_validator(mode="after")
    def _ensure_within_provider_ceiling(self) -> RateLimitPolicy:
        if self.requests_per_second > self.provider_max_rps:
            raise ValueError(
                "Operational requests_per_second cannot exceed provider maximum for plan."
            )
        if self.requests_per_minute > self.provider_max_rpm:
            raise ValueError(
                "Operational requests_per_minute cannot exceed provider maximum for plan."
            )
        if self.requests_per_day > self.provider_max_rpd:
            raise ValueError(
                "Operational requests_per_day cannot exceed provider maximum for plan."
            )
        return self


def rate_limit_policy_for_plan(
    plan: FyersPlan,
    *,
    rps_override: float | None = None,
    rpm_override: int | None = None,
    rpd_override: int | None = None,
) -> RateLimitPolicy:
    """Build a conservative `RateLimitPolicy` for `plan`, applying optional overrides."""
    max_rps, max_rpm, max_rpd = _PLAN_CEILINGS[plan]
    def_rps, def_rpm, def_rpd = _PLAN_CONSERVATIVE_DEFAULTS[plan]
    return RateLimitPolicy(
        plan=plan,
        requests_per_second=rps_override if rps_override is not None else def_rps,
        requests_per_minute=rpm_override if rpm_override is not None else def_rpm,
        requests_per_day=rpd_override if rpd_override is not None else def_rpd,
        provider_max_rps=max_rps,
        provider_max_rpm=max_rpm,
        provider_max_rpd=max_rpd,
    )


@dataclass(frozen=True)
class RateLimiterSnapshot:
    """Serializable quota state snapshot for in-memory rate-limiter continuity."""

    daily_timestamps: tuple[float, ...]
    blocked_until_monotonic: float


class QuotaAttemptOutcome(StrEnum):
    """Transport outcome accounting classification for each reserved quota slot."""

    RESERVED_INFLIGHT = "RESERVED_INFLIGHT"
    CONFIRMED_RESPONSE = "CONFIRMED_RESPONSE"
    AMBIGUOUS_NETWORK_ERROR = "AMBIGUOUS_NETWORK_ERROR"
    CANCELLED_BEFORE_SEND = "CANCELLED_BEFORE_SEND"


class QuotaStatus(BaseModel):
    """Non-secret persistent quota usage summary across active sliding windows."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: str
    plan: str
    as_of_utc: datetime
    used_1s: int = Field(ge=0)
    limit_1s: int = Field(ge=1)
    used_60s: int = Field(ge=0)
    limit_60s: int = Field(ge=1)
    used_24h: int = Field(ge=0)
    limit_24h: int = Field(ge=1)
    remaining_24h: int = Field(ge=0)
    confirmed_24h: int = Field(ge=0)
    uncertain_or_inflight_24h: int = Field(ge=0)
    blocked_until_utc: datetime | None = Field(default=None)
    clock_rollback_events: int = Field(ge=0)
    high_water_wall_utc: datetime | None = Field(default=None)
    policy_assumption_note: str = Field(
        default=(
            "Tracks QuantEdge-local reservations persisted in ingestion_ops.sqlite; "
            "does not observe external API calls made outside this host/database."
        )
    )


@runtime_checkable
class RateLimiter(Protocol):
    """Provider-independent quota limiter port used at outbound HTTP transport boundaries."""

    @property
    def policy(self) -> RateLimitPolicy:
        """Return active `RateLimitPolicy`."""

    def acquire(self, *, max_wait_s: float = 5.0) -> str | None:
        """Reserve one request slot prior to transport dispatch or raise on exhaustion."""

    def finalize_reservation(
        self,
        reservation_id: str | None,
        *,
        outcome: QuotaAttemptOutcome,
        http_status: int | None = None,
        note: str = "",
    ) -> None:
        """Record final outcome (`CONFIRMED_RESPONSE` vs `AMBIGUOUS_NETWORK_ERROR`)."""

    def record_retry_after(self, delay_s: float, *, reason: str = "provider_429") -> None:
        """Pause subsequent reservations for at least `delay_s` seconds."""

    def remaining_daily_quota(self) -> int:
        """Return remaining requests permitted in the rolling 24-hour window."""


class MultiWindowRateLimiter:
    """Thread-safe sliding-window rate limiter enforcing 1s, 60s, and 24h quotas."""

    def __init__(
        self,
        policy: RateLimitPolicy,
        *,
        monotonic_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._policy = policy
        self._monotonic = monotonic_fn
        self._sleep = sleep_fn
        self._lock = threading.Lock()
        self._sec_window: deque[float] = deque()
        self._min_window: deque[float] = deque()
        self._day_window: deque[float] = deque()
        self._blocked_until: float = 0.0

    @property
    def policy(self) -> RateLimitPolicy:
        """Return active `RateLimitPolicy`."""
        return self._policy

    def _prune(self, now: float) -> None:
        sec_cutoff = now - 1.0
        while self._sec_window and self._sec_window[0] <= sec_cutoff:
            self._sec_window.popleft()

        min_cutoff = now - 60.0
        while self._min_window and self._min_window[0] <= min_cutoff:
            self._min_window.popleft()

        day_cutoff = now - 86_400.0
        while self._day_window and self._day_window[0] <= day_cutoff:
            self._day_window.popleft()

    def record_retry_after(self, delay_s: float, *, reason: str = "provider_429") -> None:
        """Pause subsequent acquisitions for at least `delay_s` seconds."""
        _ = reason
        if delay_s <= 0:
            return
        with self._lock:
            target = self._monotonic() + delay_s
            self._blocked_until = max(self._blocked_until, target)

    def acquire(self, *, max_wait_s: float = 5.0) -> str | None:
        """Acquire a single request slot, sleeping up to `max_wait_s` or raising."""
        deadline = self._monotonic() + max_wait_s
        max_per_sec = max(1, int(self._policy.requests_per_second))
        # Fractional RPS (e.g. 4.5) also enforces minimum spacing 1 / rps.
        min_spacing = 1.0 / self._policy.requests_per_second

        while True:
            wait_needed = 0.0
            with self._lock:
                now = self._monotonic()
                self._prune(now)

                if len(self._day_window) >= self._policy.requests_per_day:
                    raise ProviderRateLimitError(
                        f"Daily rate-limit quota exhausted ({self._policy.requests_per_day}/day)."
                    )

                if now < self._blocked_until:
                    wait_needed = max(wait_needed, self._blocked_until - now)

                if self._sec_window and (now - self._sec_window[-1]) < min_spacing:
                    wait_needed = max(wait_needed, min_spacing - (now - self._sec_window[-1]))

                if len(self._sec_window) >= max_per_sec:
                    wait_needed = max(wait_needed, (self._sec_window[0] + 1.0) - now)

                if len(self._min_window) >= self._policy.requests_per_minute:
                    wait_needed = max(wait_needed, (self._min_window[0] + 60.0) - now)

                if wait_needed <= 0.0:
                    self._sec_window.append(now)
                    self._min_window.append(now)
                    self._day_window.append(now)
                    return None

            if now + wait_needed > deadline:
                raise ProviderRateLimitError(
                    f"Rate-limit wait ({wait_needed:.2f}s) exceeds max_wait_s ({max_wait_s:.2f}s).",
                    retry_after_s=wait_needed,
                )
            self._sleep(wait_needed)

    def finalize_reservation(
        self,
        reservation_id: str | None,
        *,
        outcome: QuotaAttemptOutcome,
        http_status: int | None = None,
        note: str = "",
    ) -> None:
        """No-op for stateless in-memory limiter (persistent accounting requires SQLite)."""
        _ = (reservation_id, outcome, http_status, note)

    def remaining_daily_quota(self) -> int:
        """Return remaining requests allowed in the rolling 24-hour window."""
        with self._lock:
            self._prune(self._monotonic())
            return max(0, self._policy.requests_per_day - len(self._day_window))

    def snapshot(self) -> RateLimiterSnapshot:
        """Capture current 24h request timestamps for persistence."""
        with self._lock:
            self._prune(self._monotonic())
            return RateLimiterSnapshot(
                daily_timestamps=tuple(self._day_window),
                blocked_until_monotonic=self._blocked_until,
            )

    def restore_snapshot(self, snapshot: RateLimiterSnapshot) -> None:
        """Restore persisted rolling-day timestamps after process restart."""
        with self._lock:
            now = self._monotonic()
            self._sec_window.clear()
            self._min_window.clear()
            self._day_window = deque(
                ts for ts in snapshot.daily_timestamps if (now - 86_400.0) < ts <= now
            )
            self._blocked_until = max(self._blocked_until, snapshot.blocked_until_monotonic)


_US_PER_SEC = 1_000_000
_US_PER_MIN = 60 * _US_PER_SEC
_US_PER_DAY = 86_400 * _US_PER_SEC


def _dt_to_us(ts: datetime) -> int:
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("Quota clock timestamp must be timezone-aware UTC.")
    return round(ts.astimezone(UTC).timestamp() * _US_PER_SEC)


def _us_to_dt(epoch_us: int) -> datetime:
    return datetime.fromtimestamp(epoch_us / _US_PER_SEC, tz=UTC)


class PersistentSQLiteRateLimiter:
    """Cross-process persistent sliding-window quota limiter backed by `ingestion_ops.sqlite`.

    Guarantees:
    - Atomic `BEGIN IMMEDIATE` reservation prior to outbound transport dispatch.
    - Survives process restarts without resetting 1s/60s/24h counters or `Retry-After` blocks.
    - Preserves `RESERVED_INFLIGHT` and `AMBIGUOUS_NETWORK_ERROR` rows conservatively.
    - Guards against backward wall-clock jumps (`clock_watermark`) so prior reservations never
      expire early under NTP step-backs or manual clock rollback.
    """

    def __init__(
        self,
        *,
        db: IngestionOpsDatabase,
        policy: RateLimitPolicy,
        provider: str = "fyers",
        wall_clock_fn: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._db = db
        self._policy = policy
        self._provider = provider.strip().lower()
        self._wall_clock_fn = wall_clock_fn
        self._sleep_fn = sleep_fn
        self._thread_lock = threading.Lock()
        self._db.ensure_initialized()

    @property
    def policy(self) -> RateLimitPolicy:
        """Return active `RateLimitPolicy`."""
        return self._policy

    def _effective_now_us_in_tx(self, conn: object, wall_dt: datetime) -> tuple[int, int]:
        import sqlite3

        if not isinstance(conn, sqlite3.Connection):  # pragma: no cover - static narrow
            raise TypeError("Expected sqlite3.Connection")

        wall_us = _dt_to_us(wall_dt)
        row = conn.execute(
            "SELECT max_observed_wall_us, rollback_count FROM clock_watermark WHERE provider = ?",
            (self._provider,),
        ).fetchone()
        if row is None:
            conn.execute(
                """
                INSERT INTO clock_watermark (
                    provider, max_observed_wall_us, rollback_count, last_rollback_at_utc
                ) VALUES (?, ?, 0, NULL)
                """,
                (self._provider, wall_us),
            )
            return wall_us, wall_us

        prev_max = int(row["max_observed_wall_us"])
        if wall_us < prev_max:
            conn.execute(
                """
                UPDATE clock_watermark
                SET rollback_count = rollback_count + 1,
                    last_rollback_at_utc = ?
                WHERE provider = ?
                """,
                (wall_dt.astimezone(UTC).isoformat(), self._provider),
            )
            # Freeze effective window edge at previous high-water mark so rollback cannot
            # drop active 1s/60s/24h reservations or bypass Retry-After.
            return prev_max, wall_us

        if wall_us > prev_max:
            conn.execute(
                """
                UPDATE clock_watermark
                SET max_observed_wall_us = ?
                WHERE provider = ?
                """,
                (wall_us, self._provider),
            )
        return wall_us, wall_us

    def record_retry_after(self, delay_s: float, *, reason: str = "provider_429") -> None:
        """Persist a provider cooldown block across process restarts."""
        if delay_s <= 0:
            return
        with self._thread_lock, self._db.write_tx() as conn:
            wall_dt = self._wall_clock_fn()
            eff_us, _ = self._effective_now_us_in_tx(conn, wall_dt)
            target_us = eff_us + round(delay_s * _US_PER_SEC)
            row = conn.execute(
                "SELECT blocked_until_us FROM rate_limit_blocks WHERE provider = ?",
                (self._provider,),
            ).fetchone()
            existing = int(row["blocked_until_us"]) if row is not None else 0
            new_until = max(existing, target_us)
            conn.execute(
                """
                INSERT INTO rate_limit_blocks (provider, blocked_until_us, reason, updated_at_utc)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(provider) DO UPDATE SET
                    blocked_until_us = excluded.blocked_until_us,
                    reason = excluded.reason,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (self._provider, new_until, reason, wall_dt.astimezone(UTC).isoformat()),
            )

    def acquire(self, *, max_wait_s: float = 5.0) -> str:
        """Atomically reserve one slot in SQLite across processes, waiting if needed."""
        start_wall_us = _dt_to_us(self._wall_clock_fn())
        max_wait_us = round(max(0.0, max_wait_s) * _US_PER_SEC)
        deadline_us = start_wall_us + max_wait_us
        max_per_sec = max(1, int(self._policy.requests_per_second))
        min_spacing_us = round(_US_PER_SEC / self._policy.requests_per_second)
        accumulated_wait_us = 0

        while True:
            wait_us = 0
            with self._thread_lock, self._db.write_tx() as conn:
                wall_dt = self._wall_clock_fn()
                eff_us, raw_wall_us = self._effective_now_us_in_tx(conn, wall_dt)

                day_cutoff = eff_us - _US_PER_DAY
                min_cutoff = eff_us - _US_PER_MIN
                sec_cutoff = eff_us - _US_PER_SEC

                active_day = conn.execute(
                    """
                    SELECT reserved_effective_us FROM rate_limit_reservations
                    WHERE provider = ?
                      AND reserved_effective_us > ?
                      AND outcome != 'CANCELLED_BEFORE_SEND'
                    ORDER BY reserved_effective_us ASC
                    """,
                    (self._provider, day_cutoff),
                ).fetchall()

                day_timestamps = [int(r["reserved_effective_us"]) for r in active_day]
                if len(day_timestamps) >= self._policy.requests_per_day:
                    raise ProviderRateLimitError(
                        f"Persistent daily quota exhausted ({self._policy.requests_per_day}/day) "
                        f"for provider={self._provider!r}."
                    )

                block_row = conn.execute(
                    "SELECT blocked_until_us FROM rate_limit_blocks WHERE provider = ?",
                    (self._provider,),
                ).fetchone()
                if block_row is not None:
                    blocked_until = int(block_row["blocked_until_us"])
                    if eff_us < blocked_until:
                        wait_us = max(wait_us, blocked_until - eff_us)

                min_timestamps = [ts for ts in day_timestamps if ts > min_cutoff]
                sec_timestamps = [ts for ts in min_timestamps if ts > sec_cutoff]

                if sec_timestamps:
                    since_last = eff_us - sec_timestamps[-1]
                    if since_last < min_spacing_us:
                        wait_us = max(wait_us, min_spacing_us - since_last)

                if len(sec_timestamps) >= max_per_sec:
                    wait_us = max(wait_us, (sec_timestamps[0] + _US_PER_SEC) - eff_us)

                if len(min_timestamps) >= self._policy.requests_per_minute:
                    wait_us = max(wait_us, (min_timestamps[0] + _US_PER_MIN) - eff_us)

                if wait_us <= 0:
                    reservation_id = uuid.uuid4().hex
                    conn.execute(
                        """
                        INSERT INTO rate_limit_reservations (
                            reservation_id, provider, plan, reserved_effective_us,
                            wall_clock_us, outcome, http_status, note, created_at_utc,
                            finalized_at_utc
                        ) VALUES (?, ?, ?, ?, ?, 'RESERVED_INFLIGHT', NULL, '', ?, NULL)
                        """,
                        (
                            reservation_id,
                            self._provider,
                            self._policy.plan.value,
                            eff_us,
                            raw_wall_us,
                            wall_dt.astimezone(UTC).isoformat(),
                        ),
                    )
                    return reservation_id

            # Sleep OUTSIDE the SQLite lock so other workers and readers never stall.
            wait_s = wait_us / _US_PER_SEC
            accumulated_wait_us += wait_us
            if raw_wall_us + wait_us > deadline_us or accumulated_wait_us > max_wait_us:
                raise ProviderRateLimitError(
                    f"Persistent rate-limit wait ({wait_s:.2f}s) exceeds max_wait_s "
                    f"({max_wait_s:.2f}s).",
                    retry_after_s=wait_s,
                )
            self._sleep_fn(wait_s)

    def finalize_reservation(
        self,
        reservation_id: str | None,
        *,
        outcome: QuotaAttemptOutcome,
        http_status: int | None = None,
        note: str = "",
    ) -> None:
        """Update reservation outcome after outbound attempt completes or errors."""
        if reservation_id is None:
            return
        with self._thread_lock, self._db.write_tx() as conn:
            wall_dt = self._wall_clock_fn().astimezone(UTC)
            conn.execute(
                """
                UPDATE rate_limit_reservations
                SET outcome = ?,
                    http_status = ?,
                    note = ?,
                    finalized_at_utc = ?
                WHERE reservation_id = ?
                """,
                (outcome.value, http_status, note[:200], wall_dt.isoformat(), reservation_id),
            )

    def remaining_daily_quota(self) -> int:
        """Return remaining rolling 24-hour quota across all restarts."""
        return self.quota_status().remaining_24h

    def quota_status(self) -> QuotaStatus:
        """Return detailed rolling 1s/60s/24h usage, inflight counts, and clock-rollback state."""
        with self._thread_lock, self._db.read_conn() as conn:
            wall_dt = self._wall_clock_fn().astimezone(UTC)
            wall_us = _dt_to_us(wall_dt)
            wm_row = conn.execute(
                "SELECT max_observed_wall_us, rollback_count FROM clock_watermark "
                "WHERE provider = ?",
                (self._provider,),
            ).fetchone()
            if wm_row is not None:
                prev_max = int(wm_row["max_observed_wall_us"])
                eff_us = max(wall_us, prev_max)
                rollbacks = int(wm_row["rollback_count"])
                high_water = _us_to_dt(prev_max)
            else:
                eff_us = wall_us
                rollbacks = 0
                high_water = None

            day_cutoff = eff_us - _US_PER_DAY
            min_cutoff = eff_us - _US_PER_MIN
            sec_cutoff = eff_us - _US_PER_SEC

            rows = conn.execute(
                """
                SELECT reserved_effective_us, outcome
                FROM rate_limit_reservations
                WHERE provider = ?
                  AND reserved_effective_us > ?
                  AND outcome != 'CANCELLED_BEFORE_SEND'
                """,
                (self._provider, day_cutoff),
            ).fetchall()

            used_24h = len(rows)
            used_60s = sum(1 for r in rows if int(r["reserved_effective_us"]) > min_cutoff)
            used_1s = sum(1 for r in rows if int(r["reserved_effective_us"]) > sec_cutoff)
            confirmed_24h = sum(
                1 for r in rows if str(r["outcome"]) == QuotaAttemptOutcome.CONFIRMED_RESPONSE.value
            )
            uncertain_24h = used_24h - confirmed_24h

            block_row = conn.execute(
                "SELECT blocked_until_us FROM rate_limit_blocks WHERE provider = ?",
                (self._provider,),
            ).fetchone()
            blocked_dt: datetime | None = None
            if block_row is not None and int(block_row["blocked_until_us"]) > eff_us:
                blocked_dt = _us_to_dt(int(block_row["blocked_until_us"]))

            return QuotaStatus(
                provider=self._provider,
                plan=self._policy.plan.value,
                as_of_utc=wall_dt,
                used_1s=used_1s,
                limit_1s=max(1, int(self._policy.requests_per_second)),
                used_60s=used_60s,
                limit_60s=self._policy.requests_per_minute,
                used_24h=used_24h,
                limit_24h=self._policy.requests_per_day,
                remaining_24h=max(0, self._policy.requests_per_day - used_24h),
                confirmed_24h=confirmed_24h,
                uncertain_or_inflight_24h=uncertain_24h,
                blocked_until_utc=blocked_dt,
                clock_rollback_events=rollbacks,
                high_water_wall_utc=high_water,
            )
