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
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.core.config import FyersPlan
from quantedge.ingestion.exceptions import ProviderRateLimitError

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
    """Serializable quota state snapshot for future cross-process persistence."""

    daily_timestamps: tuple[float, ...]
    blocked_until_monotonic: float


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

    def record_retry_after(self, delay_s: float) -> None:
        """Pause subsequent acquisitions for at least `delay_s` seconds."""
        if delay_s <= 0:
            return
        with self._lock:
            target = self._monotonic() + delay_s
            self._blocked_until = max(self._blocked_until, target)

    def acquire(self, *, max_wait_s: float = 5.0) -> None:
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
                    return

            if now + wait_needed > deadline:
                raise ProviderRateLimitError(
                    f"Rate-limit wait ({wait_needed:.2f}s) exceeds max_wait_s ({max_wait_s:.2f}s).",
                    retry_after_s=wait_needed,
                )
            self._sleep(wait_needed)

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
