"""Bounded non-blocking admission control for expensive read-only API operations."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager

from quantedge.api.data_services import InspectionError

DEFAULT_MAX_CONCURRENT_HEAVY_OPS = 2


class HeavyOpLimiter:
    """Thread-safe non-blocking semaphore preventing resource exhaustion on heavy endpoints.

    Permits are always released in a `finally` block on normal return, exception, or cancellation.
    When saturated, callers fail fast with sanitized HTTP 503 (`server_busy`) so lightweight
    status and monitoring endpoints remain responsive.
    """

    def __init__(self, max_concurrent: int = DEFAULT_MAX_CONCURRENT_HEAVY_OPS) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be >= 1.")
        self._max_concurrent = max_concurrent
        self._sem = threading.BoundedSemaphore(max_concurrent)

    @property
    def max_concurrent(self) -> int:
        return self._max_concurrent

    @contextmanager
    def acquire(self) -> Iterator[None]:
        if not self._sem.acquire(blocking=False):
            raise InspectionError(503, "server_busy")
        try:
            yield
        finally:
            self._sem.release()
