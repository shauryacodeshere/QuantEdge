"""Monotonic simulation clock enforcing strict causal event ordering and execution delays."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from quantedge.backtesting.contracts import ExecutionTimingPolicy, SimulationClockSnapshot
from quantedge.backtesting.exceptions import BacktestLookaheadError
from quantedge.strategies import CandleObservation, TradingSignal


class SimulationClock:
    """Strictly monotonic UTC clock distinguishing event, availability, decision, & exec times.

    Invariants:
    - `decision_time_utc` moves strictly forward (`new >= current`); backwards jumps raise
      `BacktestLookaheadError`.
    - For any bar event `obs`, `decision_time_utc >= obs.effective_availability_time_utc
      >= obs.bar_close_time_utc > obs.bar_open_time_utc`.
    - `earliest_executable_time_utc = decision_time_utc + execution_delay_seconds`.
    """

    def __init__(self, *, execution_timing: ExecutionTimingPolicy | None = None) -> None:
        self._timing = execution_timing or ExecutionTimingPolicy()
        self._current_decision_time_utc: datetime | None = None
        self._earliest_executable_time_utc: datetime | None = None
        self._steps_executed = 0
        self._warmup_steps = 0
        self._active_steps = 0
        self._events_processed = 0

    @property
    def current_decision_time_utc(self) -> datetime | None:
        """Return current monotonic UTC decision timestamp, or None prior to first tick."""
        return self._current_decision_time_utc

    @property
    def earliest_executable_time_utc(self) -> datetime | None:
        """Return earliest eligible execution timestamp at current tick."""
        return self._earliest_executable_time_utc

    def advance_to(
        self,
        decision_time_utc: datetime,
        *,
        is_warmup: bool,
        event_count: int = 0,
    ) -> tuple[datetime, datetime]:
        """Advance monotonic simulation clock to `decision_time_utc`.

        Rejects naive timestamps and backwards clock movement (`BacktestLookaheadError`).
        """
        if decision_time_utc.tzinfo is None or decision_time_utc.utcoffset() is None:
            raise BacktestLookaheadError("SimulationClock requires timezone-aware UTC timestamps.")
        target = decision_time_utc.astimezone(UTC)

        if (
            self._current_decision_time_utc is not None
            and target <= self._current_decision_time_utc
        ):
            if target < self._current_decision_time_utc:
                raise BacktestLookaheadError(
                    f"Clock reversal prevented: {target.isoformat()} < "
                    f"{self._current_decision_time_utc.isoformat()}."
                )
            raise BacktestLookaheadError(
                f"Duplicate decision tick prevented at {target.isoformat()}; simultaneous events "
                "must be grouped into one batch."
            )

        self._current_decision_time_utc = target
        self._earliest_executable_time_utc = target + timedelta(
            seconds=self._timing.execution_delay_seconds
        )
        self._steps_executed += 1
        if is_warmup:
            self._warmup_steps += 1
        else:
            self._active_steps += 1
        self._events_processed += max(0, event_count)
        return self._current_decision_time_utc, self._earliest_executable_time_utc

    def snapshot(self) -> SimulationClockSnapshot:
        """Return immutable clock state snapshot."""
        return SimulationClockSnapshot(
            current_decision_time_utc=self._current_decision_time_utc,
            earliest_executable_time_utc=self._earliest_executable_time_utc,
            steps_executed=self._steps_executed,
            warmup_steps=self._warmup_steps,
            active_steps=self._active_steps,
            events_processed=self._events_processed,
        )


def assert_signal_not_executable_before(
    signal: TradingSignal,
    *,
    proposed_execution_time_utc: datetime,
    trigger_observation: CandleObservation | None = None,
) -> None:
    """Reject execution attempts before `earliest_executable_time_utc` or at bar open."""
    if (
        proposed_execution_time_utc.tzinfo is None
        or proposed_execution_time_utc.utcoffset() is None
    ):
        raise BacktestLookaheadError("proposed_execution_time_utc must be timezone-aware UTC.")
    prop = proposed_execution_time_utc.astimezone(UTC)

    if trigger_observation is not None and prop <= trigger_observation.bar_open_time_utc:
        raise BacktestLookaheadError(
            "Same-bar open execution forbidden: bar-close signal "
            f"(trigger open={trigger_observation.bar_open_time_utc.isoformat()}, "
            f"close={trigger_observation.bar_close_time_utc.isoformat()}) cannot execute at "
            f"{prop.isoformat()}."
        )
    if prop < signal.earliest_executable_time_utc:
        raise BacktestLookaheadError(
            f"Premature execution rejected: {prop.isoformat()} < "
            f"earliest_executable_time_utc={signal.earliest_executable_time_utc.isoformat()}."
        )
