"""Trading-session windows and chronological research contracts."""

from collections.abc import Iterable, Iterator
from datetime import date, datetime, timedelta
from enum import StrEnum
from math import prod
from typing import Literal

from pydantic import AwareDatetime, Field, model_validator

from quantedge.backtesting import ResearchRunMode
from quantedge.backtesting.fingerprints import digest
from quantedge.market_data import IST, AdjustmentStatus, ExchangeCalendar, TradingDayEntry
from quantedge.research.contracts import Contract, ExperimentSpec, Hash, ResultReference
from quantedge.storage import IntegrityCheckMode


class Window(Contract):
    sessions: tuple[date, ...] = Field(min_length=1)
    start: AwareDatetime
    end: AwareDatetime

    @model_validator(mode="after")
    def validate_bounds(self) -> "Window":
        if (
            tuple(sorted(set(self.sessions))) != self.sessions
            or self.start >= self.end
            or self.start.astimezone(IST).date() != self.sessions[0]
            or self.end.astimezone(IST).date() != self.sessions[-1]
        ):
            raise ValueError("Window bounds must match chronological trading sessions.")
        return self


class WindowPolicy(Contract):
    mode: Literal["rolling", "expanding"]
    train_sessions: int = Field(strict=True, ge=1, le=1_000)
    test_sessions: int = Field(strict=True, ge=1, le=1_000)
    step_sessions: int = Field(strict=True, ge=1, le=1_000)
    gap_sessions: int = Field(default=0, strict=True, ge=0, le=1_000)
    warmup_sessions: int = Field(default=0, strict=True, ge=0, le=1_000)
    max_folds: int = Field(strict=True, ge=1, le=32)
    incomplete: Literal["reject", "record"]
    calendar_known_at: AwareDatetime
    calendar_sha256: Hash
    selection: Literal["pareto_lexicographic_parameters_v1"]
    embargo: Literal["none_forward_only"] = "none_forward_only"

    @model_validator(mode="after")
    def validate_policy(self) -> "WindowPolicy":
        if self.step_sessions < self.test_sessions:
            raise ValueError("Out-of-sample evaluation windows must not overlap.")
        if self.warmup_sessions > self.train_sessions + self.gap_sessions:
            raise ValueError("Warm-up would require sessions before the pinned horizon.")
        return self


class WalkForwardSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    experiment: ExperimentSpec
    windows: WindowPolicy

    @model_validator(mode="after")
    def validate_replay(self) -> "WalkForwardSpec":
        replay = self.experiment.replay
        if (
            replay.run_mode != ResearchRunMode.SYNTHETIC_EXPLORATORY
            or not replay.allow_synthetic_data
            or replay.adjustment_status != AdjustmentStatus.RAW
            or replay.integrity_mode != IntegrityCheckMode.CHECKSUM
            or replay.simulation_policy.allow_unknown_availability
            or replay.warmup_bars
            or replay.warmup_until_utc is not None
            or self.experiment.benchmark_sha256 is not None
            or self.windows.calendar_known_at > replay.start_time_utc
            or replay.end_time_utc - replay.start_time_utc > timedelta(days=366)
            or self.experiment.budget.max_trials > 32
            or prod(len(axis.values) for axis in self.experiment.space.axes) > 4096
        ):
            raise ValueError("Walk-forward requires a bounded, pinned synthetic replay template.")
        return self

    @property
    def walk_id(self) -> str:
        return digest(self.model_dump(mode="json"))


class Fold(Contract):
    schema_version: Literal["1.0"] = "1.0"
    walk_id: Hash
    index: int = Field(ge=0)
    train: Window
    gap: Window | None = None
    warmup: Window | None = None
    test: Window | None = None
    available_test_sessions: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_chronology(self) -> "Fold":
        test_start = self.test.start if self.test else None
        if (
            (self.test is not None and len(self.test.sessions) != self.available_test_sessions)
            or (self.gap is not None and self.gap.start <= self.train.end)
            or (test_start is not None and test_start <= (self.gap or self.train).end)
            or (
                self.warmup is not None and test_start is not None and self.warmup.end >= test_start
            )
        ):
            raise ValueError("Fold windows violate chronological isolation.")
        return self

    @property
    def fold_id(self) -> str:
        return digest(self.model_dump(mode="json"))


class OutcomeInterval(Contract):
    schema_version: Literal["1.0"] = "1.0"
    observation_at: AwareDatetime
    outcome_available_at: AwareDatetime

    @model_validator(mode="after")
    def validate_interval(self) -> "OutcomeInterval":
        if self.outcome_available_at < self.observation_at:
            raise ValueError("Outcome must be available at or after observation.")
        return self


def purge_intervals[T](rows: Iterable[tuple[T, OutcomeInterval]], train: Window) -> Iterator[T]:
    """Keep only observations and fully known outcomes within the inclusive training bounds."""
    for payload, interval in rows:
        if train.start <= interval.observation_at <= interval.outcome_available_at <= train.end:
            yield payload


class FoldStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    INTERRUPTED = "interrupted"
    COMPLETED = "completed"
    FAILED = "failed"
    INFEASIBLE = "infeasible"
    INCOMPLETE = "incomplete"


class Selection(Contract):
    training_experiment_id: Hash
    training_trial_id: Hash
    training_result: ResultReference
    parameters_json: str
    parameters_sha256: Hash


def calendar_evidence(
    experiment: ExperimentSpec, calendar: ExchangeCalendar, known_at: datetime
) -> tuple[TradingDayEntry, ...]:
    replay = experiment.replay
    start = replay.start_time_utc.astimezone(IST).date()
    end = replay.end_time_utc.astimezone(IST).date()
    return observed_calendar_entries(calendar, start, end, known_at)


def observed_calendar_entries(
    calendar: ExchangeCalendar, start: date, end: date, known_at: datetime
) -> tuple[TradingDayEntry, ...]:
    """Require explicit observed calendar evidence for every date in the horizon."""
    entries = []
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        status = calendar.describe_date_as_of(day, known_as_of_utc=known_at)
        if status.entry is None or status.entry.availability_source != "OBSERVED":
            raise ValueError(f"Missing observed point-in-time calendar evidence for {day}.")
        entries.append(status.entry)
    return tuple(entries)


def calendar_digest(entries: tuple[TradingDayEntry, ...]) -> str:
    return digest([entry.model_dump(mode="json") for entry in entries])


def plan_folds(spec: WalkForwardSpec, calendar: ExchangeCalendar) -> tuple[Fold, ...]:
    policy, replay = spec.windows, spec.experiment.replay
    entries = calendar_evidence(spec.experiment, calendar, policy.calendar_known_at)
    if calendar_digest(entries) != policy.calendar_sha256:
        raise ValueError("Calendar evidence differs from the pinned fingerprint.")
    sessions = [
        (entry.trading_date, *entry.session.bounds_utc(entry.trading_date))
        for entry in entries
        if entry.session is not None
    ]
    if (
        len(sessions) < policy.train_sessions + policy.gap_sessions + policy.test_sessions
        or sessions[0][1] != replay.start_time_utc
        or sessions[-1][2] != replay.end_time_utc
    ):
        raise ValueError("Horizon requires whole sessions and at least one complete fold.")

    def window(begin: int, end: int) -> Window:
        return Window(
            sessions=tuple(item[0] for item in sessions[begin:end]),
            start=sessions[begin][1],
            end=sessions[end - 1][2],
        )

    folds = []
    identity = spec.walk_id
    for index in range(policy.max_folds):
        offset = index * policy.step_sessions
        train_end = offset + policy.train_sessions
        test_start = train_end + policy.gap_sessions
        if test_start >= len(sessions):
            break
        test_end = test_start + policy.test_sessions
        complete = test_end <= len(sessions)
        if not complete and policy.incomplete == "reject":
            raise ValueError("Incomplete final test window.")
        folds.append(
            Fold(
                walk_id=identity,
                index=index,
                train=window(offset if policy.mode == "rolling" else 0, train_end),
                gap=window(train_end, test_start) if policy.gap_sessions else None,
                warmup=window(test_start - policy.warmup_sessions, test_start)
                if policy.warmup_sessions
                else None,
                test=window(test_start, test_end) if complete else None,
                available_test_sessions=min(policy.test_sessions, len(sessions) - test_start),
            )
        )
        if not complete:
            break
    return tuple(folds)
