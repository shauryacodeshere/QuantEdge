"""Operational evidence and admission decisions for durable synthetic warehouse replay."""

from datetime import datetime
from itertools import pairwise
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator

from quantedge.backtesting.broker_reconciliation import (
    BrokerSnapshot,
    ReconciliationReport,
)
from quantedge.backtesting.execution_recovery import ExecutionEvidence
from quantedge.market_data import IST, ExchangeCalendar, InstrumentRegistry, Timeframe
from quantedge.monitoring.health import (
    HealthEvaluation,
    HealthInspection,
    HealthObservation,
    HealthPolicy,
    ProbeObservation,
    ProbeStatus,
    ReconciliationObservation,
    RiskObservation,
    evaluate_health,
)
from quantedge.risk.contracts import RiskContract, fingerprint
from quantedge.strategies import ObservationBatch


class WarehouseOperational(RiskContract):
    """Bound independent synthetic probe tape with a disposable alert projection location."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    alert_path: Path = Field(exclude=True)
    policy: HealthPolicy = Field(default_factory=HealthPolicy)
    heartbeats: tuple[ProbeObservation, ...] = Field(max_length=100_000)
    snapshots: tuple[BrokerSnapshot, ...] = Field(max_length=100_000)

    @model_validator(mode="after")
    def _check_tape(self) -> "WarehouseOperational":
        if any(row.kind != "execution_heartbeat" for row in self.heartbeats):
            raise ValueError("Operational heartbeat tape must contain execution pulses.")
        for tape in (self.heartbeats, self.snapshots):
            times = tuple(row.observed_at_utc for row in tape)
            if any(a > b for a, b in pairwise(times)):
                raise ValueError("Operational evidence tape must be ordered by receipt time.")
        return self

    @property
    def binding_sha256(self) -> str:
        return fingerprint(self)


class OperationalDecision(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    matching: HealthEvaluation
    admission: HealthEvaluation


class OperationalCollector:
    """Bounded rolling evidence from verified synthetic execution components."""

    def __init__(
        self,
        options: WarehouseOperational,
        evidence: ExecutionEvidence,
        calendar: ExchangeCalendar,
        registry: InstrumentRegistry,
        instruments: tuple[str, ...],
    ) -> None:
        self.options = options
        self.evidence = evidence
        self.calendar = calendar
        self.registry = registry
        self.instruments = frozenset(instruments)
        self.marks: dict[str, tuple[datetime, datetime]] = {}
        self.pulse = 0
        self.snapshot = 0
        self.heartbeats: tuple[ProbeObservation, ...] = ()
        self.broker: ProbeObservation | None = None
        self.reconciliation: ReconciliationObservation | None = None

    def accept_batch(self, batch: ObservationBatch) -> None:
        at = batch.decision_time_utc
        for bar in batch.observations:
            if (
                bar.instrument_id in self.instruments
                and bar.timeframe == Timeframe.M1
                and self.evidence.simulator.accepts_governed_valuation_mark(
                    bar, self.calendar, self.registry, at=at
                )
            ):
                mark = (bar.bar_close_time_utc, bar.effective_availability_time_utc)
                if (
                    bar.instrument_id not in self.marks
                    or mark[0] > self.marks[bar.instrument_id][0]
                ):
                    self.marks[bar.instrument_id] = mark

    def due_snapshots(self, at: datetime, *, committed_at: datetime) -> tuple[BrokerSnapshot, ...]:
        first = self.snapshot
        while (
            self.snapshot < len(self.options.snapshots)
            and self.options.snapshots[self.snapshot].observed_at_utc <= at
            and (
                self.options.snapshots[self.snapshot].as_of_utc <= committed_at
                or self.options.snapshots[self.snapshot].as_of_utc
                > self.options.snapshots[self.snapshot].observed_at_utc
            )
        ):
            self.snapshot += 1
        return self.options.snapshots[first : self.snapshot]

    def observe_broker(
        self,
        snapshot: BrokerSnapshot,
        report: ReconciliationReport,
        *,
        usable: bool,
    ) -> None:
        self.broker = ProbeObservation(
            kind="broker_connectivity",
            source_id="synthetic-broker",
            observed_at_utc=snapshot.observed_at_utc,
            event_at_utc=snapshot.as_of_utc,
            verified=usable,
            status=ProbeStatus.READY,
        )
        self.reconciliation = ReconciliationObservation(
            source_id="synthetic-broker",
            observed_at_utc=report.checked_at_utc,
            verified=True,
            report=report,
        )

    def _accept_pulse(self, pulse: ProbeObservation) -> None:
        if not self.heartbeats:
            self.heartbeats = (pulse,)
            return
        prior = self.heartbeats[0]
        if (
            pulse.sequence is not None
            and prior.sequence is not None
            and pulse.sequence > prior.sequence
            and prior.event_at_utc < pulse.event_at_utc <= pulse.observed_at_utc
        ):
            self.heartbeats = (pulse,)
        elif pulse != self.heartbeats[-1]:
            self.heartbeats = (prior, pulse)

    def evaluate(self, at: datetime, *, persisted_at: datetime) -> HealthEvaluation:
        while (
            self.pulse < len(self.options.heartbeats)
            and self.options.heartbeats[self.pulse].observed_at_utc <= at
        ):
            self._accept_pulse(self.options.heartbeats[self.pulse])
            self.pulse += 1
        rows: list[HealthObservation] = [
            *self.heartbeats,
            ProbeObservation(
                kind="persistence",
                source_id="governed-journal",
                event_at_utc=persisted_at,
                observed_at_utc=at,
                verified=True,
                status=ProbeStatus.READY,
            ),
            RiskObservation(
                source_id="governed-loss-monitor",
                observed_at_utc=at,
                verified=True,
                state=self.evidence.monitor.state(),
            ),
        ]
        if self.marks.keys() == self.instruments:
            # The oldest required instrument governs the common entry readiness.
            rows.append(
                ProbeObservation(
                    kind="data_freshness",
                    source_id="sealed-m1",
                    event_at_utc=min(mark[0] for mark in self.marks.values()),
                    observed_at_utc=max(mark[1] for mark in self.marks.values()),
                    verified=True,
                    status=ProbeStatus.READY,
                )
            )
        if self.broker is not None:
            rows.append(self.broker)
        if self.reconciliation is not None:
            rows.append(self.reconciliation)
        return evaluate_health(
            HealthInspection(
                as_of_utc=at,
                policy=self.options.policy,
                observations=tuple(rows),
                calendar=self.calendar.revisions_for(at.astimezone(IST).date()),
            )
        )
