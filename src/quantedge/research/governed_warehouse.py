"""Opt-in research orchestration over the unchanged governed matching and risk engine."""

from __future__ import annotations

from collections.abc import Callable, Generator, Iterator
from contextlib import ExitStack, closing, nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from heapq import merge
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from quantedge.analytics.contracts import DrawdownMetrics
from quantedge.analytics.metrics import Drawdowns
from quantedge.backtesting.clock import SimulationClock
from quantedge.backtesting.contracts import (
    BacktestConfig,
    CorporateActionCoverage,
    DatasetSnapshotRef,
    QualityReportRef,
    SimulationClockSnapshot,
    SourceIdentityRecord,
    UniverseProvenance,
)
from quantedge.backtesting.engine import (
    OrderIntentProposer,
    _resolve_quality_report_ref,
    _validate_emitted_signal,
    resolve_source_identity,
)
from quantedge.backtesting.exceptions import (
    BacktestConfigError,
    BacktestDataError,
    BacktestGovernanceError,
)
from quantedge.backtesting.execution_recovery import ExecutionEvidence
from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.fingerprints import (
    accounting_digest,
    canonical_bytes,
    digest,
    execution_digest,
)
from quantedge.backtesting.governed_replay import GovernedReplayResult, run_governed_replay
from quantedge.backtesting.orders import (
    ExecutionProfile,
    LiquidationScope,
    OrderExecutionError,
    OrderStatus,
)
from quantedge.backtesting.replay import (
    ReplayCounters,
    TimeBoundedStrategyContext,
    iter_chronological_batches,
    strategy_configuration_registry,
    validate_replay_dataset_and_files,
)
from quantedge.backtesting.universe import resolve_universe
from quantedge.backtesting.warehouse_governance import (
    WarehouseObservations,
    load_reference_window,
    logical_dataset_digest,
    require_synthetic_warehouse,
    session_cutoffs,
    verify_warehouse,
)
from quantedge.core import ExecutionMode
from quantedge.features import (
    FeatureEngine,
    FeatureManifest,
    FeatureSource,
    FeatureValue,
    RegimeObservation,
)
from quantedge.market_data import IST, InstrumentRegistry, Timeframe
from quantedge.monitoring.operational import OperationalCollector
from quantedge.portfolio import (
    AccountingReport,
    ExecutionAtomicity,
    FeeScheduleError,
    FeeScheduleRegistry,
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    ProductType,
    SettlementCalendar,
    TimeInForce,
    TransactionCostEngine,
)
from quantedge.quality import QualityReportStore
from quantedge.reference_data import ReferenceDataRepository
from quantedge.research.warehouse_recovery import (
    WarehouseDurability,
    WarehouseExecutionRecovery,
    durable_strategy_identity,
    warehouse_execution_lease,
)
from quantedge.risk import (
    InstrumentEvidence,
    LossMonitor,
    RiskDecision,
    RiskPolicy,
    SectorClassification,
    TradeProposal,
)
from quantedge.storage import HistoricalWarehouse
from quantedge.strategies import (
    ObservationBatch,
    PortfolioView,
    SignalDirection,
    Strategy,
    StrategyState,
    TradingSignal,
)
from quantedge.strategies.delivery import DeliveryStrategy
from quantedge.strategies.intraday import IntradayStrategy

_FEATURE_VALUE = TypeAdapter(FeatureValue)
_REGIME_OBSERVATION = TypeAdapter(RegimeObservation)


@dataclass(frozen=True, slots=True)
class GovernedStrategyBinding:
    """Route a signal strategy through the independent quantity and stop risk checks."""

    strategy: Strategy
    request_quantity: int
    stop_distance_ticks: int
    proposer: OrderIntentProposer | None = None


class GovernedWarehouseEmergency(BaseModel):
    """Predeclared synthetic operator intervention at a causal processing cutoff."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    at_utc: AwareDatetime
    operator_id: str = Field(min_length=1)
    detail: str = Field(min_length=1, max_length=160)
    scope: tuple[LiquidationScope, ...] | None = None


class WarehouseCoverage(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    instruments: int
    sessions: int
    expected_minutes: int
    eligible_valuation_minutes: int
    observations_read: int
    observations_dispatched: int
    outside_session: int
    non_executable: int
    late_or_duplicate: int
    reported_gaps: int
    quality_limitations: tuple[str, ...]


class WarehouseIntentEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    proposal: TradeProposal
    exit_outcome: Literal["owner_exit_scheduled", "owner_exit_rejected"] | None = None
    exit_rejection_reason: str | None = None


class GovernedWarehouseResult(BaseModel):
    """Content-addressable synthetic artifact, separate from legacy result persistence."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0.0", "1.1.0"] = "1.0.0"
    execution_scope: Literal["fully_governed_synthetic_warehouse"] = (
        "fully_governed_synthetic_warehouse"
    )
    status: Literal["completed", "incomplete_terminal_valuation", "unresolved_exposure"]
    dataset: DatasetSnapshotRef
    manifest_checksums: tuple[str, ...]
    logical_dataset_sha256: str | None = Field(
        default=None, pattern=r"^[a-f0-9]{64}$", exclude_if=lambda value: value is None
    )
    logical_quality_sha256: str | None = Field(
        default=None, pattern=r"^[a-f0-9]{64}$", exclude_if=lambda value: value is None
    )
    config_sha256: str
    quality_report: QualityReportRef | None
    reference_sha256: str
    calendar_sha256: str
    universe: UniverseProvenance
    instrument_registry_sha256: str
    sector_evidence_sha256: str
    source_identity: SourceIdentityRecord
    strategy_bindings_sha256: str
    clock: SimulationClockSnapshot
    coverage: WarehouseCoverage
    features: FeatureManifest | None
    strategy_states: tuple[StrategyState, ...]
    signals_sha256: str
    emergency_commands: tuple[GovernedWarehouseEmergency, ...]
    unapplied_emergency_cutoffs: tuple[datetime, ...]
    intents: tuple[WarehouseIntentEvidence, ...]
    replay: GovernedReplayResult
    accounting: AccountingReport
    accounting_policy_sha256: str
    sizing_policy_sha256: str | None
    fee_schedule_sha256: tuple[str, ...]
    settlement_sha256: str
    corporate_action_coverage_sha256: str
    drawdown: DrawdownMetrics | None
    replay_sha256: str
    execution_sha256: str
    accounting_sha256: str

    def accounting_digest(self) -> str:
        return accounting_digest(
            self.accounting,
            self.accounting_policy_sha256,
            self.sizing_policy_sha256,
            self.fee_schedule_sha256,
            {
                "synthetic_settlement_sha256": self.settlement_sha256,
                "synthetic_action_coverage_sha256": self.corporate_action_coverage_sha256,
            },
        )

    @model_validator(mode="after")
    def _check_evidence(self) -> GovernedWarehouseResult:
        if (
            self.dataset.source != "synthetic"
            or not self.dataset.contains_synthetic_reference_data
            or not self.manifest_checksums
            or (self.schema_version == "1.1.0") != (self.logical_dataset_sha256 is not None)
            or (
                self.schema_version == "1.1.0"
                and (
                    (self.quality_report is None) != (self.logical_quality_sha256 is None)
                    or (
                        self.features is not None
                        and self.features.source.snapshot_digest != self.logical_dataset_sha256
                    )
                )
            )
            or (self.schema_version == "1.0.0" and self.logical_quality_sha256 is not None)
            or self.replay.execution.execution_profile != ExecutionProfile.FULLY_GOVERNED
            or self.replay.execution.schema_version != "1.6.0"
            or not self.replay.execution.owner_selective_lots
            or self.accounting.final_equity_snapshot != self.replay.final_equity
            or self.replay_sha256 != self.replay.replay_sha256
            or self.execution_sha256
            != execution_digest(self.replay.execution, self.replay.execution_policy_sha256)
            or self.accounting_sha256 != self.accounting_digest()
        ):
            raise ValueError("Governed warehouse evidence failed consistency checks.")
        if self.status != _terminal_status(self.replay, self.accounting):
            raise ValueError("Governed warehouse status contradicts terminal evidence.")
        return self

    @property
    def result_sha256(self) -> str:
        """Return the logical research result digest, or the historical v1.0 digest."""
        if self.schema_version == "1.0.0":
            return self.physical_provenance_sha256
        return digest(
            self.model_dump(
                mode="json",
                exclude={
                    "dataset": {"snapshot_digest"},
                    "manifest_checksums": True,
                    "quality_report": True,
                },
            )
        )

    @property
    def physical_provenance_sha256(self) -> str:
        """Bind the complete serialized result to the exact verified physical seal."""
        return digest(self.model_dump(mode="json"))


def _terminal_status(
    replay: GovernedReplayResult, accounting: AccountingReport
) -> Literal["completed", "incomplete_terminal_valuation", "unresolved_exposure"]:
    if (
        replay.intraday_rollover_blocked
        or any(
            event.status == "unresolved_exposure" for event in replay.execution.liquidation_events
        )
        or any(failure.unprotected_quantity for failure in replay.execution.protection_failures)
        or any(
            row.quantity and row.product_type == ProductType.INTRADAY
            for row in accounting.owner_positions
        )
    ):
        return "unresolved_exposure"
    equity, loss = replay.final_equity, replay.final_loss
    if (
        not equity.valuation_complete
        or equity.stale_instrument_ids
        or not loss.valuation_valid
        or loss.last_good.closing is None
        or loss.last_good.session_date != equity.snapshot_time_utc.astimezone(IST).date()
    ):
        return "incomplete_terminal_valuation"
    return "completed"


def _build_signal_intents(
    signals: tuple[TradingSignal, ...],
    *,
    product: ProductType,
    quantity: int,
    holdings: dict[str, int],
    marks: WarehouseObservations,
) -> tuple[OrderIntent, ...]:
    orders = []
    for signal in signals:
        if len(signal.legs) != 1:
            raise BacktestConfigError("Governed execution supports single-leg signals only.")
        leg = signal.legs[0]
        if leg.direction not in (SignalDirection.LONG, SignalDirection.EXIT):
            continue
        if leg.direction == SignalDirection.LONG:
            side, qty, tif = OrderSide.BUY, quantity * leg.ratio, TimeInForce.IOC
        else:
            side, qty = OrderSide.SELL, holdings.get(leg.instrument_id, 0)
            tif = TimeInForce.DAY if product == ProductType.INTRADAY else TimeInForce.GTC
        if not qty:
            continue
        quote = marks.marks.get(leg.instrument_id)
        identity = "gw_" + digest([signal.strategy_id, signal.signal_id])[:32]
        orders.append(
            OrderIntent(
                intent_id=identity,
                idempotency_key=identity,
                signal_id=signal.signal_id,
                strategy_id=signal.strategy_id,
                execution_mode=ExecutionMode.BACKTEST,
                event_time_utc=signal.event_time_utc,
                processing_time_utc=signal.decision_time_utc,
                earliest_executable_time_utc=signal.earliest_executable_time_utc,
                product_type=product,
                legs=(
                    OrderIntentLeg(
                        instrument_id=leg.instrument_id,
                        side=side,
                        quantity=qty,
                        order_type=OrderType.MARKET,
                        time_in_force=tif,
                    ),
                ),
                estimated_notional=Decimal(0) if quote is None else quote.close_decimal() * qty,
                estimated_margin_required=Decimal(0),
            )
        )
    return tuple(orders)


def _validate_route(
    intent: OrderIntent,
    signals: dict[str, TradingSignal],
    product: ProductType,
    owner: str,
    cutoff: datetime,
) -> None:
    if type(intent) is not OrderIntent:
        raise BacktestGovernanceError(
            "Governed proposers must return validated OrderIntent objects."
        )
    signal = signals.get(intent.signal_id)
    if (
        signal is None
        or signal.strategy_id != owner
        or intent.strategy_id != owner
        or intent.product_type != product
        or intent.execution_mode != ExecutionMode.BACKTEST
        or intent.execution_atomicity != ExecutionAtomicity.INDEPENDENT
        or len(intent.legs) != 1
        or len(signal.legs) != 1
        or intent.processing_time_utc != cutoff
        or intent.event_time_utc != signal.event_time_utc
        or intent.earliest_executable_time_utc < signal.earliest_executable_time_utc
        or intent.estimated_margin_required != 0
        or signal.valid_until_utc is not None
    ):
        raise BacktestGovernanceError(
            "Proposed intent is outside its governed signal and owner scope."
        )
    leg, analytical = intent.legs[0], signal.legs[0]
    if (
        leg.instrument_id != analytical.instrument_id
        or (leg.side == OrderSide.BUY and analytical.direction != SignalDirection.LONG)
        or (
            leg.side == OrderSide.SELL
            and (analytical.direction != SignalDirection.EXIT or leg.order_type != OrderType.MARKET)
        )
    ):
        raise BacktestGovernanceError(
            "Proposed side or instrument differs from the governed signal."
        )


def _bound_batches(
    raw: Generator[ObservationBatch, None, None],
    timers: Iterator[datetime],
    config: BacktestConfig,
    clock: SimulationClock,
    observations: WarehouseObservations,
    counters: ReplayCounters,
) -> Generator[ObservationBatch, None, None]:
    timer = next(timers, None)
    delay = config.simulation_policy.execution_timing.execution_delay_seconds
    ordinal = 0

    def at(batch: ObservationBatch) -> ObservationBatch:
        nonlocal ordinal
        has_bars = bool(batch.observations)
        warmup = (
            batch.decision_time_utc < config.warmup_until_utc
            if config.warmup_until_utc is not None
            else ordinal < config.warmup_bars
        )
        if has_bars:
            ordinal += 1
        cutoff, executable = clock.advance_to(
            batch.decision_time_utc, is_warmup=warmup, event_count=len(batch.observations)
        )
        return ObservationBatch(
            decision_time_utc=cutoff,
            earliest_executable_time_utc=executable,
            is_warmup=warmup,
            observations=batch.observations,
        )

    def timer_batch(cutoff: datetime) -> ObservationBatch:
        return at(ObservationBatch(cutoff, cutoff + timedelta(seconds=delay), False, ()))

    try:
        for batch in raw:
            while timer is not None and timer < batch.decision_time_utc:
                yield timer_batch(timer)
                timer = next(timers, None)
            if timer == batch.decision_time_utc:
                timer = next(timers, None)
            yield at(observations.filter(batch, counters))
        while timer is not None:
            yield timer_batch(timer)
            timer = next(timers, None)
    finally:
        raw.close()


def run_governed_warehouse_replay(
    *,
    warehouse: HistoricalWarehouse,
    config: BacktestConfig,
    risk_policy: RiskPolicy,
    strategies: tuple[GovernedStrategyBinding, ...],
    registry: InstrumentRegistry,
    reference_repository: ReferenceDataRepository,
    corporate_action_coverage: CorporateActionCoverage,
    settlement_calendar: SettlementCalendar,
    sectors: tuple[SectorClassification, ...],
    loss_journal_path: Path | None = None,
    emergency_commands: tuple[GovernedWarehouseEmergency, ...] = (),
    durability: WarehouseDurability | None = None,
    _commit_fault_hook: Callable[[str], None] | None = None,
    _journal_fault_hook: Callable[[str, datetime], None] | None = None,
) -> GovernedWarehouseResult:
    """Run trusted, signal-only plugins on sealed synthetic warehouse observations."""
    require_synthetic_warehouse(config, settlement_calendar)
    policy, accountant_policy = config.execution_policy, config.accounting_policy
    if (
        policy is None
        or accountant_policy is None
        or risk_policy.loss is None
        or risk_policy.loss.closing_grace_seconds is None
        or risk_policy.allocation is None
        or risk_policy.concentration is None
        or risk_policy.concentration.correlation is None
        or risk_policy.concentration.correlation.timeframe != Timeframe.M1
    ):
        raise BacktestGovernanceError(
            "Explicit causal governed risk with M1 correlation is required."
        )
    if not strategies or any(
        type(row.request_quantity) is not int
        or row.request_quantity <= 0
        or type(row.stop_distance_ticks) is not int
        or row.stop_distance_ticks <= 0
        or isinstance(row.strategy, (IntradayStrategy, DeliveryStrategy))
        for row in strategies
    ):
        raise BacktestGovernanceError("Governed warehouse requires signal-only strategy bindings.")
    if durability is not None and (
        loss_journal_path is not None or any(row.proposer is not None for row in strategies)
    ):
        raise BacktestGovernanceError(
            "Durable warehouse requires built-in intent routing and a private loss projection."
        )
    commands = {command.at_utc: command for command in emergency_commands}
    if len(commands) != len(emergency_commands) or any(
        policy.governed_intraday is None
        or not config.start_time_utc < at <= config.end_time_utc
        or command.operator_id not in risk_policy.loss.operator_ids
        for at, command in commands.items()
    ):
        raise BacktestGovernanceError("Invalid, duplicate or unauthorized emergency command.")
    budgets = {row.strategy_id: row for row in risk_policy.allocation.strategies}
    bindings = sorted(strategies, key=lambda row: row.strategy.strategy_id)
    names = {row.strategy.strategy_id for row in bindings}
    if (
        len(names) != len(bindings)
        or config.strategy_id not in names
        or not names <= budgets.keys()
        or (
            any(budgets[name].product_type == ProductType.INTRADAY for name in names)
            and policy.governed_intraday is None
        )
    ):
        raise BacktestConfigError("Strategy bindings must have unique configured product budgets.")

    dataset, _, paths = validate_replay_dataset_and_files(
        warehouse, config, calendar=reference_repository.load_calendar()
    )
    manifests = verify_warehouse(warehouse, dataset)
    grace = risk_policy.loss.closing_grace_seconds
    reference = load_reference_window(
        config,
        dataset=dataset,
        repository=reference_repository,
        registry=registry,
        settlement=settlement_calendar,
        actions=corporate_action_coverage,
        grace=grace,
    )
    logical_sha = logical_dataset_digest(
        warehouse,
        dataset,
        manifests,
        reference_sha256=reference.snapshot.content_fingerprint_sha256,
        memory_limit_mb=config.duckdb_memory_limit_mb,
    )
    fees = FeeScheduleRegistry(config.fee_schedules)
    try:
        for session in reference.sessions:
            fees.resolve_for_date(session.trading_date)
    except FeeScheduleError as exc:
        raise BacktestGovernanceError(f"Missing synthetic fee coverage: {exc}") from exc
    universe = resolve_universe(
        config,
        instruments=config.instrument_ids,
        snapshot_id=dataset.reference_snapshot_id,
        repository=reference_repository,
        synthetic=True,
    )
    if any(
        row.instrument_id not in config.instrument_ids
        or row.reference_sha256 != reference.snapshot.content_fingerprint_sha256
        for row in sectors
    ):
        raise BacktestGovernanceError(
            "Sector evidence disagrees with the synthetic reference seal."
        )

    source = resolve_source_identity()
    calendar = reference.calendar
    expected_minutes = len(config.instrument_ids) * sum(
        len(calendar.expected_buckets(entry.trading_date, Timeframe.M1))
        for entry in reference.sessions
    )
    quality, _ = _resolve_quality_report_ref(warehouse, config, dataset_ref=dataset)
    limitations = ["synthetic_execution_only"]
    logical_quality_sha = None
    if quality is None:
        limitations.append("quality_report_unavailable")
    else:
        report, _ = QualityReportStore(warehouse.config.warehouse_root).load_report(
            dataset_id=config.dataset_id,
            dataset_version=config.dataset_version,
            revision=quality.revision,
        )
        if (
            report.dataset_snapshot_digest != dataset.snapshot_digest
            or report.reference_snapshot_id != dataset.reference_snapshot_id
        ):
            raise BacktestGovernanceError(
                "Quality evidence does not match the sealed dataset and reference."
            )
        logical_quality_sha = digest(
            report.model_dump(
                mode="json",
                exclude={
                    "dataset_snapshot_digest",
                    "report_id",
                    "created_at_utc",
                    "quarantine_evidence_ids",
                    "ingestion_evidence",
                    "ingestion_evidence_sha256",
                },
            )
        )
        limitations.extend(
            reason for item in report.readiness_assessments for reason in item.blocking_reasons
        )

    references = {}
    for name in config.instrument_ids:
        instrument = registry.get(name)
        references[name] = InstrumentEvidence(
            instrument=instrument,
            reference_id=reference.snapshot.snapshot_id,
            available_at_utc=config.start_time_utc,
        )

    features = None
    if config.features is not None:
        if any(
            spec.adjustment_status != dataset.adjustment_status
            or spec.timeframe not in config.timeframes
            or (spec.alignment is not None and spec.alignment.timeframe not in config.timeframes)
            for spec in config.features.specs
        ):
            raise BacktestConfigError("Feature input scope disagrees with warehouse replay.")
        features = FeatureEngine(
            config=config.features,
            calendar=calendar,
            source=FeatureSource(
                dataset_id=dataset.dataset_id,
                dataset_version=dataset.dataset_version,
                snapshot_digest=logical_sha,
                provider=dataset.source,
                adjustment_status=dataset.adjustment_status,
                input_policy_digest=config.config_digest(),
                implementation_digest=source.combined_source_digest,
                instrument_ids=config.instrument_ids,
                start_time_utc=config.start_time_utc,
                end_time_utc=config.end_time_utc,
            ),
        )
    observations = WarehouseObservations(logical_sha, sectors, calendar)
    counters = ReplayCounters()
    clock = SimulationClock(execution_timing=config.simulation_policy.execution_timing)
    intents: list[WarehouseIntentEvidence] = []
    signals_hash = sha256()
    applied_emergencies: set[datetime] = set()
    intent_keys: set[str] = set()

    with (
        (
            warehouse_execution_lease(durability.path) if durability is not None else nullcontext()
        ) as verify_lease,
        ExitStack() as resources,
        TemporaryDirectory(prefix="qe-governed-warehouse-") as tmp,
        closing(
            PortfolioAccountant(
                policy=accountant_policy,
                cost_engine=TransactionCostEngine(
                    registry=FeeScheduleRegistry(config.fee_schedules)
                ),
                sizing_policy=config.sizing_policy,
                opened_at_utc=config.start_time_utc,
                settlement_calendar=settlement_calendar,
            )
        ) as account,
    ):
        contexts = {}
        opening_registry = strategy_configuration_registry(
            registry, instruments=config.instrument_ids, at=config.start_time_utc
        )
        for binding in bindings:
            strategy = binding.strategy
            if not set(strategy.required_timeframes) <= set(config.timeframes):
                raise BacktestConfigError(
                    "Strategy timeframes must be included in warehouse replay."
                )
            strategy.validate_configuration(registry=opening_registry)
            strategy.initialize(
                tracked_instruments=config.instrument_ids, warmup_bars=config.warmup_bars
            )
            contexts[strategy.strategy_id] = TimeBoundedStrategyContext(
                strategy_id=strategy.strategy_id,
                tracked_instruments=config.instrument_ids,
                max_history_window=config.max_history_window,
                registry=registry,
                point_in_time_metadata=True,
            )

        monitor = LossMonitor.initialize(
            loss_journal_path or Path(tmp) / "loss.sqlite",
            risk_policy,
            account.latest_equity_snapshot,
            at=config.start_time_utc,
            calendar=calendar,
        )
        sim = OhlcExecutionSimulator(
            policy=policy,
            accountant=account,
            loss_monitor=monitor,
            governed_policy=risk_policy,
            record_entry_revalidation=True,
            _commit_fault_hook=_commit_fault_hook,
        )

        recovery = None
        if durability is not None:
            if verify_lease is None:
                raise BacktestGovernanceError(
                    "Durable warehouse execution requires a journal lease."
                )
            evidence = ExecutionEvidence(sim, account, monitor)
            operational = (
                None
                if durability.operational is None
                else OperationalCollector(
                    durability.operational, evidence, calendar, registry, config.instrument_ids
                )
            )
            recovery = WarehouseExecutionRecovery(
                durability,
                {
                    "dataset": dataset.model_dump(mode="json"),
                    "manifest_checksums": [row.sha256_checksum for row in manifests],
                    "logical_dataset": logical_sha,
                    "configuration": config.config_digest(),
                    "risk": risk_policy.model_dump(mode="json"),
                    "source": source.model_dump(mode="json"),
                    "reference": reference.snapshot.content_fingerprint_sha256,
                    "calendar": [row.model_dump(mode="json") for row in reference.days],
                    "universe": universe.model_dump(mode="json"),
                    "quality": None if quality is None else quality.model_dump(mode="json"),
                    "instruments": [
                        references[name].model_dump(mode="json") for name in config.instrument_ids
                    ],
                    "corporate_action_coverage": corporate_action_coverage.model_dump(mode="json"),
                    "settlement": settlement_calendar.identity_payload(),
                    "sectors": sorted(digest(row.model_dump(mode="json")) for row in sectors),
                    "strategies": [
                        (
                            durable_strategy_identity(row.strategy),
                            row.request_quantity,
                            row.stop_distance_ticks,
                        )
                        for row in bindings
                    ],
                    "emergencies": [
                        commands[at].model_dump(mode="json") for at in sorted(commands)
                    ],
                },
                evidence,
                config.start_time_utc,
                verify_lease=verify_lease,
                operational=operational,
                fault_hook=_journal_fault_hook,
            )
            resources.callback(recovery.close)

        decision_feature_sha: str | None = None
        decision_intent_offset = 0

        def before_decision(batch: ObservationBatch) -> None:
            nonlocal decision_feature_sha, decision_intent_offset
            if recovery is not None:
                decision_feature_sha = None
                decision_intent_offset = len(intents)
                recovery.before_decision(batch)

        def commit_decision(decisions: tuple[RiskDecision, ...]) -> None:
            if recovery is not None:
                recovery.commit_decision(
                    decisions,
                    {
                        "feature_sha256": decision_feature_sha,
                        "signals_sha256": signals_hash.hexdigest(),
                        "intents": [
                            row.model_dump(mode="json") for row in intents[decision_intent_offset:]
                        ],
                        "strategy_states": [
                            row.strategy.state().model_dump(mode="json") for row in bindings
                        ],
                    },
                )

        def observe(batch: ObservationBatch) -> tuple[TradeProposal, ...]:
            nonlocal decision_feature_sha
            at = batch.decision_time_utc
            if recovery is not None and _journal_fault_hook is not None:
                _journal_fault_hook("before_strategy", at)
            command = commands.get(at)
            if command is not None:
                if batch.is_warmup:
                    raise BacktestGovernanceError(
                        "Emergency orders are unavailable during warm-up."
                    )
                sim.coordinate_emergency_liquidation(
                    at=at,
                    operator_id=command.operator_id,
                    detail=command.detail,
                    registry=registry,
                    scope=command.scope,
                )
                applied_emergencies.add(at)
            state = monitor.state()
            equity = account.value_portfolio(
                as_of_utc=at, record=state.valuation_valid and state.evaluated_at_utc == at
            )
            if not batch.observations:
                return ()
            for bar in batch.observations:
                if sim.accepts_governed_valuation_mark(bar, calendar, registry, at=at):
                    observations.mark(bar)
            view = None if features is None else features.advance_view(batch)
            if recovery is not None and view is not None:
                decision_feature_sha = digest(
                    {
                        "values": [
                            _FEATURE_VALUE.dump_python(value, mode="json") for value in view.values
                        ],
                        "regimes": [
                            _REGIME_OBSERVATION.dump_python(row, mode="json")
                            for row in view.regimes
                        ],
                    }
                )
            proposals = []
            exits = []
            for binding in bindings:
                strategy = binding.strategy
                owner = strategy.strategy_id
                product = budgets[owner].product_type
                context = contexts[owner]
                ledger = account.position_ledger
                held = {
                    name: ledger.quantity_for_owner(name, owner) for name in config.instrument_ids
                }
                reserved = {
                    name: ledger.reserved_for_owner(name, owner) for name in config.instrument_ids
                }
                context.begin_tick(
                    decision_time_utc=at,
                    earliest_executable_time_utc=batch.earliest_executable_time_utc,
                    is_warmup=batch.is_warmup,
                    observations=batch.observations,
                    feature_view=view,
                    portfolio_snapshot=PortfolioView(
                        as_of_utc=at,
                        cash_balance=equity.cash_balance,
                        reserved_cash=equity.reserved_cash,
                        unsettled_cash=equity.unsettled_cash,
                        available_cash=equity.available_cash,
                        total_equity=equity.total_equity,
                        holdings=MappingProxyType(held),
                        reserved_sell_quantities=MappingProxyType(reserved),
                    ),
                )
                if batch.is_warmup:
                    strategy.on_warmup_observation(batch, context)
                    continue
                signals = strategy.on_market_observation(batch, context)
                by_id = {signal.signal_id: signal for signal in signals}
                if len(by_id) != len(signals):
                    raise BacktestConfigError("Duplicate signal identity in governed batch.")
                for signal in signals:
                    _validate_emitted_signal(
                        signal,
                        decision_time_utc=at,
                        earliest_executable_time_utc=batch.earliest_executable_time_utc,
                        registry=registry,
                        tracked_instruments=config.instrument_ids,
                    )
                    if signal.strategy_id != owner:
                        raise BacktestGovernanceError(
                            "Strategy attempted to emit a different owner's signal."
                        )
                    signals_hash.update(canonical_bytes(signal.model_dump(mode="json")))
                candidates = (
                    _build_signal_intents(
                        signals,
                        product=product,
                        quantity=binding.request_quantity,
                        holdings=held,
                        marks=observations,
                    )
                    if binding.proposer is None
                    else binding.proposer.propose_intents(
                        signals=signals,
                        batch=batch,
                        visible_fills=(),
                        positions=MappingProxyType(held),
                    )
                )
                for intent in candidates:
                    _validate_route(intent, by_id, product, owner, at)
                    if intent.idempotency_key in intent_keys:
                        raise BacktestGovernanceError("Duplicate governed intent idempotency key.")
                    intent_keys.add(intent.idempotency_key)
                    leg = intent.legs[0]
                    quote = observations.marks.get(leg.instrument_id)
                    stop = None
                    if leg.side == OrderSide.BUY and quote is not None:
                        spec = registry.get(leg.instrument_id).specification_on(
                            at.astimezone(IST).date(),
                            known_as_of_utc=at,
                        )
                        distance = binding.stop_distance_ticks * spec.tick_size
                        candidate_stop = (
                            min(quote.close_decimal(), leg.limit_price or quote.close_decimal())
                            - distance
                        )
                        if candidate_stop > 0:
                            stop = candidate_stop
                    proposal = TradeProposal(
                        intent=intent,
                        account_id=account.policy.portfolio_id,
                        protective_stop=stop,
                    )
                    if leg.side == OrderSide.SELL:
                        exits.append(proposal)
                    else:
                        intents.append(WarehouseIntentEvidence(proposal=proposal))
                        proposals.append(proposal)
            for proposal in exits:
                try:
                    stop_order = sim.replace_governed_stop(
                        proposal.intent, registry=registry, at=at
                    )
                    if stop_order.status == OrderStatus.REJECTED:
                        raise OrderExecutionError("Owner exit rejected.")
                except OrderExecutionError as exc:
                    intents.append(
                        WarehouseIntentEvidence(
                            proposal=proposal,
                            exit_outcome="owner_exit_rejected",
                            exit_rejection_reason=str(exc),
                        )
                    )
                else:
                    intents.append(
                        WarehouseIntentEvidence(
                            proposal=proposal, exit_outcome="owner_exit_scheduled"
                        )
                    )
            return tuple(proposals)

        def warmup(batch: ObservationBatch) -> None:
            observe(batch)

        raw = iter_chronological_batches(
            file_paths=paths,
            config=config,
            calendar=calendar,
            counters=counters,
            point_in_time_sessions=True,
        )
        batches = _bound_batches(
            raw,
            (
                cutoff
                for cutoff, _ in groupby(
                    merge(
                        session_cutoffs(reference.sessions, config, grace),
                        sorted(commands),
                    )
                )
            ),
            config,
            clock,
            observations,
            counters,
        )
        try:
            replay = run_governed_replay(
                sim,
                calendar=calendar,
                registry=registry,
                instruments=references,
                loss_monitor=monitor,
                batches=batches,
                propose=observe,
                observe_warmup=warmup,
                concentration=observations.concentration,
                before_decision=None if recovery is None else before_decision,
                on_decision=None if recovery is None else commit_decision,
                before_finish=None if recovery is None else recovery.before_finish,
                allow_entry_matching=None
                if recovery is None or durability is None or durability.operational is None
                else recovery.allow_entry_matching,
                allow_entry_admission=None
                if recovery is None or durability is None or durability.operational is None
                else recovery.allow_entry_admission,
            )
        finally:
            batches.close()
        clock_state = clock.snapshot()
        terminal_at = clock.current_decision_time_utc
        if terminal_at is None:
            raise BacktestDataError("Replay yielded no governed observation cutoff.")
        accounting = account.build_report(final_as_of_utc=terminal_at)
        account.verify_reconciliation()
        status = _terminal_status(replay, accounting)
        drawdown = _drawdown(account, terminal_at if status != "completed" else None)
        if manifests != verify_warehouse(warehouse, dataset):
            raise BacktestDataError("Warehouse manifest changed during governed replay.")
        reference_repository.verify_constituent_snapshot(reference.snapshot.snapshot_id)
        if observations.eligible_minutes < expected_minutes:
            limitations.append("missing_or_ineligible_minute_coverage")
        fee_digests = tuple(schedule.schedule_digest() for schedule in config.fee_schedules)
        settlement_sha = digest(settlement_calendar.identity_payload())
        action_sha = digest(corporate_action_coverage.model_dump(mode="json"))
        accounting_sha = accounting_digest(
            accounting,
            accountant_policy.policy_digest(),
            None if config.sizing_policy is None else config.sizing_policy.policy_digest(),
            fee_digests,
            {
                "synthetic_settlement_sha256": settlement_sha,
                "synthetic_action_coverage_sha256": action_sha,
            },
        )

        result = GovernedWarehouseResult(
            schema_version="1.1.0",
            status=status,
            dataset=dataset,
            manifest_checksums=tuple(row.sha256_checksum for row in manifests),
            logical_dataset_sha256=logical_sha,
            logical_quality_sha256=logical_quality_sha,
            config_sha256=config.config_digest(),
            quality_report=quality,
            reference_sha256=reference.snapshot.content_fingerprint_sha256,
            calendar_sha256=digest([entry.model_dump(mode="json") for entry in reference.days]),
            universe=universe,
            instrument_registry_sha256=digest(
                [references[name].model_dump(mode="json") for name in config.instrument_ids]
            ),
            sector_evidence_sha256=digest(
                sorted(digest(row.model_dump(mode="json")) for row in sectors)
            ),
            source_identity=source,
            strategy_bindings_sha256=digest(
                [
                    (
                        row.strategy.strategy_id,
                        row.strategy.config_digest,
                        row.request_quantity,
                        row.stop_distance_ticks,
                        None
                        if row.proposer is None
                        else (
                            type(row.proposer).__module__,
                            type(row.proposer).__qualname__,
                        ),
                    )
                    for row in bindings
                ]
            ),
            clock=clock_state,
            coverage=WarehouseCoverage(
                instruments=len(config.instrument_ids),
                sessions=len(reference.sessions),
                expected_minutes=expected_minutes,
                eligible_valuation_minutes=observations.eligible_minutes,
                observations_read=counters.observations_read,
                observations_dispatched=counters.observations_dispatched,
                outside_session=counters.observations_filtered_session
                + counters.observations_filtered_post_close,
                non_executable=observations.non_executable,
                late_or_duplicate=observations.late_or_duplicate,
                reported_gaps=counters.gaps_detected_count,
                quality_limitations=tuple(sorted(set(limitations))),
            ),
            features=None if features is None else features.manifest,
            strategy_states=tuple(row.strategy.finalize() for row in bindings),
            signals_sha256=signals_hash.hexdigest(),
            emergency_commands=tuple(commands[at] for at in sorted(commands)),
            unapplied_emergency_cutoffs=tuple(sorted(commands.keys() - applied_emergencies)),
            intents=tuple(intents),
            replay=replay,
            accounting=accounting,
            accounting_policy_sha256=accountant_policy.policy_digest(),
            sizing_policy_sha256=None
            if config.sizing_policy is None
            else config.sizing_policy.policy_digest(),
            fee_schedule_sha256=fee_digests,
            settlement_sha256=settlement_sha,
            corporate_action_coverage_sha256=action_sha,
            drawdown=drawdown,
            replay_sha256=replay.replay_sha256,
            execution_sha256=execution_digest(replay.execution, replay.execution_policy_sha256),
            accounting_sha256=accounting_sha,
        )
        if recovery is not None:
            recovery.complete(result.result_sha256, result.physical_provenance_sha256)
        return result


def _drawdown(
    account: PortfolioAccountant, excluded_terminal_at: datetime | None
) -> DrawdownMetrics | None:
    accumulator = None
    for mark in account.iter_complete_equity_history():
        if (
            mark.snapshot_time_utc == excluded_terminal_at
            or not mark.valuation_complete
            or mark.stale_instrument_ids
            or mark.total_equity is None
        ):
            continue
        if accumulator is None:
            if mark.total_equity <= 0:
                return None
            accumulator = Drawdowns(mark.snapshot_time_utc, mark.total_equity, session_steps=False)
        else:
            accumulator.update(mark.snapshot_time_utc, mark.total_equity)
    return None if accumulator is None else accumulator.report()
