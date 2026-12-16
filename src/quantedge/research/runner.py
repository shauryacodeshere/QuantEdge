"""Sequential experiment replay using the existing run and analytics stores."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from pydantic import BaseModel, ValidationError

from quantedge.analytics import BenchmarkInput, PerformanceReport, ReportStore, evaluate
from quantedge.backtesting import BacktestRunStore, resolve_source_identity, run_backtest_replay
from quantedge.backtesting.contracts import CorporateActionCoverage
from quantedge.backtesting.fingerprints import canonical_bytes, digest, verify_run_fingerprints
from quantedge.market_data import IST, ExchangeCalendar, InstrumentRegistry
from quantedge.portfolio import SettlementCalendar
from quantedge.reference_data import CorporateActionLedger, ReferenceDataRepository
from quantedge.research.contracts import ExperimentSpec, ResultReference, TrialConfig, TrialStatus
from quantedge.research.objectives import score
from quantedge.research.registry import ExperimentRegistry
from quantedge.research.search import SearchEnd as SearchEnd
from quantedge.research.search import plan
from quantedge.storage import HistoricalWarehouse
from quantedge.strategies import Strategy


@dataclass(frozen=True)
class ReplayInputs:
    warehouse: HistoricalWarehouse
    registry: InstrumentRegistry
    calendar: ExchangeCalendar
    settlement: SettlementCalendar | None = None
    actions: CorporateActionLedger | None = None
    action_coverage: CorporateActionCoverage | None = None
    reference_repository: ReferenceDataRepository | None = None
    benchmark: BenchmarkInput | None = None

    def fingerprint(self, spec: ExperimentSpec) -> str:
        start = spec.replay.start_time_utc.astimezone(IST).date() - timedelta(days=1)
        end = spec.replay.end_time_utc.astimezone(IST).date()
        return digest(
            {
                "instruments": self.registry.to_canonical_json(),
                "calendar": [
                    row.model_dump(mode="json")
                    for i in range((end - start).days + 1)
                    for row in self.calendar.revisions_for(start + timedelta(days=i))
                ],
                "settlement": self.settlement.identity_payload() if self.settlement else None,
                "actions": [row.model_dump(mode="json") for row in self.actions.latest_records()]
                if self.actions
                else None,
                "action_coverage": self.action_coverage.model_dump(mode="json")
                if self.action_coverage
                else None,
            }
        )


@dataclass(frozen=True)
class Outcome:
    trial_id: str
    status: TrialStatus
    result: ResultReference | None
    objectives: tuple[Decimal, ...] | None


def _verified_result(
    root: Path,
    spec: ExperimentSpec,
    run_id: str,
    benchmark: BenchmarkInput | None,
    expected: ResultReference | None = None,
    *,
    strategy_digest: str | None = None,
) -> tuple[ResultReference, PerformanceReport]:
    spec.replay.require_supported_execution(execution_requested=True)
    run = BacktestRunStore(root).load_run(run_id)
    run.config.require_supported_execution(execution_requested=True)
    manifest = run.manifest
    if (
        not verify_run_fingerprints(run)
        or manifest.dataset_ref.snapshot_digest != spec.dataset_sha256
        or manifest.reference_snapshot_id != spec.reference_snapshot_id
        or manifest.backtest_config_digest != spec.replay.config_digest()
        or manifest.source_identity != spec.implementation
        or (strategy_digest is not None and manifest.strategy_config_digest != strategy_digest)
        or run.execution_fingerprint_sha256 is None
        or run.accounting_fingerprint_sha256 is None
    ):
        raise ValueError("Replay artifact differs from the pinned experiment.")
    # Evaluation checks the complete persisted equity history and reconciliation.
    report = evaluate(root, run_id, spec.analytics, benchmark)
    store = ReportStore(root)
    report_id = expected.report_id if expected else store.save(report)
    if store.load(report_id) != report:
        raise ValueError("Analytics artifact differs from verified evaluation.")
    reference = ResultReference(
        run_id=run_id,
        report_id=report_id,
        result_sha256=run.identity.result_fingerprint_sha256,
        execution_sha256=run.execution_fingerprint_sha256,
        accounting_sha256=run.accounting_fingerprint_sha256,
        analytics_sha256=report.identity.logical_sha256,
        exploratory=True,
    )
    if expected is not None and reference != expected:
        raise ValueError("Stored result reference differs from verified artifacts.")
    return reference, report


def execute[ConfigT: BaseModel](
    registry: ExperimentRegistry,
    spec: ExperimentSpec,
    inputs: ReplayInputs,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
) -> Iterator[Outcome | SearchEnd]:
    """Yield one outcome at a time. Close the iterator when stopping before exhaustion."""
    spec.replay.require_supported_execution(execution_requested=True)
    base_payload = base.model_dump(mode="json")
    if (
        digest(base_payload) != spec.base_parameters_sha256
        or inputs.fingerprint(spec) != spec.replay_inputs_sha256
        or resolve_source_identity() != spec.implementation
        or (digest(inputs.benchmark.model_dump(mode="json")) if inputs.benchmark else None)
        != spec.benchmark_sha256
    ):
        raise ValueError("Resolved inputs differ from the experiment specification.")
    snapshot = inputs.warehouse.catalog.get_dataset_snapshot(
        spec.replay.dataset_id, spec.replay.dataset_version
    )
    if snapshot is None or snapshot.snapshot_digest != spec.dataset_sha256:
        raise ValueError("Pinned dataset snapshot digest mismatch.")
    if spec.reference_snapshot_id is not None:
        if inputs.reference_repository is None:
            raise ValueError("Pinned reference evidence requires its repository.")
        reference_snapshot, _ = inputs.reference_repository.verify_constituent_snapshot(
            spec.reference_snapshot_id
        )
        if reference_snapshot.content_fingerprint_sha256 != spec.reference_sha256:
            raise ValueError("Reference snapshot digest mismatch.")
    expected_types = {"integer": int, "boolean": bool, "decimal": Decimal, "categorical": str}
    for axis in spec.space.axes:
        if (
            axis.name not in type(base).model_fields
            or not isinstance(getattr(base, axis.name), expected_types[axis.kind])
            or (axis.kind == "integer" and type(getattr(base, axis.name)) is not int)
        ):
            raise ValueError(
                f"Unsupported parameter axis {axis.name!r} for strategy configuration."
            )
    root = inputs.warehouse.config.warehouse_root
    with registry.session(spec, canonical_bytes(base_payload).decode()):
        for trial in plan(spec):
            if isinstance(trial, SearchEnd):
                break
            registry.enqueue(trial)
            attempt = registry.claim(trial, spec.budget.max_attempts)
            if attempt is None:
                row = registry.get(trial.trial_id)
                if row is None:
                    raise RuntimeError("Missing registered trial.")
                status = TrialStatus(row["status"])
                reference, point = None, None
                if status == TrialStatus.COMPLETED:
                    reference, report = _verified_result(
                        root,
                        spec,
                        ResultReference.model_validate_json(row["result"]).run_id,
                        inputs.benchmark,
                        ResultReference.model_validate_json(row["result"]),
                    )
                    point = score(spec, report)
                yield Outcome(trial.trial_id, status, reference, point)
            else:
                yield _attempt(registry, spec, inputs, base, factory, trial, attempt)
    if isinstance(trial, SearchEnd):
        yield trial


def _attempt[ConfigT: BaseModel](
    registry: ExperimentRegistry,
    spec: ExperimentSpec,
    inputs: ReplayInputs,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
    trial: TrialConfig,
    attempt: int,
) -> Outcome:
    status = TrialStatus.FAILED
    reason = None
    reference = None
    point = None
    try:
        raw = {
            **base.model_dump(),
            **{
                name: Decimal(str(value)) if kind == "decimal" else value
                for name, kind, value in trial.parameters
            },
        }
        try:
            resolved = type(base).model_validate(raw)
        except ValidationError:
            reason = "strategy_configuration_rejected"
        else:
            registry.resolve_parameters(trial.trial_id, attempt, resolved.model_dump_json())
            strategy = factory(resolved)
            registered = registry.get(trial.trial_id)
            if registered is None:
                raise RuntimeError("Missing registered trial.")
            run_id = registered["replay_run_id"]
            if run_id is None:
                run = run_backtest_replay(
                    warehouse=inputs.warehouse,
                    config=spec.replay,
                    strategy=strategy,
                    registry=inputs.registry,
                    calendar=inputs.calendar,
                    settlement_calendar=inputs.settlement,
                    corporate_action_ledger=inputs.actions,
                    corporate_action_coverage=inputs.action_coverage,
                    reference_repository=inputs.reference_repository,
                    persist_run=True,
                )
                run_id = run.identity.run_id
                registry.save_replay(trial.trial_id, attempt, run_id)
            reference, report = _verified_result(
                inputs.warehouse.config.warehouse_root,
                spec,
                run_id,
                inputs.benchmark,
                strategy_digest=strategy.config_digest,
            )
            point = score(spec, report)
            status = TrialStatus.COMPLETED
            reason = "objective_or_constraint_rejected" if point is None else None
    except BaseException as exc:
        if not isinstance(exc, Exception):
            registry._finish(
                trial.trial_id, attempt, TrialStatus.INTERRUPTED, reason=type(exc).__name__
            )
            raise
        # Exception text may include protected paths or input values.
        reason = type(exc).__name__
        reference = None
    registry._finish(trial.trial_id, attempt, status, result=reference, reason=reason)
    return Outcome(trial.trial_id, status, reference, point)
