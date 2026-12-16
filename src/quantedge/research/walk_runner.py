"""Sequential walk-forward orchestration through the existing trial runner."""

from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from sqlite3 import Row

from pydantic import BaseModel

from quantedge.analytics import PerformanceReport
from quantedge.analytics.contracts import MetricResult
from quantedge.backtesting import (
    BacktestConfig,
    BacktestReplayResult,
    BacktestRunStore,
    resolve_source_identity,
)
from quantedge.backtesting.fingerprints import canonical_bytes, digest
from quantedge.backtesting.orders import TERMINAL_ORDER_STATUSES
from quantedge.core import QuantEdgeError
from quantedge.market_data import IST, ExchangeCalendar
from quantedge.research.contracts import (
    Axis,
    Budget,
    ExperimentSpec,
    ResultReference,
    SearchSpace,
    TrialConfig,
)
from quantedge.research.objectives import pareto_front, score
from quantedge.research.runner import Outcome, ReplayInputs, _verified_result, execute
from quantedge.research.search import trials
from quantedge.research.walk_forward import (
    Fold,
    FoldStatus,
    Selection,
    WalkForwardSpec,
    Window,
    calendar_evidence,
    plan_folds,
)
from quantedge.research.walk_registry import WalkRegistry
from quantedge.strategies import Strategy


def _phase_spec(
    spec: WalkForwardSpec,
    fold: Fold,
    inputs: ReplayInputs,
    *,
    selection: Selection | None = None,
    selected_axis: SearchSpace | None = None,
) -> ExperimentSpec:
    template = spec.experiment
    window = fold.train if selection is None else fold.test
    if window is None:
        raise ValueError("Incomplete folds have no test replay.")
    warmup = fold.warmup if selection else None
    replay = BacktestConfig.model_validate(
        {
            **template.replay.model_dump(),
            "start_time_utc": (warmup or window).start,
            "end_time_utc": window.end,
            "warmup_until_utc": window.start if warmup else None,
        }
    )
    values = {
        **template.model_dump(),
        "name": f"walk:{fold.fold_id}:{'test' if selection else 'train'}",
        "replay": replay,
    }
    if selection is not None:
        values.update(
            space=selected_axis,
            constraints=(),
            algorithm="grid",
            base_parameters_sha256=selection.parameters_sha256,
            budget=Budget(max_trials=1, max_attempts=template.budget.max_attempts),
        )
    phase = ExperimentSpec.model_validate(values)
    return phase.model_copy(update={"replay_inputs_sha256": inputs.fingerprint(phase)})


def choose(candidates: Iterable[tuple[str, tuple[Decimal, ...], bytes]]) -> str | None:
    """Choose from the Pareto front by objective priority, then canonical parameters."""
    rows = {key: (point, params) for key, point, params in candidates}
    front = pareto_front((key, point) for key, (point, _) in rows.items())
    if not front:
        return None
    return min(front, key=lambda key: (tuple(x.copy_negate() for x in rows[key][0]), rows[key][1]))


class FoldBoundaryError(ValueError):
    """Required causal valuation or order boundary evidence is missing."""


def _slice_run(
    store: BacktestRunStore, ref: ResultReference, window: Window
) -> BacktestReplayResult:
    run = store.load_run(ref.run_id)
    closing_rows = run.closing_valuations or ()
    bounds = run.session_bounds or ()
    acct = run.accounting_report
    execution = run.execution_report
    if (
        not bounds
        or bounds[0][0] != window.start
        or bounds[-1][1] != window.end
        or tuple(end for _, end in bounds) != tuple(row.session_close_utc for row in closing_rows)
        or tuple(start.astimezone(IST).date() for start, _ in bounds) != window.sessions
        or not acct
        or not execution
        or acct.final_equity_snapshot.snapshot_time_utc != window.end
        or any(
            not window.start <= fill.bar_open_time_utc <= fill.fill_time_utc <= window.end
            or (fill.recognized_at_utc or fill.fill_time_utc) > window.end
            for fill in execution.fills
        )
    ):
        raise FoldBoundaryError(
            "Slice lacks verified causal close coverage or violates the trade window."
        )
    return run


def _selection_sha(fold: Fold, selection: Selection) -> str:
    return digest({"fold": fold.fold_id, "selection": selection.model_dump(mode="json")})


def _training_selected[ConfigT: BaseModel](
    registry: WalkRegistry,
    phase: ExperimentSpec,
    window: Window,
    inputs: ReplayInputs,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
) -> tuple[Selection | None, int, bool]:
    root = inputs.warehouse.config.warehouse_root
    store = BacktestRunStore(root)
    candidates: dict[str, tuple[Outcome, str, bytes]] = {}
    count = 0
    complete = False
    for outcome in execute(registry, phase, inputs, base, factory):
        if not isinstance(outcome, Outcome):
            continue
        count += 1
        if outcome.result is None:
            continue
        try:
            _slice_run(store, outcome.result, window)
        except FoldBoundaryError:
            continue
        complete = True
        if outcome.objectives is not None:
            row = registry.get(outcome.trial_id)
            if row is None or row["resolved_parameters"] is None:
                raise ValueError("Missing resolved parameters.")
            key = canonical_bytes(TrialConfig.model_validate_json(row["config"]).parameters)
            candidates[outcome.trial_id] = (outcome, row["resolved_parameters"], key)
    winner = choose(
        (key, row.objectives, parameter_key)
        for key, (row, _, parameter_key) in candidates.items()
        if row.objectives is not None
    )
    if winner is None:
        return None, count, complete
    chosen, params, _ = candidates[winner]
    if chosen.result is None:
        raise ValueError("Selected trial is missing its result.")
    base_digest = digest(type(base).model_validate_json(params).model_dump(mode="json"))
    return (
        Selection(
            training_experiment_id=phase.experiment_id,
            training_trial_id=winner,
            training_result=chosen.result,
            parameters_json=params,
            parameters_sha256=base_digest,
        ),
        count,
        complete,
    )


def _verify_selection[ConfigT: BaseModel](
    registry: WalkRegistry,
    row: Row,
    fold: Fold,
    training: ExperimentSpec,
    root: Path,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
) -> tuple[Selection, ConfigT, SearchSpace, PerformanceReport]:
    selected = Selection.model_validate_json(row["selection"])
    parsed = type(base).model_validate_json(selected.parameters_json)
    if (
        selected.training_experiment_id != training.experiment_id
        or row["selection_sha256"] != _selection_sha(fold, selected)
        or selected.parameters_sha256 != digest(parsed.model_dump(mode="json"))
    ):
        raise ValueError("Fold selection does not match frozen provenance.")
    trial_row = registry.get(selected.training_trial_id)
    if (
        trial_row is None
        or trial_row["experiment_id"] != training.experiment_id
        or trial_row["resolved_parameters"] != selected.parameters_json
        or ResultReference.model_validate_json(trial_row["result"]) != selected.training_result
    ):
        raise ValueError("Selected trial does not match recorded training evidence.")
    reference = selected.training_result
    _, report = _verified_result(
        root,
        training,
        reference.run_id,
        None,
        reference,
        strategy_digest=factory(parsed).config_digest,
    )
    _slice_run(BacktestRunStore(root), reference, fold.train)
    if score(training, report) is None:
        raise ValueError("Frozen selection fails the pinned training criteria.")
    trial = next(
        (trial for trial in trials(training) if trial.trial_id == selected.training_trial_id), None
    )
    if trial is None:
        raise ValueError("Selected trial is outside the pinned search.")
    axes = SearchSpace(
        axes=tuple(
            Axis(name=name, kind=kind, values=(value,)) for name, kind, value in trial.parameters
        )
    )
    return selected, parsed, axes, report


def _prepared(spec: WalkForwardSpec, inputs: ReplayInputs) -> tuple[tuple[Fold, ...], ReplayInputs]:
    spec.experiment.replay.require_supported_execution(execution_requested=True)
    template = spec.experiment
    snapshot = inputs.warehouse.catalog.get_dataset_snapshot(
        template.replay.dataset_id, template.replay.dataset_version
    )
    if (
        snapshot is None
        or snapshot.source != "synthetic"
        or snapshot.parent_version is not None
        or snapshot.snapshot_digest != template.dataset_sha256
        or inputs.benchmark is not None
        or inputs.fingerprint(template) != template.replay_inputs_sha256
    ):
        raise ValueError("Walk-forward requires pinned standalone synthetic replay evidence.")
    manifests = inputs.warehouse.catalog.list_manifests(
        dataset_id=template.replay.dataset_id, dataset_version=template.replay.dataset_version
    )
    if (
        not manifests
        or sum(row.row_count for row in manifests) > 100_000
        or any(row.source != "synthetic" for row in manifests)
    ):
        raise ValueError("Walk-forward requires bounded synthetic manifests.")
    coverage = inputs.action_coverage
    replay = template.replay
    if (
        inputs.actions is None
        or inputs.actions.latest_records()
        or coverage is None
        or not coverage.contains_synthetic
        or coverage.covered_from_date > replay.start_time_utc.astimezone(IST).date()
        or coverage.covered_to_date < replay.end_time_utc.astimezone(IST).date()
        or not set(replay.instrument_ids) <= set(coverage.covered_instrument_ids)
    ):
        raise ValueError("Walk-forward requires full synthetic no-corporate-action coverage.")
    universe = replay.universe_selection
    if universe is not None and (
        universe.known_as_of_utc > replay.start_time_utc
        or universe.reference_snapshot_id != template.reference_snapshot_id
    ):
        raise ValueError("Universe selection must be pinned and known at the horizon start.")
    folds = plan_folds(spec, inputs.calendar)
    calendar = ExchangeCalendar.from_entries(
        calendar_evidence(template, inputs.calendar, spec.windows.calendar_known_at)
    )
    return folds, replace(inputs, calendar=calendar)


def run_walk[ConfigT: BaseModel](
    registry: WalkRegistry,
    spec: WalkForwardSpec,
    inputs: ReplayInputs,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
) -> dict[str, object]:
    folds, frozen_inputs = _prepared(spec, inputs)
    if resolve_source_identity() != spec.experiment.implementation:
        raise ValueError("Walk source identity differs from the pinned specification.")
    with registry.walk_session(spec, folds):
        for fold in folds:
            _run_fold(registry, spec, fold, frozen_inputs, base, factory)
        return _inspection(registry, spec, folds, frozen_inputs, base, factory)


def _run_fold[ConfigT: BaseModel](
    registry: WalkRegistry,
    spec: WalkForwardSpec,
    fold: Fold,
    inputs: ReplayInputs,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
) -> None:
    row = registry.row(fold)
    if fold.test is None or row["status"] not in (FoldStatus.PENDING, FoldStatus.INTERRUPTED):
        return
    training = _phase_spec(spec, fold, inputs)
    registry.claim_fold(fold, training.experiment_id)
    root = inputs.warehouse.config.warehouse_root
    try:
        if row["selection"] is None:
            selected, count, any_usable = _training_selected(
                registry, training, fold.train, inputs, base, factory
            )
            if selected is None:
                registry.finish_fold(
                    fold,
                    FoldStatus.INFEASIBLE if any_usable else FoldStatus.FAILED,
                    reason="no_eligible_training_candidate"
                    if any_usable
                    else "no_verified_training_run",
                    candidate_count=count,
                )
                return
            registry.freeze(fold, selected, _selection_sha(fold, selected), count)
        selected, parsed, axes, _ = _verify_selection(
            registry, registry.row(fold), fold, training, root, base, factory
        )
        test = _phase_spec(spec, fold, inputs, selection=selected, selected_axis=axes)
        results = list(execute(registry, test, inputs, parsed, factory))
        outcome = results[0]
        if not isinstance(outcome, Outcome) or outcome.result is None:
            registry.finish_fold(fold, FoldStatus.FAILED, reason="test_trial_failed")
            return
        _slice_run(BacktestRunStore(root), outcome.result, fold.test)
        registry.finish_fold(fold, FoldStatus.COMPLETED, result=outcome.result)
    except (ValueError, QuantEdgeError, KeyError) as exc:
        registry.finish_fold(fold, FoldStatus.FAILED, reason=type(exc).__name__)
    except BaseException:
        registry.finish_fold(fold, FoldStatus.INTERRUPTED, reason="execution_interrupted")
        raise


def compound_paths(paths: Iterable[tuple[Decimal, Iterable[Decimal]]]) -> tuple[Decimal, Decimal]:
    """Chain independent capital-normalized paths and return growth minus one and drawdown."""
    growth = peak = Decimal(1)
    maximum_drawdown = Decimal(0)
    for capital, equity in paths:
        if capital <= 0:
            raise ValueError("A fold requires positive initial capital.")
        scale = growth
        seen = False
        for value in equity:
            if value < 0:
                raise ValueError("A fold requires nonnegative equity.")
            seen = True
            growth = scale * (value / capital)
            peak = max(peak, growth)
            maximum_drawdown = max(maximum_drawdown, (peak - growth) / peak)
        if not seen:
            raise ValueError("Cannot chain an empty equity path.")
    return growth - 1, maximum_drawdown


def _metrics(report: PerformanceReport, run: BacktestReplayResult) -> dict[str, object]:
    acct, execution = run.accounting_report, run.execution_report
    if acct is None or execution is None:
        raise ValueError("Fold lacks accounting and execution evidence.")
    return {
        "net_return": report.returns.total_return,
        "drawdown": report.drawdown.maximum_fraction,
        "risk": report.risk,
        "costs": report.costs.transaction_costs,
        "closed_trades": report.trades.completed,
        "warnings": report.diagnostics.warnings,
        "terminal_positions": {
            pos.instrument_id: pos.quantity for pos in acct.final_positions if pos.quantity
        },
        "terminal_pending_orders": sum(
            order.status not in TERMINAL_ORDER_STATUSES for order in execution.final_orders
        ),
        "terminal_valuation": acct.final_equity_snapshot.snapshot_time_utc,
    }


def inspect_walk[ConfigT: BaseModel](
    registry: WalkRegistry,
    spec: WalkForwardSpec,
    inputs: ReplayInputs,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
) -> dict[str, object]:
    folds, frozen_inputs = _prepared(spec, inputs)
    return _inspection(registry, spec, folds, frozen_inputs, base, factory)


def _inspection[ConfigT: BaseModel](
    registry: WalkRegistry,
    spec: WalkForwardSpec,
    folds: tuple[Fold, ...],
    inputs: ReplayInputs,
    base: ConfigT,
    factory: Callable[[ConfigT], Strategy],
) -> dict[str, object]:
    root = inputs.warehouse.config.warehouse_root
    store = BacktestRunStore(root)
    details: list[dict[str, object]] = []
    completed: list[ResultReference] = []
    costs: list[MetricResult] = []
    trades: list[MetricResult] = []
    counts: Counter[str] = Counter()
    distinct: Counter[str] = Counter()
    for fold in folds:
        row = registry.row(fold)
        counts[row["status"]] += 1
        detail = {
            "fold_id": fold.fold_id,
            "fold": fold,
            "status": row["status"],
            "attempts": row["attempts"],
            "reason": row["reason"],
            "candidate_count": row["candidate_count"],
        }
        if row["selection"] is not None:
            training = _phase_spec(spec, fold, inputs)
            selected, parsed, axes, train_report = _verify_selection(
                registry, row, fold, training, root, base, factory
            )
            distinct[selected.parameters_sha256] += 1
            detail.update(
                selection=selected,
                selection_sha256=row["selection_sha256"],
                parameters=parsed.model_dump(mode="json"),
                training=_metrics(train_report, store.load_run(selected.training_result.run_id)),
            )
            if row["status"] == FoldStatus.COMPLETED:
                test = _phase_spec(spec, fold, inputs, selection=selected, selected_axis=axes)
                ref = ResultReference.model_validate_json(row["test_result"])
                _, report = _verified_result(
                    root, test, ref.run_id, None, ref, strategy_digest=factory(parsed).config_digest
                )
                if fold.test is None:
                    raise ValueError("Incomplete fold has a completed test reference.")
                run = _slice_run(store, ref, fold.test)
                detail.update(test=_metrics(report, run), test_result=ref)
                completed.append(ref)
                costs.append(report.costs.transaction_costs)
                trades.append(report.trades.completed)
        details.append(detail)

    combined: dict[str, object] | None = None
    warnings = ["independent_reset_capital_folds", "synthetic_exploratory_only"]
    if len(completed) == len(folds) and (
        len(folds) == 1 or spec.windows.step_sessions == spec.windows.test_sessions
    ):

        def paths() -> Iterable[tuple[Decimal, Iterable[Decimal]]]:
            for ref in completed:
                accounting = store.load_run(ref.run_id).accounting_report
                if accounting is None:
                    raise ValueError("Missing fold accounting.")
                yield accounting.initial_capital, _equity_values(store, ref)

        growth, drawdown = compound_paths(paths())
        combined = {
            "method": "chained_normalized_equity_independent_folds",
            "compounded_return": growth,
            "maximum_drawdown": drawdown,
            "transaction_costs": _sum_metrics(costs),
            "closed_trades": _sum_metrics(trades),
        }
    else:
        warnings.append("combined_path_unavailable_incomplete_or_discontinuous_coverage")
    return {
        "schema_version": "1.0",
        "walk_id": spec.walk_id,
        "classification": "synthetic_exploratory",
        "folds": details,
        "fold_counts": dict(counts),
        "coverage": {
            "planned_folds": len(folds),
            "verified_folds": len(completed),
            "requested_test_sessions": len(folds) * spec.windows.test_sessions,
            "verified_test_sessions": len(completed) * spec.windows.test_sessions,
        },
        "selection_frequency_by_digest": dict(sorted(distinct.items())),
        "warnings": warnings,
        "combined": combined,
    }


def _equity_values(store: BacktestRunStore, ref: ResultReference) -> Iterable[Decimal]:
    for snapshot in store.load_equity_history(ref.run_id):
        if snapshot.total_equity is None:
            raise ValueError("Missing fold equity value.")
        yield snapshot.total_equity


def _sum_metrics(metrics: Iterable[MetricResult]) -> Decimal | None:
    total = Decimal(0)
    for item in metrics:
        if item.status != "valid" or item.value is None:
            return None
        total += item.value
    return total
