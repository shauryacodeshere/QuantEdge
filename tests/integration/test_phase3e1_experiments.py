"""Exercise infrastructure with a tiny synthetic replay and no strategy selection."""

from decimal import Decimal

import pytest

from quantedge.backtesting import resolve_source_identity
from quantedge.backtesting.fingerprints import digest
from quantedge.research.contracts import (
    Axis,
    Budget,
    ExperimentSpec,
    HardConstraint,
    LessThan,
    Objective,
    SearchSpace,
    TrialStatus,
)
from quantedge.research.objectives import pareto_front
from quantedge.research.registry import ExperimentRegistry
from quantedge.research.runner import Outcome, ReplayInputs, SearchEnd, execute
from quantedge.research.search import trials
from quantedge.strategies import EmaSwingTrendFollowing

from .phase3d2_fixture import market, paths, strategies


@pytest.fixture
def experiment(tmp_path):
    fixture = market(tmp_path / "warehouse", paths(days=8))
    strategy = strategies(("EQ00", "EQ01"))[0]
    config = fixture.config(strategy)
    inputs = ReplayInputs(
        fixture.warehouse,
        fixture.registry,
        fixture.calendar,
        settlement=fixture.settlement,
        action_coverage=fixture.coverage,
    )
    from quantedge.reference_data import CorporateActionLedger

    inputs = ReplayInputs(
        inputs.warehouse,
        inputs.registry,
        inputs.calendar,
        settlement=inputs.settlement,
        actions=CorporateActionLedger(),
        action_coverage=inputs.action_coverage,
    )
    snap = fixture.warehouse.catalog.get_dataset_snapshot(config.dataset_id, config.dataset_version)
    base = strategy.config
    fields = dict(
        name="infrastructure fixture",
        algorithm="grid",
        budget=Budget(max_trials=3),
        space=SearchSpace(axes=(Axis(name="max_holding_days", kind="integer", values=(2, 4)),)),
        objectives=(Objective(metric="net_return", direction="maximize"),),
        constraints=(HardConstraint(metric="closed_trades", operator="at_least", threshold=1),),
        replay=config,
        dataset_sha256=snap.snapshot_digest,
        implementation=resolve_source_identity(),
        base_parameters_sha256=digest(base.model_dump(mode="json")),
        replay_inputs_sha256="0" * 64,
    )
    spec = ExperimentSpec(**fields)
    spec = ExperimentSpec(**{**fields, "replay_inputs_sha256": inputs.fingerprint(spec)})
    return fixture, spec, inputs, base


def test_registry_search_replay_resume_and_pareto(tmp_path, experiment):
    _, spec, inputs, base = experiment
    registry = ExperimentRegistry(tmp_path / "trials.sqlite")
    first = next(trials(spec))
    with registry.session(spec, base.model_dump_json()):
        registry.enqueue(first)
        assert registry.claim(first, 2) == 1
        with pytest.raises(BlockingIOError), registry.session(spec, base.model_dump_json()):
            pass
    results = list(execute(registry, spec, inputs, base, EmaSwingTrendFollowing))
    assert results[-1] == SearchEnd("space_exhausted", 2)
    assert all(
        isinstance(row, Outcome) and row.status == TrialStatus.COMPLETED for row in results[:-1]
    )
    assert registry.get(first.trial_id)["attempts"] == 2

    def forbidden(_):
        pytest.fail("Completed trial must not replay.")

    assert list(execute(registry, spec, inputs, base, forbidden)) == results
    from quantedge.analytics import ReportStore

    result = results[0].result
    ReportStore(inputs.warehouse.config.warehouse_root).path(result.report_id).write_text("{}")
    with pytest.raises((KeyError, ValueError)):
        list(execute(registry, spec, inputs, base, forbidden))
    random = spec.model_copy(
        update={
            "algorithm": "random",
            "space": SearchSpace(
                axes=(
                    Axis(name="slow", kind="integer", values=(1, 2, 3)),
                    Axis(name="fast", kind="integer", values=(1, 2, 3)),
                ),
                less_than=(LessThan(left="fast", right="slow"),),
            ),
        }
    )
    generated = list(trials(random))
    assert len({row.trial_id for row in generated}) == len(generated) == 3
    assert generated == list(trials(random))
    d = Decimal
    assert pareto_front([("c", (d(0), d(0))), ("a", (d(1), d(0))), ("b", (d(0), d(1)))]) == (
        "a",
        "b",
    )


@pytest.mark.parametrize(
    "kind,values",
    [
        ("integer", (True,)),
        ("decimal", (1.1,)),
        ("decimal", ("NaN",)),
        ("decimal", ("1.0", "1.00")),
        ("boolean", (1,)),
        ("categorical", ("",)),
    ],
)
def test_invalid_candidates(kind, values):
    with pytest.raises(ValueError):
        Axis(name="sample", kind=kind, values=values)


def test_failed_and_infeasible_trials(tmp_path, experiment):
    _, spec, inputs, base = experiment
    spec = spec.model_copy(
        update={
            "space": SearchSpace(
                axes=(Axis(name="max_holding_days", kind="integer", values=(0, 2)),)
            ),
            "constraints": (
                HardConstraint(metric="closed_trades", operator="at_least", threshold=999),
            ),
        }
    )
    registry = ExperimentRegistry(tmp_path / "trials.sqlite")
    failed, infeasible, _ = execute(registry, spec, inputs, base, EmaSwingTrendFollowing)
    assert failed.status == TrialStatus.FAILED
    assert registry.get(failed.trial_id)["reason"] == "strategy_configuration_rejected"
    assert infeasible.status == TrialStatus.COMPLETED
    assert infeasible.result and infeasible.objectives is None
    assert registry.get(infeasible.trial_id)["reason"] == "objective_or_constraint_rejected"

    from quantedge.analytics import ReportStore
    from quantedge.analytics.contracts import absent
    from quantedge.research.objectives import score

    report = ReportStore(inputs.warehouse.config.warehouse_root).load(infeasible.result.report_id)
    for status in ("missing", "unreliable"):
        modified = report.model_copy(
            update={
                "risk": report.risk.model_copy(update={"sharpe": absent(status, "test evidence")})
            }
        )
        objective = Objective(metric="sharpe", direction="maximize")
        assert (
            score(spec.model_copy(update={"objectives": (objective,), "constraints": ()}), modified)
            is None
        )
        constraint = HardConstraint(metric="sharpe", operator="at_least", threshold=-999)
        assert score(spec.model_copy(update={"constraints": (constraint,)}), modified) is None


def test_search_end_and_large_lazy_product(experiment):
    from quantedge.research.search import plan

    _, spec, _, _ = experiment
    exact = spec.model_copy(update={"budget": Budget(max_trials=2)})
    assert list(plan(exact))[-1] == SearchEnd("budget_and_space_exhausted", 2)
    small = spec.model_copy(update={"budget": Budget(max_trials=1)})
    assert list(plan(small))[-1] == SearchEnd("budget_reached", 1, "remaining")
    huge = SearchSpace(
        axes=tuple(Axis(name=f"a{i}", kind="integer", values=tuple(range(100))) for i in range(10))
    )
    random = small.model_copy(update={"space": huge, "algorithm": "random"})
    actual = list(plan(random))
    assert actual == list(plan(random))
    assert actual[-1] == SearchEnd("budget_reached", 1, "remaining")
    unknown = small.model_copy(
        update={
            "space": SearchSpace(
                axes=(
                    Axis(name="a", kind="integer", values=tuple(range(1, 100))),
                    Axis(name="b", kind="integer", values=(2,)),
                ),
                less_than=(LessThan(left="a", right="b"),),
            )
        }
    )
    assert list(plan(unknown))[-1] == SearchEnd("budget_reached", 1, "unknown")
    constrained_exact = unknown.model_copy(
        update={
            "space": SearchSpace(
                axes=(
                    Axis(name="a", kind="integer", values=(1, 2)),
                    Axis(name="b", kind="integer", values=(2,)),
                ),
                less_than=(LessThan(left="a", right="b"),),
            )
        }
    )
    assert list(plan(constrained_exact))[-1] == SearchEnd("budget_and_space_exhausted", 1)


def test_successive_pareto_layers_and_sorted_ties():
    from quantedge.research.objectives import non_dominated_sort

    points = [
        (key, tuple(map(Decimal, values)))
        for key, values in (
            ("z", (2, 1)),
            ("a", (2, 1)),
            ("b", (1, 2)),
            ("d", (1, 1)),
            ("e", (0, 0)),
        )
    ]
    assert (
        non_dominated_sort(points)
        == non_dominated_sort(reversed(points))
        == (("a", "b", "z"), ("d",), ("e",))
    )


def write_cli_bundle(path, experiment):
    import json
    from datetime import timedelta

    from quantedge.research.cli import SyntheticBundle

    fixture, spec, inputs, base = experiment
    clearing = fixture.settlement.identity_payload()
    bundle = SyntheticBundle.model_validate(
        {
            "spec": spec,
            "base": base,
            "instruments": json.loads(fixture.registry.to_canonical_json())["instruments"],
            "calendar": [
                entry
                for offset in range((fixture.dates[-1] - fixture.dates[0]).days + 2)
                for entry in fixture.calendar.revisions_for(
                    fixture.dates[0] + timedelta(days=offset - 1)
                )
            ],
            "action_coverage": inputs.action_coverage,
            "settlement_id": clearing["calendar_id"],
            "settlement_dates": clearing["covered_dates"],
            "settlement_business_dates": clearing["business_dates"],
        }
    )
    path.write_text(bundle.model_dump_json())
    return bundle


def test_cli_plan_run_status_resume_results(tmp_path, experiment, capsys, monkeypatch):
    import json

    from quantedge.cli import main
    from quantedge.research import runner

    path = tmp_path / "bundle.json"
    fixture, spec, _, _ = experiment
    write_cli_bundle(path, experiment)
    db = tmp_path / "trials.sqlite"
    bundle = ["--bundle", str(path)]
    registry_args = ["--registry", str(db)]
    warehouse_args = ["--warehouse", str(fixture.warehouse.config.warehouse_root)]

    def cli(action, *args):
        code = main(["experiment-" + action, *bundle, *args])
        captured = capsys.readouterr()
        assert code == 0, captured.err
        return json.loads(captured.out)

    assert cli("plan")["plan"][-1]["reason"] == "space_exhausted"
    assert not db.exists()
    # Interrupt immediately after the first replay ID is durable.

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(runner, "_verified_result", interrupt)
        with pytest.raises(KeyboardInterrupt):
            main(["experiment-run", *bundle, *registry_args, *warehouse_args])
    first = next(trials(spec))
    row = cli("status", *registry_args, "--trial-id", first.trial_id)["trials"][0]
    assert row["status"] == "interrupted"
    assert row["replay_run_id"]
    run_ids = []
    replay = runner.run_backtest_replay

    def tracked(**kwargs):
        result = replay(**kwargs)
        run_ids.append(result.identity.run_id)
        return result

    monkeypatch.setattr(runner, "run_backtest_replay", tracked)
    outcomes = cli("resume", *registry_args, *warehouse_args)["events"]
    assert len(run_ids) == 1
    assert outcomes[0]["result"]["run_id"] == row["replay_run_id"]
    rows = cli("status", *registry_args)["trials"]
    assert len(rows) == 2 and all(row["status"] == "completed" for row in rows)
    assert cli("run", *registry_args, *warehouse_args)["events"] == outcomes
    assert len(run_ids) == 1
    report = cli("results", *registry_args, *warehouse_args)
    assert len(report["results"]) == 2 and report["pareto_layers"]
    assert all(row["constraint_results"][0]["passed"] for row in report["results"])

    from quantedge.research.cli import SyntheticBundle

    raw = json.loads(path.read_text())
    raw["spec"]["replay"]["allow_synthetic_data"] = False
    path.write_text(SyntheticBundle.model_validate(raw).model_dump_json())
    assert main(["experiment-run", *bundle, *registry_args, *warehouse_args]) == 1
    assert len(run_ids) == 1


def test_authoritative_experiment_rejects_before_trial_registry(tmp_path, experiment):
    from quantedge.backtesting import BacktestGovernanceError, ResearchRunMode

    _, spec, inputs, base = experiment
    replay = spec.replay.model_copy(update={"run_mode": ResearchRunMode.AUTHORITATIVE_BACKTEST})
    authoritative = spec.model_copy(update={"replay": replay})
    registry = ExperimentRegistry(tmp_path / "blocked.sqlite")
    with pytest.raises(BacktestGovernanceError, match="governed warehouse"):
        next(execute(registry, authoritative, inputs, base, EmaSwingTrendFollowing))
    assert registry.get(next(trials(authoritative)).trial_id) is None


def test_governed_warehouse_policies_cannot_use_legacy_experiment_executor(tmp_path, experiment):
    from quantedge.backtesting import BacktestGovernanceError

    _, spec, inputs, base = experiment
    accounting = spec.replay.accounting_policy.model_copy(update={"owner_selective_lots": True})
    request = spec.model_copy(
        update={"replay": spec.replay.model_copy(update={"accounting_policy": accounting})}
    )
    registry = ExperimentRegistry(tmp_path / "blocked-governed.sqlite")
    with pytest.raises(BacktestGovernanceError, match="explicit synthetic warehouse"):
        next(execute(registry, request, inputs, base, EmaSwingTrendFollowing))
    assert registry.get(next(trials(request)).trial_id) is None
