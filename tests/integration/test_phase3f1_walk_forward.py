"""Synthetic chronological folds, boundary accounting and durable recovery."""

import json
from datetime import timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting import BacktestRunStore, resolve_source_identity
from quantedge.backtesting.fingerprints import digest
from quantedge.cli import main
from quantedge.market_data import ExchangeCalendar, TradingDayEntry
from quantedge.reference_data import CorporateActionLedger
from quantedge.research import runner, walk_runner
from quantedge.research.contracts import (
    Axis,
    Budget,
    ExperimentSpec,
    HardConstraint,
    Objective,
    SearchSpace,
)
from quantedge.research.runner import ReplayInputs
from quantedge.research.walk_cli import WalkBundle
from quantedge.research.walk_forward import (
    OutcomeInterval,
    WalkForwardSpec,
    WindowPolicy,
    calendar_digest,
    calendar_evidence,
    plan_folds,
    purge_intervals,
)
from quantedge.research.walk_registry import WalkRegistry
from quantedge.research.walk_runner import choose, compound_paths, inspect_walk, run_walk
from quantedge.strategies import EmaSwingTrendFollowing

from .phase3d2_fixture import KNOWN, market, paths, strategies


def fixture(root, *, changed=False, omit=None, **windows):
    data = paths(days=12)
    data["EQ00"][7:] = [85, 120, 130, 126, 100] if changed else [125, 130, 110, 140, 145]
    replay_fixture = market(root / "warehouse", data, omit=omit)
    strategy = strategies(("EQ00", "EQ01"))[0]
    replay = replay_fixture.config(strategy)
    snapshot = replay_fixture.warehouse.catalog.get_dataset_snapshot(
        replay.dataset_id, replay.dataset_version
    )
    inputs = ReplayInputs(
        replay_fixture.warehouse,
        replay_fixture.registry,
        replay_fixture.calendar,
        settlement=replay_fixture.settlement,
        actions=CorporateActionLedger(),
        action_coverage=replay_fixture.coverage,
    )
    experiment = ExperimentSpec(
        name="walk fixture",
        algorithm="grid",
        budget=Budget(max_trials=2),
        space=SearchSpace(axes=(Axis(name="max_holding_days", kind="integer", values=(2, 4)),)),
        objectives=(Objective(metric="net_return", direction="maximize"),),
        replay=replay,
        dataset_sha256=snapshot.snapshot_digest,
        implementation=resolve_source_identity(),
        base_parameters_sha256=digest(strategy.config.model_dump(mode="json")),
        replay_inputs_sha256="0" * 64,
    )
    experiment = experiment.model_copy(
        update={"replay_inputs_sha256": inputs.fingerprint(experiment)}
    )
    policy = dict(
        mode="expanding",
        train_sessions=6,
        test_sessions=2,
        step_sessions=2,
        gap_sessions=1,
        warmup_sessions=2,
        max_folds=2,
        incomplete="record",
        calendar_known_at=KNOWN,
        selection="pareto_lexicographic_parameters_v1",
        calendar_sha256=calendar_digest(calendar_evidence(experiment, inputs.calendar, KNOWN)),
    )
    spec = WalkForwardSpec(experiment=experiment, windows=WindowPolicy(**(policy | windows)))
    return replay_fixture, spec, inputs, strategy.config


def write_bundle(path, evidence):
    replay_fixture, spec, inputs, base = evidence
    dates = replay_fixture.settlement.identity_payload()
    entries = calendar_evidence(spec.experiment, inputs.calendar, spec.windows.calendar_known_at)
    bundle = WalkBundle.model_validate(
        {
            "spec": spec.experiment,
            "windows": spec.windows,
            "base": base,
            "instruments": json.loads(inputs.registry.to_canonical_json())["instruments"],
            "calendar": entries,
            "action_coverage": inputs.action_coverage,
            "settlement_id": dates["calendar_id"],
            "settlement_dates": dates["covered_dates"],
            "settlement_business_dates": dates["business_dates"],
        }
    )
    path.write_text(bundle.model_dump_json())


def test_windows_holiday_incomplete_and_purging(tmp_path):
    replay, spec, inputs, _ = fixture(tmp_path, max_folds=3)
    folds = plan_folds(spec, inputs.calendar)
    assert len(folds) == 3
    assert folds[0].train.sessions == replay.dates[:6]
    assert folds[1].train.sessions == replay.dates[:8]
    assert folds[0].gap.sessions == replay.dates[6:7]
    assert folds[0].warmup.sessions == replay.dates[5:7]
    assert folds[0].test.sessions == replay.dates[7:9]
    assert folds[0].test.sessions[0].weekday() == 4
    assert folds[0].test.sessions[1].weekday() == 0
    assert folds[2].test is None and folds[2].available_test_sessions == 1
    rolling = spec.model_copy(
        update={"windows": spec.windows.model_copy(update={"mode": "rolling"})}
    )
    assert plan_folds(rolling, inputs.calendar)[1].train.sessions == replay.dates[2:8]
    reject = spec.model_copy(
        update={"windows": spec.windows.model_copy(update={"incomplete": "reject"})}
    )
    with pytest.raises(ValueError, match="Incomplete final"):
        plan_folds(reject, inputs.calendar)
    with pytest.raises(ValueError, match="must not overlap"):
        WindowPolicy.model_validate(spec.windows.model_dump() | {"step_sessions": 1})
    # An explicitly recorded weekday holiday changes the fold index; a future reopening does not.
    entries = calendar_evidence(spec.experiment, inputs.calendar, KNOWN)
    original_day = entries[1]
    holiday = TradingDayEntry(
        trading_date=original_day.trading_date,
        is_trading_day=False,
        availability_source="OBSERVED",
        availability_time_utc=KNOWN,
    )
    replacement = original_day.model_copy(
        update={
            "revision": holiday.revision + 1,
            "availability_time_utc": KNOWN + timedelta(days=10),
        }
    )
    pinned = (entries[0], holiday, *entries[2:])
    revised = ExchangeCalendar.from_revision_log((*pinned, replacement))
    holiday_spec = spec.model_copy(
        update={
            "windows": spec.windows.model_copy(update={"calendar_sha256": calendar_digest(pinned)})
        }
    )
    assert original_day.trading_date not in plan_folds(holiday_spec, revised)[0].train.sessions
    with pytest.raises(ValueError, match="pinned fingerprint"):
        plan_folds(spec, revised)
    train = folds[0].train
    assert list(
        purge_intervals(
            [
                (
                    "within",
                    OutcomeInterval(observation_at=train.start, outcome_available_at=train.end),
                ),
                (
                    "late",
                    OutcomeInterval(
                        observation_at=train.start, outcome_available_at=folds[0].gap.start
                    ),
                ),
                (
                    "early",
                    OutcomeInterval(
                        observation_at=train.start - timedelta(seconds=1),
                        outcome_available_at=train.end,
                    ),
                ),
            ],
            train,
        )
    ) == ["within"]


def test_selection_and_independent_path_arithmetic():
    d = Decimal
    rows = [
        ("z", (d(2), d(1)), b"b"),
        ("a", (d(2), d(1)), b"a"),
        ("other-front", (d(1), d(3)), b"0"),
        ("dominated", (d(1), d(1)), b"0"),
    ]
    assert choose(rows) == choose(reversed(rows)) == "a"
    assert choose([]) is None
    # 1 -> 1.2 -> 1.1, then 1.1 -> .88 -> 1.21. Peak-to-trough spans folds.
    growth, drawdown = compound_paths(((d(100), (d(120), d(110))), (d(50), (d(40), d(55)))))
    assert growth == d(".21")
    assert drawdown == d(".32") / d("1.2")


def test_causal_walk_perturbation_boundary_and_resume(tmp_path, monkeypatch):
    evidence = fixture(tmp_path)
    replay, spec, inputs, base = evidence
    registry = WalkRegistry(tmp_path / "trials.sqlite")
    store = BacktestRunStore(replay.warehouse.config.warehouse_root)
    original = walk_runner._phase_spec

    def interrupt_after_freeze(s, fold, i, **kwargs):
        if kwargs.get("selection") is not None:
            frozen = registry.row(fold)
            assert frozen["selection"] and frozen["selection_sha256"]
            raise KeyboardInterrupt
        return original(s, fold, i, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(walk_runner, "_phase_spec", interrupt_after_freeze)
        with pytest.raises(KeyboardInterrupt):
            run_walk(registry, spec, inputs, base, EmaSwingTrendFollowing)
    frozen = registry.rows(spec.walk_id)[0]
    assert frozen["status"] == "interrupted" and frozen["test_result"] is None
    assert len(store.list_run_ids()) == 2
    original_finish = registry.finish_fold

    def interrupt_after_test(fold, status, **kwargs):
        if status.value == "completed":
            raise KeyboardInterrupt
        return original_finish(fold, status, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(registry, "finish_fold", interrupt_after_test)
        with pytest.raises(KeyboardInterrupt):
            run_walk(registry, spec, inputs, base, EmaSwingTrendFollowing)
    first_three_runs = store.list_run_ids()
    assert len(first_three_runs) == 3
    report = run_walk(registry, spec, inputs, base, EmaSwingTrendFollowing)
    assert report["fold_counts"] == {"completed": 2}, report
    assert report["combined"] is not None
    assert len(store.list_run_ids()) == 6
    for row in report["folds"]:
        assert row["candidate_count"] == 2
        fold = row["fold"]
        test = store.load_run(row["test_result"].run_id)
        train = store.load_run(row["selection"].training_result.run_id)
        assert train.config.end_time_utc == fold.train.end < fold.test.start
        assert test.config.start_time_utc == fold.warmup.start
        assert test.diagnostics.warmup_batches > 0
        assert all(
            fold.test.start <= s.snapshot_time_utc <= fold.test.end
            for s in store.iter_verified_equity_history(test)
        )
        assert all(fold.test.start <= o.created_at_utc for o in test.execution_report.final_orders)
        assert test.accounting_report.initial_capital == train.accounting_report.initial_capital
    first = report["folds"][0]
    assert first["selection_sha256"] == frozen["selection_sha256"]
    assert first["test_result"].run_id in first_three_runs
    assert first["training"]["terminal_positions"]
    assert first["training"]["terminal_pending_orders"] == 0
    final_test = store.load_run(report["folds"][1]["test_result"].run_id)
    assert not final_test.execution_report.fills
    assert any(
        o.status.value == "CANCELLED" and o.remaining_quantity == o.requested_quantity
        for o in final_test.execution_report.final_orders
    )
    assert [row["status"] for row in registry.attempt_history(first["fold_id"])] == [
        "interrupted",
        "interrupted",
        "completed",
    ]
    original_ids = store.list_run_ids()
    with monkeypatch.context() as patch:

        def forbidden(**kwargs):
            pytest.fail("Completed folds must not replay.")

        patch.setattr(runner, "run_backtest_replay", forbidden)
        assert run_walk(registry, spec, inputs, base, EmaSwingTrendFollowing) == report
        assert store.list_run_ids() == original_ids

    _, altered, alt_inputs, alt_base = fixture(tmp_path / "future", changed=True, max_folds=1)
    different = run_walk(
        WalkRegistry(tmp_path / "future.sqlite"),
        altered,
        alt_inputs,
        alt_base,
        EmaSwingTrendFollowing,
    )
    alt_first = different["folds"][0]
    assert alt_first["parameters"] == first["parameters"]
    assert alt_first["training"] == first["training"]
    assert alt_first["test"]["net_return"] != first["test"]["net_return"]

    ref = first["test_result"]
    from quantedge.analytics import ReportStore

    ReportStore(replay.warehouse.config.warehouse_root).path(ref.report_id).write_text("{}")
    with pytest.raises((ValueError, KeyError)):
        inspect_walk(registry, spec, inputs, base, EmaSwingTrendFollowing)


def test_infeasible_and_incomplete_coverage(tmp_path):
    _, spec, inputs, base = fixture(tmp_path, max_folds=3)
    constraint = HardConstraint(metric="closed_trades", operator="at_least", threshold=99)
    spec = spec.model_copy(
        update={"experiment": spec.experiment.model_copy(update={"constraints": (constraint,)})}
    )
    result = run_walk(
        WalkRegistry(tmp_path / "trials.sqlite"), spec, inputs, base, EmaSwingTrendFollowing
    )
    assert result["fold_counts"] == {"infeasible": 2, "incomplete": 1}
    assert result["combined"] is None
    assert len(BacktestRunStore(inputs.warehouse.config.warehouse_root).list_run_ids()) == 4


def test_walk_forward_cli(tmp_path, capsys):
    evidence = fixture(tmp_path)
    bundle = tmp_path / "bundle.json"
    write_bundle(bundle, evidence)
    registry = tmp_path / "walk.sqlite"
    common = ["--bundle", str(bundle)]
    database = ["--registry", str(registry)]
    warehouse = ["--warehouse", str(tmp_path / "warehouse")]

    def cli(action, *args):
        code = main(["walk-forward-" + action, *common, *args])
        captured = capsys.readouterr()
        assert code == 0, captured.err
        return json.loads(captured.out)

    plan = cli("plan")
    assert len(plan["folds"]) == 2 and not registry.exists()
    run = cli("run", *database, *warehouse)
    assert run["fold_counts"] == {"completed": 2}
    first = plan["folds"][0]
    assert (
        cli("status", *database, "--fold-id", first["fold_id"])["folds"][0]["status"] == "completed"
    )
    assert cli("resume", *database, *warehouse) == cli("results", *database, *warehouse) == run
    raw = json.loads(bundle.read_text())
    raw["spec"]["replay"]["allow_synthetic_data"] = False
    bundle.write_text(json.dumps(raw))
    assert main(["walk-forward-run", *common, *database, *warehouse]) == 1


def test_missing_terminal_close_withholds_combined_report(tmp_path):
    _, spec, inputs, base = fixture(tmp_path, omit={("EQ00", 10, 7)})
    result = run_walk(
        WalkRegistry(tmp_path / "trials.sqlite"), spec, inputs, base, EmaSwingTrendFollowing
    )
    assert result["fold_counts"] == {"completed": 1, "failed": 1}
    assert result["coverage"]["verified_test_sessions"] == 2
    assert result["combined"] is None


def test_authoritative_walk_rejects_before_folds_replay(tmp_path):
    from quantedge.backtesting import BacktestGovernanceError, ResearchRunMode

    _, spec, inputs, base = fixture(tmp_path / "walk")
    replay = spec.experiment.replay.model_copy(
        update={"run_mode": ResearchRunMode.AUTHORITATIVE_BACKTEST}
    )
    authoritative = spec.model_copy(
        update={
            "experiment": spec.experiment.model_copy(
                update={"replay": replay},
            )
        }
    )
    registry = WalkRegistry(tmp_path / "blocked.sqlite")
    for action in (run_walk, inspect_walk):
        with pytest.raises(BacktestGovernanceError, match="governed warehouse"):
            action(registry, authoritative, inputs, base, EmaSwingTrendFollowing)


def test_governed_warehouse_policies_cannot_use_legacy_walk_executor(tmp_path):
    from quantedge.backtesting import BacktestGovernanceError

    _, spec, inputs, base = fixture(tmp_path / "walk")
    accounting = spec.experiment.replay.accounting_policy.model_copy(
        update={"owner_selective_lots": True}
    )
    replay = spec.experiment.replay.model_copy(update={"accounting_policy": accounting})
    request = spec.model_copy(
        update={"experiment": spec.experiment.model_copy(update={"replay": replay})}
    )
    registry = WalkRegistry(tmp_path / "blocked-governed.sqlite")
    for action in (run_walk, inspect_walk):
        with pytest.raises(BacktestGovernanceError, match="explicit synthetic warehouse"):
            action(registry, request, inputs, base, EmaSwingTrendFollowing)
