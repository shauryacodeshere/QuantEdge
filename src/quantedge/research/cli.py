"""Bounded offline CLI for the existing synthetic experiment runner."""

import argparse
import json
import sqlite3
import sys
from dataclasses import asdict
from datetime import date, timedelta
from math import prod
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict

from quantedge.backtesting import ResearchRunMode
from quantedge.backtesting.contracts import CorporateActionCoverage
from quantedge.backtesting.fingerprints import digest
from quantedge.core import QuantEdgeError
from quantedge.market_data import ExchangeCalendar, Instrument, InstrumentRegistry, TradingDayEntry
from quantedge.portfolio import SettlementCalendar, SettlementVerificationStatus
from quantedge.reference_data import CorporateActionLedger
from quantedge.research.contracts import ExperimentSpec, ResultReference, TrialConfig, TrialStatus
from quantedge.research.objectives import (
    constraint_passes,
    metric_evidence,
    non_dominated_sort,
    score,
)
from quantedge.research.registry import ExperimentRegistry
from quantedge.research.runner import Outcome, ReplayInputs, _verified_result, execute
from quantedge.research.search import plan
from quantedge.storage import HistoricalWarehouse, WarehouseConfig
from quantedge.strategies import EmaSwingConfig, EmaSwingTrendFollowing


class SyntheticBundle(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    spec: ExperimentSpec
    base: EmaSwingConfig
    instruments: tuple[Instrument, ...]
    calendar: tuple[TradingDayEntry, ...]
    action_coverage: CorporateActionCoverage | None = None
    settlement_id: str
    settlement_dates: tuple[date, ...]
    settlement_business_dates: tuple[date, ...]


def register(parser: argparse.ArgumentParser, action: str) -> None:
    parser.add_argument("--bundle", required=True, type=Path)
    if action == "plan":
        return
    parser.add_argument("--registry", required=True, type=Path)
    if action != "status":
        parser.add_argument("--warehouse", required=True, type=Path)
    else:
        parser.add_argument("--trial-id")


def _check_bounds(bundle: SyntheticBundle) -> None:
    spec = bundle.spec
    replay = spec.replay
    if digest(bundle.base.model_dump(mode="json")) != spec.base_parameters_sha256:
        raise ValueError("Base strategy parameters differ from the experiment.")
    if (
        replay.run_mode != ResearchRunMode.SYNTHETIC_EXPLORATORY
        or not replay.allow_synthetic_data
        or replay.strategy_id != EmaSwingTrendFollowing.strategy_id
        or spec.reference_snapshot_id is not None
        or spec.benchmark_sha256 is not None
    ):
        raise ValueError("CLI supports only exploratory synthetic EMA experiments.")
    if (
        spec.budget.max_trials > 32
        or prod(len(axis.values) for axis in spec.space.axes) > 4096
        or replay.end_time_utc - replay.start_time_utc > timedelta(days=31)
        or len(bundle.instruments) > 16
        or len(replay.instrument_ids) > 16
        or len(bundle.calendar) > 64
        or len(bundle.settlement_dates) > 64
        or not set(bundle.settlement_business_dates) <= set(bundle.settlement_dates)
    ):
        raise ValueError("Synthetic CLI workload exceeds its evidence or execution bounds.")


def _inputs(bundle: SyntheticBundle, root: Path) -> ReplayInputs:
    warehouse = HistoricalWarehouse(
        WarehouseConfig(warehouse_root=root, catalog_path=root / "catalog.sqlite")
    )
    replay = bundle.spec.replay
    snapshot = warehouse.catalog.get_dataset_snapshot(replay.dataset_id, replay.dataset_version)
    if (
        snapshot is None
        or snapshot.source != "synthetic"
        or snapshot.parent_version is not None
        or snapshot.snapshot_digest != bundle.spec.dataset_sha256
    ):
        raise ValueError("Require a pinned, standalone synthetic dataset.")
    manifests = warehouse.catalog.list_manifests(
        dataset_id=replay.dataset_id, dataset_version=replay.dataset_version
    )
    if (
        not manifests
        or sum(row.row_count for row in manifests) > 100_000
        or any(row.source != "synthetic" for row in manifests)
    ):
        raise ValueError("Require bounded synthetic manifests.")
    return ReplayInputs(
        warehouse,
        InstrumentRegistry.from_instruments(bundle.instruments),
        ExchangeCalendar.from_entries(bundle.calendar),
        settlement=SettlementCalendar(
            calendar_id=bundle.settlement_id,
            verification_status=SettlementVerificationStatus.SYNTHETIC_TEST,
            settlement_business_dates=set(bundle.settlement_business_dates),
            covered_dates=set(bundle.settlement_dates),
        ),
        actions=CorporateActionLedger(),
        action_coverage=bundle.action_coverage,
    )


def dispatch(args: argparse.Namespace) -> int:
    try:
        if args.bundle.stat().st_size > 1_000_000:
            raise ValueError("Synthetic CLI bundle exceeds one megabyte.")
        bundle = SyntheticBundle.model_validate_json(args.bundle.read_bytes())
        _check_bounds(bundle)
        spec = bundle.spec
        payload: dict[str, object] = {"experiment_id": spec.experiment_id}
        if args.command == "experiment-plan":
            payload["plan"] = [
                event.model_dump(mode="json") | {"trial_id": event.trial_id}
                if isinstance(event, TrialConfig)
                else asdict(event)
                for event in plan(spec)
            ]
        else:
            payload.update(_registered(args, bundle))
    except (ValueError, OSError, sqlite3.Error, QuantEdgeError, KeyError) as exc:
        # Validation errors can contain supplied values. Emit only their classification.
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}), file=sys.stderr)
        return 1
    print(json.dumps(payload, default=str, indent=2))
    return 0


def _registered(args: argparse.Namespace, bundle: SyntheticBundle) -> dict[str, object]:
    spec = bundle.spec
    if args.command != "experiment-run" and not args.registry.is_file():
        raise ValueError("Experiment registry does not exist.")
    registry = ExperimentRegistry(args.registry)
    rows = None
    if args.command != "experiment-run":
        rows = registry.experiment_trials(spec.experiment_id)
    if args.command == "experiment-status":
        selected = [dict(row) for row in rows or [] if args.trial_id in (None, row["id"])]
        if args.trial_id and not selected:
            raise ValueError("Trial is not registered in this experiment.")
        return {"trials": selected}
    inputs = _inputs(bundle, args.warehouse)
    if args.command in ("experiment-run", "experiment-resume"):
        return {
            "events": [
                {
                    "trial_id": event.trial_id,
                    "status": event.status,
                    "result": event.result.model_dump(mode="json") if event.result else None,
                    "objectives": event.objectives,
                }
                if isinstance(event, Outcome)
                else asdict(event)
                for event in execute(registry, spec, inputs, bundle.base, EmaSwingTrendFollowing)
            ]
        }
    results = []
    points = []
    for row in rows or []:
        if row["status"] != TrialStatus.COMPLETED:
            continue
        expected = ResultReference.model_validate_json(row["result"])
        _, report = _verified_result(args.warehouse, spec, expected.run_id, None, expected)
        point = score(spec, report)
        if point is not None:
            points.append((row["id"], point))
        metrics = metric_evidence(report)
        results.append(
            {
                "trial_id": row["id"],
                "eligibility": row["reason"] or "eligible",
                "objective_scores": point,
                "objective_metrics": {
                    obj.metric: metrics[obj.metric].model_dump(mode="json")
                    for obj in spec.objectives
                },
                "constraint_results": [
                    {
                        "passed": constraint_passes(rule, metrics[rule.metric]),
                        "evidence": metrics[rule.metric].model_dump(mode="json"),
                    }
                    for rule in spec.constraints
                ],
            }
        )
    return {
        "objectives": [obj.model_dump(mode="json") for obj in spec.objectives],
        "constraints": [rule.model_dump(mode="json") for rule in spec.constraints],
        "results": results,
        "pareto_layers": non_dominated_sort(points),
    }
