"""Offline walk-forward CLI using the same synthetic bundle as experiment commands."""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from pydantic import BaseModel

from quantedge.core import QuantEdgeError
from quantedge.market_data import ExchangeCalendar
from quantedge.research.cli import SyntheticBundle, _check_bounds, _inputs
from quantedge.research.walk_forward import WalkForwardSpec, WindowPolicy, plan_folds
from quantedge.research.walk_registry import WalkRegistry
from quantedge.research.walk_runner import inspect_walk, run_walk
from quantedge.strategies import EmaSwingTrendFollowing


class WalkBundle(SyntheticBundle):
    windows: WindowPolicy


def register(parser: argparse.ArgumentParser, action: str) -> None:
    parser.add_argument("--bundle", required=True, type=Path)
    if action != "plan":
        parser.add_argument("--registry", required=True, type=Path)
    if action in ("run", "resume", "results"):
        parser.add_argument("--warehouse", required=True, type=Path)
    if action == "status":
        parser.add_argument("--fold-id")


def _json_value(value: object) -> object:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    return str(value)


def dispatch(args: argparse.Namespace) -> int:
    try:
        if args.bundle.stat().st_size > 1_000_000:
            raise ValueError("Synthetic walk-forward bundle exceeds one megabyte.")
        bundle = WalkBundle.model_validate_json(args.bundle.read_bytes())
        _check_bounds(bundle)
        spec = WalkForwardSpec(experiment=bundle.spec, windows=bundle.windows)
        folds = plan_folds(spec, ExchangeCalendar.from_entries(bundle.calendar))
        payload: dict[str, object] = {
            "walk_id": spec.walk_id,
            "classification": "synthetic_exploratory",
        }
        if args.command == "walk-forward-plan":
            payload["folds"] = [
                fold.model_dump(mode="json") | {"fold_id": fold.fold_id} for fold in folds
            ]
        else:
            if args.command != "walk-forward-run" and not args.registry.is_file():
                raise ValueError("Walk-forward registry does not exist.")
            registry = WalkRegistry(args.registry)
            if args.command == "walk-forward-status":
                rows = [
                    dict(row)
                    for row in registry.rows(spec.walk_id)
                    if args.fold_id in (None, row["id"])
                ]
                if args.fold_id and not rows:
                    raise ValueError("Fold is not registered in this experiment.")
                for row in rows:
                    row["attempt_history"] = registry.attempt_history(row["id"])
                payload["folds"] = rows
            else:
                if args.command != "walk-forward-run":
                    registry.rows(spec.walk_id)
                inputs = _inputs(bundle, args.warehouse)
                workflow = inspect_walk if args.command == "walk-forward-results" else run_walk
                payload = workflow(registry, spec, inputs, bundle.base, EmaSwingTrendFollowing)
        print(json.dumps(payload, default=_json_value, indent=2))
    except (ValueError, OSError, sqlite3.Error, QuantEdgeError, KeyError) as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}), file=sys.stderr)
        return 1
    return 0
