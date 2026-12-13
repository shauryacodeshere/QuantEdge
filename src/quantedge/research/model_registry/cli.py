"""Offline registry and verified prediction artifact commands."""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from quantedge.core import QuantEdgeError


def register(parser: argparse.ArgumentParser, action: str) -> None:
    if action.startswith("prediction-"):
        parser.add_argument("--artifact", type=Path, required=True)
        return
    parser.add_argument("--registry", type=Path, required=True)
    if action == "register":
        parser.add_argument("--training-id", required=True)
        parser.add_argument("--dataset", type=Path, required=True)
        parser.add_argument("--model-sha256", required=True)
        parser.add_argument("--trust-local", action="store_true", required=True)
        parser.add_argument("--simulated-available-at", required=True)
        parser.add_argument("--actual-created-at")
    elif action != "list":
        parser.add_argument("--model-id", required=True)
    if action in ("retire", "reject"):
        parser.add_argument("--reason", required=True)
    if action == "predict":
        parser.add_argument("--dataset", type=Path, required=True)
        parser.add_argument("--output", type=Path, required=True)
        parser.add_argument("--row-id", action="append")
        parser.add_argument("--max-rows", type=int, default=512)


def dispatch(args: argparse.Namespace) -> int:
    from quantedge.research.model_registry.contracts import Trust
    from quantedge.research.model_registry.inference import (
        inspect_predictions,
        predict,
        save_predictions,
    )
    from quantedge.research.model_registry.registry import Registry

    action = args.command.removeprefix("ml-model-")
    data: dict[str, object]
    try:
        if action in ("prediction-inspect", "prediction-verify"):
            artifact = inspect_predictions(args.artifact)
            data = (
                artifact.model_dump(mode="json")
                if action.endswith("inspect")
                else {
                    "verified": True,
                    "artifact_id": artifact.artifact_id,
                }
            )
        else:
            if action != "register" and not (args.registry / "models.sqlite").is_file():
                raise ValueError("Research model registry does not exist.")
            registry = Registry(args.registry)
            if action == "register":
                trust = Trust.model_validate(
                    {
                        "model_sha256": args.model_sha256,
                        "locally_generated": args.trust_local,
                        "simulated_available_at": args.simulated_available_at,
                        "actual_created_at": args.actual_created_at,
                    }
                )
                data = {"model_id": registry.register(args.training_id, args.dataset, trust)}
            elif action == "list":
                data = {
                    "models": [
                        {"id": identity, "status": registry.inspect(identity)[1][-1].status}
                        for identity in registry.models()
                    ]
                }
            elif action == "inspect":
                record, history = registry.inspect(args.model_id)
                data = {
                    "record": record.model_dump(mode="json"),
                    "history": [event.model_dump(mode="json") for event in history],
                }
            elif action == "verify":
                registry.verify(args.model_id)
                data = {"verified": True, "model_id": args.model_id}
            elif action in ("retire", "reject"):
                registry.transition(
                    args.model_id, "retired" if action == "retire" else "rejected", args.reason
                )
                data = {
                    "model_id": args.model_id,
                    "status": "retired" if action == "retire" else "rejected",
                }
            else:
                artifact = predict(
                    registry,
                    args.model_id,
                    args.dataset,
                    max_rows=args.max_rows,
                    row_ids=tuple(args.row_id) if args.row_id else None,
                )
                path = save_predictions(artifact, args.output)
                data = {
                    "artifact": str(path),
                    "rows": len(artifact.predictions),
                    "predicted": sum(row.status == "predicted" for row in artifact.predictions),
                }
        print(json.dumps(data, indent=2))
    except (ValueError, TypeError, OSError, KeyError, sqlite3.Error, QuantEdgeError) as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}), file=sys.stderr)
        return 1
    return 0
