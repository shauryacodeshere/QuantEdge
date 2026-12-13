"""Offline CLI for bounded synthetic training."""

import argparse
import json
import sys
from pathlib import Path

from quantedge.research.ml_training.contracts import TrainingSpec


def register(parser: argparse.ArgumentParser, action: str) -> None:
    if action in ("plan", "run"):
        parser.add_argument("--dataset", required=True, type=Path)
        parser.add_argument("--spec", required=True, type=Path)
        if action == "run":
            parser.add_argument("--output", required=True, type=Path)
    else:
        parser.add_argument("--artifact", required=True, type=Path)


def dispatch(args: argparse.Namespace) -> int:
    from quantedge.research.ml_training.trainer import plan, train, verify

    try:
        if args.command == "ml-training-plan":
            if args.spec.stat().st_size > 100_000:
                raise ValueError("Training specification exceeds maximum size.")
            spec = TrainingSpec.model_validate_json(args.spec.read_bytes())
            manifest, target, numeric = plan(args.dataset, spec)
            data: dict[str, object] = {
                "spec": spec.model_dump(mode="json"),
                "target": target.model_dump(mode="json"),
                "numeric": numeric,
                "partitions": [
                    {
                        "partition": row.partition,
                        "window": row.window.model_dump(mode="json"),
                        "candidates": row.candidates,
                    }
                    for row in manifest.partitions
                    if row.partition.value != "holdout"
                ],
            }
        elif args.command == "ml-training-run":
            if args.spec.stat().st_size > 100_000:
                raise ValueError("Training specification exceeds maximum size.")
            spec = TrainingSpec.model_validate_json(args.spec.read_bytes())
            path, result = train(args.dataset, spec, args.output)
            data = {
                "artifact": str(path),
                "classification": spec.classification,
                "selected": result.selected,
            }
        else:
            result = verify(args.artifact)
            data = (
                result.model_dump(mode="json")
                if args.command.endswith("inspect")
                else {
                    "verified": True,
                    "classification": result.spec.classification,
                }
            )
        print(json.dumps(data, indent=2))
        return 0
    except (ValueError, TypeError, OSError, KeyError) as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}), file=sys.stderr)
        return 1
