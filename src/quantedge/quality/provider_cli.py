"""Offline provider-readiness CLI."""

import argparse
import csv
import json
import sys
from pathlib import Path
from zoneinfo import ZoneInfoNotFoundError

import pyarrow as pa

from quantedge.core import QuantEdgeError
from quantedge.quality.provider_readiness import PilotSpec, assess_pilot, matrix
from quantedge.quality.provider_samples import (
    SampleSpec,
    Tolerances,
    compare,
    inspect_sample,
    read_local,
)


def register(parser: argparse.ArgumentParser, command: str) -> None:
    if command == "provider-capabilities":
        parser.add_argument("--matrix", type=Path, default=Path("configs/provider-evaluation.toml"))
        parser.add_argument("--provider")
    elif command == "provider-pilot-readiness":
        parser.add_argument("--spec", type=Path, required=True)
    elif command == "provider-sample-inspect":
        parser.add_argument("--spec", type=Path, required=True)
        parser.add_argument("--sample", type=Path, required=True)
    else:
        for side in ("left", "right"):
            parser.add_argument(f"--{side}-spec", type=Path, required=True)
            parser.add_argument(f"--{side}-sample", type=Path, required=True)
        parser.add_argument("--tolerances", type=Path)


def dispatch(args: argparse.Namespace) -> int:
    try:
        if args.command == "provider-capabilities":
            result = matrix(args.matrix, args.provider)
        elif args.command == "provider-pilot-readiness":
            result = assess_pilot(PilotSpec.model_validate_json(read_local(args.spec)))
        elif args.command == "provider-sample-inspect":
            result = inspect_sample(
                args.sample, SampleSpec.model_validate_json(read_local(args.spec))
            ).report
        else:
            left = inspect_sample(
                args.left_sample, SampleSpec.model_validate_json(read_local(args.left_spec))
            )
            right = inspect_sample(
                args.right_sample, SampleSpec.model_validate_json(read_local(args.right_spec))
            )
            tolerance = (
                Tolerances.model_validate_json(read_local(args.tolerances))
                if args.tolerances
                else Tolerances()
            )
            result = compare(left, right, tolerance)
        print(json.dumps(result, default=str, indent=2, sort_keys=True))
        return 0
    except (
        ValueError,
        OSError,
        ZoneInfoNotFoundError,
        csv.Error,
        pa.ArrowException,
        QuantEdgeError,
    ) as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}), file=sys.stderr)
        return 1
