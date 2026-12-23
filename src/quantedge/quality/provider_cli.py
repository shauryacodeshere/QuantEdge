"""Offline provider-readiness CLI."""

import argparse
import csv
import json
import sqlite3
import sys
import zipfile
from decimal import Decimal, DecimalException
from pathlib import Path
from zoneinfo import ZoneInfoNotFoundError

import pyarrow as pa

from quantedge.core import QuantEdgeError
from quantedge.market_data import InstrumentRegistry
from quantedge.market_data.global_datafeeds import GlobalDatafeedsSampleSpec
from quantedge.quality.global_datafeeds_samples import (
    compare_global_datafeeds,
    inspect_global_datafeeds,
    normalization_plan,
)
from quantedge.quality.historical_reconciliation import ReconciliationSpec, reconcile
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
    elif command in ("gdf-sample-inspect", "gdf-sample-plan"):
        parser.add_argument("--spec", type=Path, required=True)
        parser.add_argument("--sample", type=Path, required=True)
        parser.add_argument("--registry", type=Path, required=True)
    elif command == "gdf-sample-compare":
        parser.add_argument("--registry", type=Path, required=True)
        for side in ("unadjusted", "adjusted"):
            parser.add_argument(f"--{side}-spec", type=Path, required=True)
            parser.add_argument(f"--{side}-sample", type=Path, required=True)
        parser.add_argument("--ratio-tolerance", default="0")
    elif command == "provider-sample-inspect":
        parser.add_argument("--spec", type=Path, required=True)
        parser.add_argument("--sample", type=Path, required=True)
    else:
        for side in ("left", "right"):
            parser.add_argument(f"--{side}-spec", type=Path, required=True)
            parser.add_argument(f"--{side}-sample", type=Path, required=True)
        if command == "provider-sample-reconcile":
            parser.add_argument("--reconciliation-spec", type=Path, required=True)
        else:
            parser.add_argument("--tolerances", type=Path)


def dispatch(args: argparse.Namespace) -> int:
    try:
        if args.command.startswith("gdf-sample-"):
            result = _global_datafeeds(args)
        elif args.command == "provider-capabilities":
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
            if args.command == "provider-sample-reconcile":
                spec = ReconciliationSpec.model_validate_json(read_local(args.reconciliation_spec))
                result = reconcile(left, right, spec)
            else:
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
        DecimalException,
        sqlite3.Error,
        zipfile.BadZipFile,
        pa.ArrowException,
        QuantEdgeError,
    ) as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}), file=sys.stderr)
        return 1


def _global_datafeeds(args: argparse.Namespace) -> dict[str, object]:
    registry = InstrumentRegistry.from_canonical_json(read_local(args.registry).decode("utf-8"))
    if args.command == "gdf-sample-compare":
        with (
            inspect_global_datafeeds(
                args.unadjusted_sample,
                GlobalDatafeedsSampleSpec.model_validate_json(read_local(args.unadjusted_spec)),
                registry,
            ) as unadjusted,
            inspect_global_datafeeds(
                args.adjusted_sample,
                GlobalDatafeedsSampleSpec.model_validate_json(read_local(args.adjusted_spec)),
                registry,
            ) as adjusted,
        ):
            return compare_global_datafeeds(
                unadjusted, adjusted, ratio_tolerance=Decimal(args.ratio_tolerance)
            )
    spec = GlobalDatafeedsSampleSpec.model_validate_json(read_local(args.spec))
    with inspect_global_datafeeds(args.sample, spec, registry) as sample:
        return normalization_plan(sample) if args.command == "gdf-sample-plan" else sample.report
