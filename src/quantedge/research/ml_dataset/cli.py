"""Minimal offline CLI for planning, writing and verifying synthetic ML datasets."""

import argparse
import json
import sys
from pathlib import Path

from pydantic import Field

from quantedge.core import QuantEdgeError
from quantedge.market_data import ExchangeCalendar, Instrument, InstrumentRegistry, TradingDayEntry
from quantedge.reference_data import CorporateActionLedger
from quantedge.research.contracts import Contract
from quantedge.research.ml_dataset.builder import build, plan
from quantedge.research.ml_dataset.contracts import DatasetSpec
from quantedge.research.ml_dataset.storage import LABEL_SCHEMA, feature_schema, verify
from quantedge.storage import HistoricalWarehouse, WarehouseConfig


class Bundle(Contract):
    spec: DatasetSpec
    instruments: tuple[Instrument, ...] = Field(min_length=1, max_length=48)
    calendar: tuple[TradingDayEntry, ...] = Field(min_length=1, max_length=1024)


def register(parser: argparse.ArgumentParser, action: str) -> None:
    if action in ("plan", "build"):
        parser.add_argument("--bundle", required=True, type=Path)
    else:
        parser.add_argument("--dataset", required=True, type=Path)
    if action == "build":
        parser.add_argument("--warehouse", required=True, type=Path)
        parser.add_argument("--output", required=True, type=Path)


def dispatch(args: argparse.Namespace) -> int:
    try:
        if args.command in ("ml-dataset-plan", "ml-dataset-build"):
            if args.bundle.stat().st_size > 2_000_000:
                raise ValueError("Bundle exceeds maximum size.")
            bundle = Bundle.model_validate_json(args.bundle.read_bytes())
            if bundle.spec.universe is not None:
                raise ValueError("The synthetic CLI uses a fixed synthetic universe.")
            calendar = ExchangeCalendar.from_revision_log(bundle.calendar)
            if args.command == "ml-dataset-plan":
                design = plan(bundle.spec, calendar)
                data: dict[str, object] = {
                    "spec_id": bundle.spec.spec_id,
                    "classification": bundle.spec.classification,
                    "partitions": {
                        part: window.model_dump(mode="json")
                        for part, window in design.windows.items()
                    },
                    "features": [column.model_dump(mode="json") for column in bundle.spec.columns],
                    "labels": [label.model_dump(mode="json") for label in bundle.spec.labels],
                }
            else:
                warehouse = HistoricalWarehouse(
                    WarehouseConfig(
                        warehouse_root=args.warehouse,
                        catalog_path=args.warehouse / "catalog.sqlite",
                    ),
                )
                target, manifest = build(
                    bundle.spec,
                    warehouse=warehouse,
                    calendar=calendar,
                    registry=InstrumentRegistry.from_instruments(bundle.instruments),
                    actions=CorporateActionLedger(),
                    output=args.output,
                )
                data = {
                    "dataset_id": manifest.dataset_id,
                    "path": str(target),
                    "classification": manifest.spec.classification,
                }
        else:
            manifest = verify(args.dataset)
            data = {
                "dataset_id": manifest.dataset_id,
                "classification": manifest.spec.classification,
            }
            if args.command == "ml-dataset-report":
                data.update(
                    partitions=[summary.model_dump(mode="json") for summary in manifest.partitions],
                    separation_candidates=manifest.separation_candidates,
                )
            elif args.command == "ml-dataset-inspect":
                data.update(
                    features=str(feature_schema(manifest.spec)),
                    labels=str(LABEL_SCHEMA),
                    columns=[column.model_dump(mode="json") for column in manifest.spec.columns],
                    definitions=[label.model_dump(mode="json") for label in manifest.spec.labels],
                    feature_schema_sha256=manifest.feature_schema_sha256,
                    label_schema_sha256=manifest.label_schema_sha256,
                    labels_sha256=manifest.labels_sha256,
                )
            else:
                data["verified"] = True
        print(json.dumps(data, indent=2))
        return 0
    except (ValueError, TypeError, OSError, QuantEdgeError, KeyError) as exc:
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}), file=sys.stderr)
        return 1
