"""Offline analytics command handlers."""

import argparse
import json
import sys
from pathlib import Path

from quantedge.analytics.contracts import AnalyticsConfig, BenchmarkInput
from quantedge.analytics.engine import evaluate
from quantedge.analytics.report_store import ReportStore
from quantedge.core import QuantEdgeError


def register(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, help="Analytics configuration JSON")
    parser.add_argument("--warehouse-root", type=Path, default=Path("data/warehouse"))
    if parser.prog.endswith(("evaluate-run", "validate-config")):
        parser.add_argument("--risk-free-rate")
        parser.add_argument("--annualization-factor")
    if parser.prog.endswith("evaluate-run"):
        parser.add_argument("--run-id", required=True)
        parser.add_argument("--benchmark", type=Path)
    if parser.prog.endswith(("diagnostics", "inspect-report")):
        parser.add_argument("--report-id", required=True)


def dispatch(args: argparse.Namespace) -> int:
    try:
        store = ReportStore(args.warehouse_root)
        if args.command in {"analytics-diagnostics", "analytics-inspect-report"}:
            report = store.load(args.report_id)
            print(
                (
                    report.diagnostics if args.command.endswith("diagnostics") else report
                ).model_dump_json()
            )
            return 0
        data = json.loads(args.config.read_bytes()) if args.config else {}
        if not isinstance(data, dict):
            raise ValueError("Analytics configuration must be a JSON object.")
        for attr, key in (
            ("risk_free_rate", "annual_risk_free"),
            ("annualization_factor", "annualization_factor"),
        ):
            if getattr(args, attr) is not None:
                data[key] = getattr(args, attr)
        cfg = AnalyticsConfig.model_validate(data)
        if args.command.endswith("validate-config"):
            print(cfg.model_dump_json())
        else:
            bench = (
                BenchmarkInput.model_validate_json(args.benchmark.read_bytes())
                if args.benchmark
                else None
            )
            report = evaluate(args.warehouse_root, args.run_id, cfg, bench)
            print(
                json.dumps(
                    {"report_id": store.save(report), "fingerprint": report.identity.logical_sha256}
                )
            )
        return 0
    except (ValueError, OSError, KeyError, QuantEdgeError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1
