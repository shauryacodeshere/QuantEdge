"""Minimal Phase 0 CLI for QuantEdge."""

from __future__ import annotations

import argparse
import json
import platform
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantedge import __version__
from quantedge.core import (
    ConfigurationError,
    ExecutionMode,
    UnsafeExecutionModeError,
    configure_logging,
    load_settings,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="quantedge",
        description="QuantEdge quantitative research and algorithmic trading CLI (Phase 0).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("version", help="Show QuantEdge and Python runtime versions.")

    health_parser = subparsers.add_parser(
        "health-check",
        help=(
            "Validate local configuration and runtime safety without contacting any broker "
            "or checking market connectivity."
        ),
    )
    health_parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Optional path to a TOML configuration file.",
    )
    health_parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Optional path to a .env file (defaults to .env if present).",
    )
    return parser


def _run_version() -> int:
    payload = {
        "name": "quantedge",
        "version": __version__,
        "python_version": platform.python_version(),
        "phase": "phase-0-foundation",
    }
    print(json.dumps(payload, indent=2))
    return 0


def _run_health_check(*, config_file: Path | None, env_file: Path | None) -> int:
    try:
        settings = load_settings(config_file=config_file, env_file=env_file)
    except UnsafeExecutionModeError as exc:
        print(
            json.dumps(
                {
                    "status": "unhealthy",
                    "error_type": "UnsafeExecutionModeError",
                    "message": str(exc),
                    "broker_connectivity_checked": False,
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        return 2
    except ConfigurationError as exc:
        print(
            json.dumps(
                {
                    "status": "unhealthy",
                    "error_type": "ConfigurationError",
                    "message": str(exc),
                    "broker_connectivity_checked": False,
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        return 1

    logger = configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=settings.get_secret_values(),
    )

    checks: dict[str, Any] = {
        "config_valid": True,
        "execution_mode_safe": settings.execution_mode != ExecutionMode.LIVE,
        "data_dir_exists": settings.data_dir.exists(),
        "reports_dir_exists": settings.reports_dir.exists(),
        "broker_connectivity_checked": False,
        "market_data_verified": False,
    }

    logger.info(
        "Completed Phase 0 local health-check without external broker connectivity.",
        extra={"checks": checks},
    )

    output = {
        "status": "ok",
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "version": __version__,
        "python_version": platform.python_version(),
        "settings": settings.safe_summary(),
        "checks": checks,
        "note": (
            "Phase 0 health-check validates local configuration and execution-mode safety only. "
            "No broker API or market data feed was contacted."
        ),
    }
    print(json.dumps(output, indent=2))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "version":
        return _run_version()
    if args.command == "health-check":
        return _run_health_check(config_file=args.config, env_file=args.env_file)
    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
