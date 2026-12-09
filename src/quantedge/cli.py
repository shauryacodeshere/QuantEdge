"""QuantEdge CLI entry point (runtime safety checks and FYERS auth workflow)."""

from __future__ import annotations

import argparse
import getpass
import json
import platform
import sys
import urllib.parse
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantedge import __version__
from quantedge.core import (
    AppSettings,
    ConfigurationError,
    ExecutionMode,
    UnsafeExecutionModeError,
    configure_logging,
    load_settings,
)
from quantedge.core.logging import LogSanitizer
from quantedge.ingestion import (
    FileTokenStore,
    FyersAuthService,
    HttpxTransport,
    IngestionError,
)


def _add_config_args(subparser: argparse.ArgumentParser) -> None:
    subparser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Optional path to a TOML configuration file.",
    )
    subparser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Optional path to a .env file (defaults to .env if present).",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="quantedge",
        description="QuantEdge quantitative research and algorithmic trading CLI.",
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
    _add_config_args(health_parser)

    auth_url_parser = subparsers.add_parser(
        "fyers-auth-url",
        help="Generate the manual FYERS v3 browser login URL and CSRF state.",
    )
    _add_config_args(auth_url_parser)

    exchange_parser = subparsers.add_parser(
        "fyers-exchange-auth",
        help=(
            "Exchange a manual FYERS authorization redirect URL (entered via hidden input) "
            "for a daily token."
        ),
    )
    _add_config_args(exchange_parser)

    auth_status_parser = subparsers.add_parser(
        "fyers-auth-status",
        help="Check local FYERS token status without making network calls or exposing secrets.",
    )
    _add_config_args(auth_status_parser)
    return parser


def _load_safe_settings(
    *, config_file: Path | None, env_file: Path | None
) -> tuple[AppSettings | None, int]:
    try:
        return load_settings(config_file=config_file, env_file=env_file), 0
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
        return None, 2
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
        return None, 1


def _build_fyers_auth_service(settings: AppSettings, transport: HttpxTransport) -> FyersAuthService:
    return FyersAuthService(
        app_id=settings.fyers_app_id,
        secret_key=settings.fyers_secret_key,
        redirect_uri=settings.fyers_redirect_uri,
        plan=settings.fyers_plan,
        token_store=FileTokenStore(settings.fyers_token_file),
        transport=transport,
        api_base_url=settings.fyers_api_base_url,
        timeout_s=settings.fyers_request_timeout_s,
    )


def _run_version() -> int:
    payload = {
        "name": "quantedge",
        "version": __version__,
        "python_version": platform.python_version(),
        "phase": "phase-1b-ingestion-foundation",
    }
    print(json.dumps(payload, indent=2))
    return 0


def _run_health_check(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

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
        "Completed local health-check without external broker connectivity.",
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
            "Health-check validates local configuration and execution-mode safety only. "
            "No broker API or market data feed was contacted."
        ),
    }
    print(json.dumps(output, indent=2))
    return 0


def _run_fyers_auth_url(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

    secret_values = settings.get_secret_values()
    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=secret_values,
    )
    sanitizer = LogSanitizer(secret_values)

    transport = HttpxTransport()
    try:
        auth = _build_fyers_auth_service(settings, transport)
        session = auth.start_authorization()
    except IngestionError as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    finally:
        transport.close()

    print(
        json.dumps(
            {
                "status": "ok",
                "authorization_url": session.authorization_url,
                "redirect_uri": session.redirect_uri,
                "expires_at_utc": session.expires_at_utc.isoformat(),
                "instructions": (
                    "Open authorization_url in your browser, complete FYERS 2FA login, copy the "
                    "full redirected URL, and run `uv run quantedge fyers-exchange-auth`. "
                    "You will be prompted via hidden input to paste the redirect URL."
                ),
            },
            indent=2,
        )
    )
    return 0


def _extract_redirect_secrets(redirect_url: str) -> tuple[str, ...]:
    """Extract raw URL and sensitive query parameter values for log sanitization."""
    secrets_list: list[str] = [redirect_url]
    parsed = urllib.parse.urlparse(redirect_url)
    params = urllib.parse.parse_qs(parsed.query)
    for key in ("auth_code", "code", "state", "access_token", "client_id"):
        for val in params.get(key, ()):
            stripped = val.strip()
            if stripped:
                secrets_list.append(stripped)
    return tuple(secrets_list)


def _run_fyers_exchange_auth(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

    base_secrets = settings.get_secret_values()
    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=base_secrets,
    )

    try:
        raw_redirect = getpass.getpass("Paste full FYERS redirect URL (input hidden): ").strip()
    except (EOFError, KeyboardInterrupt):
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": "InvalidArguments",
                    "message": "Authorization exchange cancelled or no redirect URL provided.",
                }
            ),
            file=sys.stderr,
        )
        return 1

    if not raw_redirect:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": "InvalidArguments",
                    "message": "Redirect URL must not be empty.",
                }
            ),
            file=sys.stderr,
        )
        return 1

    all_secrets = (*base_secrets, *_extract_redirect_secrets(raw_redirect))
    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=all_secrets,
    )
    sanitizer = LogSanitizer(all_secrets)

    transport = HttpxTransport()
    try:
        auth = _build_fyers_auth_service(settings, transport)
        code_secret = auth.extract_auth_code_from_redirect(raw_redirect)
        all_secrets = (*all_secrets, code_secret.get_secret_value())
        configure_logging(
            level=settings.log_level,
            log_format=settings.log_format,
            execution_mode=settings.execution_mode.value,
            secrets=all_secrets,
        )
        sanitizer = LogSanitizer(all_secrets)
        state = auth.exchange_auth_code(code_secret)
    except IngestionError as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    finally:
        transport.close()

    print(
        json.dumps(
            {
                "status": "ok",
                "auth_state": state.model_dump(mode="json"),
                "token_file": str(settings.fyers_token_file),
            },
            indent=2,
        )
    )
    return 0


def _run_fyers_auth_status(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=settings.get_secret_values(),
    )

    transport = HttpxTransport()
    try:
        auth = _build_fyers_auth_service(settings, transport)
        state = auth.auth_state()
    finally:
        transport.close()

    print(
        json.dumps(
            {
                "status": "ok",
                "auth_state": state.model_dump(mode="json"),
                "token_file": str(settings.fyers_token_file),
            },
            indent=2,
        )
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "version":
        return _run_version()
    if args.command == "health-check":
        return _run_health_check(config_file=args.config, env_file=args.env_file)
    if args.command == "fyers-auth-url":
        return _run_fyers_auth_url(config_file=args.config, env_file=args.env_file)
    if args.command == "fyers-exchange-auth":
        return _run_fyers_exchange_auth(config_file=args.config, env_file=args.env_file)
    if args.command == "fyers-auth-status":
        return _run_fyers_auth_status(config_file=args.config, env_file=args.env_file)
    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
