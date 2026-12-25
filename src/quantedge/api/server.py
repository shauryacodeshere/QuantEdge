"""Local API CLI entry point. Optional web imports remain lazy."""

import json
import sys
from pathlib import Path

from quantedge.api.services import validate_research_settings
from quantedge.core.config import load_settings
from quantedge.core.exceptions import ConfigurationError, UnsafeExecutionModeError


def _fail(code: str) -> int:
    print(json.dumps({"error": code}), file=sys.stderr)
    return 2


def serve(
    *,
    host: str,
    port: int,
    alert_store: Path | None,
    experiment_registry: Path | None = None,
    model_registry: Path | None = None,
    config_file: Path | None,
    env_file: Path | None,
) -> int:
    if host not in ("127.0.0.1", "::1") or not 1 <= port <= 65535:
        return _fail("loopback_host_and_valid_port_required")
    try:
        settings = load_settings(config_file=config_file, env_file=env_file)
        validate_research_settings(settings)
    except (ConfigurationError, UnsafeExecutionModeError, ValueError):
        return _fail("research_configuration_required")
    try:
        import uvicorn

        from quantedge.api.app import create_app
    except ModuleNotFoundError:
        print(
            json.dumps({"error": "api_extra_required", "install": "uv sync --extra api"}),
            file=sys.stderr,
        )
        return 2
    uvicorn.run(
        create_app(
            settings,
            alert_store=alert_store,
            experiment_registry=experiment_registry,
            model_registry=model_registry,
        ),
        host=host,
        port=port,
        proxy_headers=False,
        access_log=False,
        ws="none",
    )
    return 0
