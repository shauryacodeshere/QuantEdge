"""Unit tests for the minimal Phase 0 CLI."""

from __future__ import annotations

import importlib.metadata
import json
from pathlib import Path

import pytest

from quantedge import __version__
from quantedge.cli import main


@pytest.mark.unit
def test_cli_version_outputs_json(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main(["version"])
    assert exit_code == 0
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert payload["name"] == "quantedge"
    assert payload["version"] == "0.2.0"
    assert payload["version"] == __version__
    assert importlib.metadata.version("quantedge") == "0.2.0"
    assert payload["phase"] == "phase-0-foundation"


@pytest.mark.unit
def test_cli_health_check_succeeds_without_broker_contact(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("QUANTEDGE_EXECUTION_MODE", raising=False)
    config_path = tmp_path / "research.toml"
    config_path.write_text('execution_mode = "research"\n', encoding="utf-8")

    exit_code = main(
        ["health-check", "--config", str(config_path), "--env-file", str(tmp_path / "missing.env")]
    )
    assert exit_code == 0
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert payload["status"] == "ok"
    assert payload["version"] == "0.2.0"
    assert payload["settings"]["execution_mode"] == "research"
    assert payload["checks"]["broker_connectivity_checked"] is False
    assert payload["checks"]["market_data_verified"] is False


@pytest.mark.unit
def test_cli_health_check_blocks_live_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("QUANTEDGE_EXECUTION_MODE", "live")
    exit_code = main(["health-check", "--env-file", str(tmp_path / "missing.env")])
    assert exit_code == 2
    captured = capsys.readouterr()
    payload = json.loads(captured.err)
    assert payload["status"] == "unhealthy"
    assert payload["error_type"] == "UnsafeExecutionModeError"
    assert payload["broker_connectivity_checked"] is False
