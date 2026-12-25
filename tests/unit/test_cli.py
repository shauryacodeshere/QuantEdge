"""Unit tests for the minimal Phase 0 CLI."""

from __future__ import annotations

import getpass
import importlib.metadata
import json
import stat
from pathlib import Path
from typing import Any

import pytest

from quantedge import __version__
from quantedge.cli import main
from quantedge.ingestion import HttpResponse


@pytest.mark.unit
def test_cli_version_outputs_json(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main(["version"])
    assert exit_code == 0
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert payload["name"] == "quantedge"
    assert payload["version"] == "0.11.0"
    assert payload["version"] == __version__
    assert importlib.metadata.version("quantedge") == "0.11.0"
    assert payload["phase"] == "phase-6a4-verified-synthetic-operational-monitoring-and-safeguards"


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
    assert payload["version"] == "0.11.0"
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


@pytest.mark.unit
def test_cli_fyers_auth_status_and_url_never_expose_secret_key(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("QUANTEDGE_FYERS_APP_ID", "DUMMYAPP10-100")
    monkeypatch.setenv("QUANTEDGE_FYERS_SECRET_KEY", "DUMMY_SUPER_SECRET_KEY_XYZ")
    monkeypatch.setenv(
        "QUANTEDGE_FYERS_REDIRECT_URI",
        "https://trade.fyers.in/api-login/redirect-uri/index.html",
    )
    monkeypatch.setenv("QUANTEDGE_FYERS_TOKEN_FILE", str(tmp_path / "fyers_token.json"))

    assert main(["fyers-auth-status", "--env-file", str(tmp_path / "missing.env")]) == 0
    status_out = json.loads(capsys.readouterr().out)
    assert status_out["auth_state"]["status"] == "UNAUTHENTICATED"
    assert "DUMMY_SUPER_SECRET_KEY_XYZ" not in json.dumps(status_out)

    assert main(["fyers-auth-url", "--env-file", str(tmp_path / "missing.env")]) == 0
    url_out = json.loads(capsys.readouterr().out)
    assert url_out["authorization_url"].startswith(
        "https://api-t1.fyers.in/api/v3/generate-authcode"
    )
    assert "state" not in url_out
    assert "expires_at_utc" in url_out
    assert "hidden input" in url_out["instructions"]
    assert "DUMMY_SUPER_SECRET_KEY_XYZ" not in json.dumps(url_out)


@pytest.mark.unit
def test_cli_fyers_exchange_auth_uses_hidden_input_and_single_use_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    token_path = tmp_path / "secrets" / "fyers_token.json"
    redirect_uri = "https://trade.fyers.in/api-login/redirect-uri/index.html"
    monkeypatch.setenv("QUANTEDGE_FYERS_APP_ID", "DUMMYAPP10-100")
    monkeypatch.setenv("QUANTEDGE_FYERS_SECRET_KEY", "DUMMY_SUPER_SECRET_KEY_XYZ")
    monkeypatch.setenv("QUANTEDGE_FYERS_REDIRECT_URI", redirect_uri)
    monkeypatch.setenv("QUANTEDGE_FYERS_TOKEN_FILE", str(token_path))

    # Removed CLI flags for secrets must fail argparse validation
    with pytest.raises(SystemExit):
        main(["fyers-exchange-auth", "--code", "DUMMY_CODE_IN_ARGV"])
    with pytest.raises(SystemExit):
        main(["fyers-exchange-auth", "--redirect-url", f"{redirect_uri}?auth_code=DUMMY"])
    capsys.readouterr()

    # Step 1: generate authorization URL and persist pending CSRF state
    assert main(["fyers-auth-url", "--env-file", str(tmp_path / "missing.env")]) == 0
    url_out = json.loads(capsys.readouterr().out)
    auth_url = str(url_out["authorization_url"])
    state_param = next(
        part.split("=", 1)[1]
        for part in auth_url.split("?", 1)[1].split("&")
        if part.startswith("state=")
    )

    dummy_auth_code = "DUMMY_HIDDEN_AUTH_CODE_777"
    dummy_access_token = "DUMMY_EXCHANGED_ACCESS_TOKEN_888"
    redirect_input = f"{redirect_uri}?s=ok&code=200&auth_code={dummy_auth_code}&state={state_param}"

    class _StubTransport:
        def request(
            self,
            method: str,
            url: str,
            *,
            headers: Any = None,
            params: Any = None,
            json_body: Any = None,
            timeout_s: float = 15.0,
        ) -> HttpResponse:
            return HttpResponse(
                status_code=200,
                headers={"content-type": "application/json"},
                body_text=json.dumps(
                    {
                        "s": "ok",
                        "code": 200,
                        "message": "",
                        "access_token": dummy_access_token,
                    }
                ),
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("quantedge.cli.HttpxTransport", lambda: _StubTransport())
    monkeypatch.setattr(getpass, "getpass", lambda prompt="": redirect_input)

    assert main(["fyers-exchange-auth", "--env-file", str(tmp_path / "missing.env")]) == 0
    exchange_cap = capsys.readouterr()
    exchange_out = json.loads(exchange_cap.out)
    assert exchange_out["status"] == "ok"
    assert exchange_out["auth_state"]["status"] == "AUTHENTICATED"
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600

    combined_output = exchange_cap.out + exchange_cap.err
    for secret in (
        "DUMMY_SUPER_SECRET_KEY_XYZ",
        dummy_auth_code,
        dummy_access_token,
        redirect_input,
    ):
        assert secret not in combined_output

    # Replay of same hidden redirect URL must fail because single-use state was consumed
    assert main(["fyers-exchange-auth", "--env-file", str(tmp_path / "missing.env")]) == 1
    replay_cap = capsys.readouterr()
    replay_err = json.loads(replay_cap.err)
    assert replay_err["status"] == "error"
    assert replay_err["error_type"] == "ProviderAuthenticationError"
    assert dummy_auth_code not in replay_cap.err
    assert redirect_input not in replay_cap.err
