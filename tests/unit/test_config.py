"""Unit and regression tests for immutable configuration and execution-mode safety."""

from __future__ import annotations

import traceback
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError

from quantedge.core.config import (
    AppSettings,
    Environment,
    ExchangeCode,
    ExecutionMode,
    LogFormat,
    LogLevel,
    load_settings,
)
from quantedge.core.exceptions import ConfigurationError, UnsafeExecutionModeError


@pytest.mark.unit
def test_default_settings_are_safe_research_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    for var in (
        "QUANTEDGE_ENVIRONMENT",
        "QUANTEDGE_EXECUTION_MODE",
        "QUANTEDGE_CONFIG_FILE",
        "QUANTEDGE_LOG_LEVEL",
        "QUANTEDGE_LOG_FORMAT",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = load_settings(env_file=None)
    assert settings.environment == Environment.LOCAL
    assert settings.execution_mode == ExecutionMode.RESEARCH
    assert settings.default_exchange == ExchangeCode.NSE
    assert settings.timezone == "Asia/Kolkata"
    assert settings.log_level == LogLevel.INFO
    assert settings.log_format == LogFormat.JSON


@pytest.mark.unit
def test_settings_are_immutable_and_reject_bypass_mutation() -> None:
    settings = AppSettings()

    with pytest.raises(ValidationError, match="frozen"):
        settings.execution_mode = ExecutionMode.LIVE  # type: ignore[misc]

    with pytest.raises(ValidationError, match="disabled during Phase 0"):
        settings.model_copy(update={"execution_mode": ExecutionMode.LIVE})

    with pytest.raises(ValidationError, match="disabled during Phase 0"):
        settings.model_copy(update={"execution_mode": "live"})

    with pytest.raises(ConfigurationError, match="prohibited"):
        AppSettings.model_construct(execution_mode=ExecutionMode.LIVE)


@pytest.mark.unit
def test_live_execution_mode_is_rejected_on_direct_instantiation() -> None:
    with pytest.raises(ValidationError, match="disabled during Phase 0"):
        AppSettings(execution_mode=ExecutionMode.LIVE)


@pytest.mark.unit
def test_live_execution_mode_is_rejected_from_env_dotenv_and_toml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QUANTEDGE_EXECUTION_MODE", "live")
    with pytest.raises(UnsafeExecutionModeError, match="disabled during Phase 0"):
        load_settings(env_file=None)

    monkeypatch.delenv("QUANTEDGE_EXECUTION_MODE")
    env_path = tmp_path / ".env"
    env_path.write_text('QUANTEDGE_EXECUTION_MODE="live" # comment\n', encoding="utf-8")
    with pytest.raises(UnsafeExecutionModeError, match="disabled during Phase 0"):
        load_settings(env_file=env_path)

    toml_path = tmp_path / "unsafe.toml"
    toml_path.write_text('execution_mode = "live"\n', encoding="utf-8")
    with pytest.raises(UnsafeExecutionModeError, match="disabled during Phase 0"):
        load_settings(config_file=toml_path, env_file=None)


@pytest.mark.unit
def test_env_overrides_dotenv_and_toml_precedence_with_dotenv_edge_cases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    toml_path = tmp_path / "research.toml"
    toml_path.write_text(
        'environment = "dev"\nexecution_mode = "backtest"\nlog_level = "WARNING"\n',
        encoding="utf-8",
    )
    env_path = tmp_path / ".env"
    env_path.write_text(
        "\n".join(
            [
                "# Leading comment",
                f'QUANTEDGE_CONFIG_FILE="{toml_path}" # inline comment',
                'QUANTEDGE_EXECUTION_MODE="paper" # quoted with comment',
                "quantedge_log_level='ERROR'",
                "QUANTEDGE_FYERS_APP_ID=",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("quantedge_log_level", "DEBUG")

    settings = load_settings(env_file=env_path)
    assert settings.environment == Environment.DEV
    assert settings.execution_mode == ExecutionMode.PAPER
    assert settings.log_level == LogLevel.DEBUG
    assert settings.config_file == toml_path
    assert settings.fyers_app_id is None


@pytest.mark.unit
def test_env_override_safely_overrides_live_toml_when_merged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    toml_path = tmp_path / "live_default.toml"
    toml_path.write_text('execution_mode = "live"\n', encoding="utf-8")
    monkeypatch.setenv("QUANTEDGE_EXECUTION_MODE", "research")

    settings = load_settings(config_file=toml_path, env_file=None)
    assert settings.execution_mode == ExecutionMode.RESEARCH


@pytest.mark.unit
def test_validation_and_toml_errors_do_not_leak_raw_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dummy_secret = "DUMMY_SENSITIVE_INPUT_TOKEN_98765"
    monkeypatch.setenv("QUANTEDGE_TIMEZONE", dummy_secret)

    with pytest.raises(ConfigurationError) as exc_info:
        load_settings(env_file=None)
    assert dummy_secret not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__suppress_context__ is True
    assert dummy_secret not in "".join(traceback.format_exception(exc_info.value))

    monkeypatch.delenv("QUANTEDGE_TIMEZONE")
    bad_toml = tmp_path / "bad.toml"
    bad_toml.write_text(f'unknown_secret = "{dummy_secret}"\n', encoding="utf-8")
    with pytest.raises(ConfigurationError) as toml_exc:
        load_settings(config_file=bad_toml, env_file=None)
    assert dummy_secret not in str(toml_exc.value)
    assert toml_exc.value.__cause__ is None
    assert toml_exc.value.__suppress_context__ is True
    assert dummy_secret not in "".join(traceback.format_exception(toml_exc.value))

    malformed_toml = tmp_path / "malformed.toml"
    malformed_toml.write_text(f'api_key = "{dummy_secret}\n', encoding="utf-8")
    with pytest.raises(ConfigurationError) as parse_exc:
        load_settings(config_file=malformed_toml, env_file=None)
    assert dummy_secret not in str(parse_exc.value)
    assert parse_exc.value.__cause__ is None
    assert parse_exc.value.__suppress_context__ is True
    assert dummy_secret not in "".join(traceback.format_exception(parse_exc.value))


@pytest.mark.unit
def test_direct_app_settings_validation_error_hides_raw_input() -> None:
    dummy_secret = "DUMMY_RAW_PYDANTIC_INPUT_12345"
    with pytest.raises(ValidationError) as exc_info:
        AppSettings(timezone=dummy_secret)
    assert dummy_secret not in str(exc_info.value)
    assert dummy_secret not in "".join(traceback.format_exception(exc_info.value))


@pytest.mark.unit
def test_invalid_timezone_and_missing_config_file_fail(tmp_path: Path) -> None:
    with pytest.raises(ValidationError, match="Invalid IANA timezone"):
        AppSettings(timezone="Mars/Olympus_Mons")

    with pytest.raises(ConfigurationError, match="not found"):
        load_settings(config_file=tmp_path / "missing.toml", env_file=None)


@pytest.mark.unit
def test_safe_summary_never_exposes_secret_values() -> None:
    settings = AppSettings(
        fyers_app_id=SecretStr("dummy-app-id-123"),
        fyers_secret_key=SecretStr("dummy-secret-key-456"),
    )
    summary = settings.safe_summary()
    serialized = str(summary)
    assert "dummy-app-id-123" not in serialized
    assert "dummy-secret-key-456" not in serialized
    assert summary["fyers_credentials_configured"] is True
    assert settings.get_secret_values() == ("dummy-app-id-123", "dummy-secret-key-456")


@pytest.mark.unit
def test_real_ingestion_and_archival_flags_fail_closed_in_phase_1c2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QUANTEDGE_INGESTION_ALLOW_REAL_PROVIDER_EXECUTION", "true")
    with pytest.raises(ConfigurationError, match=r"disabled in Phase 1C\.2"):
        load_settings(env_file=tmp_path / "missing.env")
    monkeypatch.delenv("QUANTEDGE_INGESTION_ALLOW_REAL_PROVIDER_EXECUTION", raising=False)

    monkeypatch.setenv("QUANTEDGE_INGESTION_ALLOW_REAL_PROVIDER_ARCHIVAL", "true")
    with pytest.raises(ConfigurationError, match=r"disabled in Phase 1C\.2"):
        load_settings(env_file=tmp_path / "missing.env")
