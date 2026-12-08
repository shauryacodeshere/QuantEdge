"""Unit and regression tests for recursive structured logging and secret redaction."""

from __future__ import annotations

import io
import json
import logging

import pytest
from pydantic import SecretStr

from quantedge.core.config import LogFormat, LogLevel
from quantedge.core.logging import configure_logging


class _SensitiveReprObject:
    def __init__(self, payload: str) -> None:
        self._payload = payload

    def __str__(self) -> str:
        return f"Wrapper({self._payload})"


@pytest.mark.unit
def test_json_logging_redacts_secrets_and_nested_sensitive_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = io.StringIO()
    monkeypatch.setattr("sys.stderr", stream)

    dummy_secret = "dummy-app-secret-123"
    logger = configure_logging(
        level=LogLevel.INFO,
        log_format=LogFormat.JSON,
        execution_mode="research",
        secrets=(dummy_secret,),
        logger_name="quantedge.test.json",
    )
    logger.info(
        "Attempting connection with secret %s",
        dummy_secret,
        extra={
            "api_key": "dummy-api-key",
            "nested": {
                "auth": {"access_token": "dummy-nested-token"},
                "items": [{"client_secret": "dummy-item-secret"}, {"symbol": "RELIANCE"}],
                "tuple_vals": ("safe", {"password": "dummy-tuple-password"}),
            },
            "secret_obj": SecretStr("dummy-pydantic-secret"),
            "custom_obj": _SensitiveReprObject(dummy_secret),
            "safe_metric": 42,
            "author": "quant_researcher",
        },
    )

    output = stream.getvalue().strip()
    parsed = json.loads(output)
    assert parsed["level"] == "INFO"
    assert parsed["execution_mode"] == "research"
    assert dummy_secret not in output
    assert "dummy-api-key" not in output
    assert "dummy-nested-token" not in output
    assert "dummy-item-secret" not in output
    assert "dummy-tuple-password" not in output
    assert "dummy-pydantic-secret" not in output
    assert "[REDACTED]" in parsed["message"]
    assert parsed["context"]["api_key"] == "[REDACTED]"
    assert parsed["context"]["nested"]["auth"] == "[REDACTED]"
    assert parsed["context"]["nested"]["items"][0]["client_secret"] == "[REDACTED]"
    assert parsed["context"]["nested"]["items"][1]["symbol"] == "RELIANCE"
    assert parsed["context"]["nested"]["tuple_vals"][1]["password"] == "[REDACTED]"
    assert parsed["context"]["secret_obj"] == "[REDACTED]"
    assert parsed["context"]["custom_obj"] == "Wrapper([REDACTED])"
    assert parsed["context"]["safe_metric"] == 42
    assert parsed["context"]["author"] == "quant_researcher"


@pytest.mark.unit
def test_mapping_args_auth_headers_and_urls_are_redacted_in_json_and_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_secret = "dummy-bearer-xyz-789"
    url = "https://api.example.com/oauth?auth_code=dummycode123&symbol=NIFTY&api_key=dummyk99"
    header_msg = "Request failed Authorization: Bearer dummy.jwt.token for %(endpoint)s"

    for fmt, name in (
        (LogFormat.JSON, "quantedge.test.patterns.json"),
        (LogFormat.TEXT, "quantedge.test.patterns.text"),
    ):
        stream = io.StringIO()
        monkeypatch.setattr("sys.stderr", stream)
        logger = configure_logging(
            level=LogLevel.INFO,
            log_format=fmt,
            execution_mode="research",
            secrets=(dummy_secret,),
            logger_name=name,
        )
        logger.info(header_msg, {"endpoint": url, "token": dummy_secret})
        output = stream.getvalue()
        assert "dummy.jwt.token" not in output
        assert "dummycode123" not in output
        assert "dummyk99" not in output
        assert dummy_secret not in output
        assert "symbol=NIFTY" in output
        assert "Authorization: [REDACTED]" in output


@pytest.mark.unit
def test_exception_tracebacks_redact_secrets_and_bearer_tokens_in_both_formats(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_secret = 'dummy"escaped\\secret-456'

    for fmt, name in (
        (LogFormat.JSON, "quantedge.test.exc.json"),
        (LogFormat.TEXT, "quantedge.test.exc.text"),
    ):
        stream = io.StringIO()
        monkeypatch.setattr("sys.stderr", stream)
        logger = configure_logging(
            level=LogLevel.ERROR,
            log_format=fmt,
            execution_mode="research",
            secrets=(dummy_secret,),
            logger_name=name,
        )
        try:
            raise RuntimeError(
                f"Auth error key={dummy_secret} Bearer dummy.trace.token "
                "https://broker.example/cb?access_token=dummyacctok&symbol=INFY"
            )
        except RuntimeError:
            logger.exception("Broker call failed")

        output = stream.getvalue()
        assert dummy_secret not in output
        assert 'dummy\\"escaped\\\\secret-456' not in output
        assert "dummy.trace.token" not in output
        assert "dummyacctok" not in output
        assert "symbol=INFY" in output
        assert "[REDACTED]" in output


@pytest.mark.unit
def test_logger_name_and_execution_mode_redact_secrets_in_json_and_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_secret = "dummy-logger-secret-999"
    dummy_mode_secret = "dummy-mode-token-888"

    for fmt in (LogFormat.JSON, LogFormat.TEXT):
        stream = io.StringIO()
        monkeypatch.setattr("sys.stderr", stream)
        logger = configure_logging(
            level=LogLevel.INFO,
            log_format=fmt,
            execution_mode=f"research-{dummy_mode_secret}",
            secrets=(dummy_secret, dummy_mode_secret),
            logger_name=f"quantedge.{dummy_secret}.adapter",
        )
        logger.info("Status check ok")
        output = stream.getvalue()
        assert dummy_secret not in output
        assert dummy_mode_secret not in output
        assert "[REDACTED]" in output
        assert "Status check ok" in output


class _FailingStrObject:
    def __init__(self, secret: str) -> None:
        self._secret = secret

    def __str__(self) -> str:
        raise RuntimeError(f"boom with {self._secret}")


@pytest.mark.unit
def test_format_failures_do_not_leak_secrets_and_preserve_normal_formatting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_secret = "dummy-format-fail-secret-777"

    for fmt, name in (
        (LogFormat.JSON, "quantedge.test.fmtfail.json"),
        (LogFormat.TEXT, "quantedge.test.fmtfail.text"),
    ):
        stream = io.StringIO()
        monkeypatch.setattr("sys.stderr", stream)
        logger = configure_logging(
            level=LogLevel.INFO,
            log_format=fmt,
            execution_mode="research",
            secrets=(dummy_secret,),
            logger_name=name,
        )
        # Normal numeric and string formatting must remain intact.
        logger.info("Qty=%d Price=%.2f Symbol=%s", 25, 123.45, "NIFTY")
        logger.info("Leg=%(sym)s Ratio=%(ratio)d", {"sym": "RELIANCE", "ratio": 2})

        # Mismatched format specifiers and failing __str__ must never dump raw records.
        logger.info("Invalid int=%d secret=%s", "not-an-int", dummy_secret)
        logger.info("Unprintable=%s", _FailingStrObject(dummy_secret))

        output = stream.getvalue()
        assert "Qty=25 Price=123.45 Symbol=NIFTY" in output
        assert "Leg=RELIANCE Ratio=2" in output
        assert "--- Logging error ---" not in output
        assert dummy_secret not in output
        assert "[REDACTED]" in output


@pytest.mark.unit
def test_configure_logging_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = io.StringIO()
    monkeypatch.setattr("sys.stderr", stream)

    configure_logging(
        level=LogLevel.DEBUG,
        log_format=LogFormat.TEXT,
        logger_name="quantedge.test.idempotent",
    )
    logger = configure_logging(
        level=LogLevel.INFO,
        log_format=LogFormat.TEXT,
        logger_name="quantedge.test.idempotent",
    )
    assert len(logger.handlers) == 1
    assert logger.level == logging.INFO
