"""Structured, secret-safe logging configuration for QuantEdge.

Defense-in-depth notice:
- Log redaction mitigates accidental leakage of configured secrets, authorization headers,
  bearer tokens, and sensitive URL query parameters across nested contexts and tracebacks.
- Redaction does NOT guarantee protection of arbitrary unknown credentials. Authentication
  payloads, raw tokens, and sensitive broker/API responses must never be passed to loggers.
"""

from __future__ import annotations

import json
import logging
import re
import sys
import urllib.parse
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from pydantic import SecretStr

from quantedge.core.config import LogFormat, LogLevel

_REDACTED = "[REDACTED]"
_MAX_SANITIZE_DEPTH = 16

_SENSITIVE_KEY_SUBSTRINGS = (
    "secret",
    "token",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "app_id",
    "credential",
    "authorization",
    "private_key",
    "cookie",
    "signature",
    "appidhash",
    "app_id_hash",
)
_SENSITIVE_KEY_EXACT_TOKENS = frozenset({"auth", "bearer", "sig"})

_SENSITIVE_QUERY_PARAMS = frozenset(
    {
        "token",
        "access_token",
        "refresh_token",
        "auth_token",
        "code",
        "auth_code",
        "secret",
        "client_secret",
        "api_key",
        "apikey",
        "key",
        "password",
        "passwd",
        "signature",
        "sig",
        "session",
        "session_id",
        "app_id",
        "authorization",
        "credential",
    }
)

_AUTH_HEADER_PATTERN = re.compile(
    r"(?i)(\bauthorization\b\s*[:=]\s*['\"]?)"
    r"(?:(?:bearer|basic|token|digest|apikey)\s+[^\s,'\";\}]+|[^\s,'\";\}]+)"
)
_BEARER_TOKEN_PATTERN = re.compile(r"(?i)\b(bearer|basic|token)\s+[A-Za-z0-9\-._~+/]+=*")
_URL_QUERY_PARAM_PATTERN = re.compile(r"([?&])([A-Za-z0-9_.\-]+)=([^&#\s\"']+)")
_URL_USERINFO_PATTERN = re.compile(r"(https?://)([^:/\s@]+):([^@/\s]+)@")

_STANDARD_LOG_ATTRS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys())


def _is_sensitive_key(key: object) -> bool:
    """Return True if a mapping/attribute key name denotes sensitive data."""
    lowered = str(key).strip().lower()
    if any(marker in lowered for marker in _SENSITIVE_KEY_SUBSTRINGS):
        return True
    tokens = re.split(r"[^a-z0-9]+", lowered)
    return any(tok in _SENSITIVE_KEY_EXACT_TOKENS for tok in tokens)


def _expand_secret_variants(secrets: Sequence[str]) -> tuple[str, ...]:
    """Build raw, JSON-escaped, and URL-encoded variants of known secrets."""
    variants: set[str] = set()
    for secret in secrets:
        if not secret:
            continue
        variants.add(secret)
        json_escaped = json.dumps(secret, ensure_ascii=True)[1:-1]
        if json_escaped:
            variants.add(json_escaped)
        url_quoted = urllib.parse.quote(secret, safe="")
        if url_quoted:
            variants.add(url_quoted)
        url_quoted_plus = urllib.parse.quote_plus(secret)
        if url_quoted_plus:
            variants.add(url_quoted_plus)
    return tuple(sorted(variants, key=len, reverse=True))


class LogSanitizer:
    """Reusable recursive sanitizer for strings, structured objects, and tracebacks."""

    def __init__(self, secrets: Sequence[str] = ()) -> None:
        self._secret_variants: tuple[str, ...] = _expand_secret_variants(secrets)

    def sanitize_text(self, text: str) -> str:
        """Redact known secret variants, auth headers, bearer tokens, and URL secrets."""
        sanitized = text
        for variant in self._secret_variants:
            if variant in sanitized:
                sanitized = sanitized.replace(variant, _REDACTED)

        sanitized = _URL_USERINFO_PATTERN.sub(rf"\1{_REDACTED}:{_REDACTED}@", sanitized)
        sanitized = _AUTH_HEADER_PATTERN.sub(rf"\1{_REDACTED}", sanitized)
        sanitized = _BEARER_TOKEN_PATTERN.sub(lambda m: f"{m.group(1)} {_REDACTED}", sanitized)
        sanitized = _URL_QUERY_PARAM_PATTERN.sub(self._redact_query_param, sanitized)
        return sanitized

    @staticmethod
    def _redact_query_param(match: re.Match[str]) -> str:
        prefix, param_name, param_value = match.group(1), match.group(2), match.group(3)
        if param_name.lower() in _SENSITIVE_QUERY_PARAMS or _is_sensitive_key(param_name):
            return f"{prefix}{param_name}={_REDACTED}"
        return f"{prefix}{param_name}={param_value}"

    def sanitize_value(
        self,
        value: Any,
        *,
        depth: int = 0,
        seen: set[int] | None = None,
    ) -> Any:
        """Recursively sanitize nested mappings, sequences, SecretStr, and objects."""
        if depth > _MAX_SANITIZE_DEPTH:
            return _REDACTED
        if isinstance(value, SecretStr):
            return _REDACTED
        if value is None or isinstance(value, bool | int | float):
            return value
        if isinstance(value, str):
            return self.sanitize_text(value)
        if isinstance(value, bytes | bytearray):
            return self.sanitize_text(bytes(value).decode("utf-8", errors="replace"))

        active_seen = set() if seen is None else seen

        if isinstance(value, Mapping):
            obj_id = id(value)
            if obj_id in active_seen:
                return "[CIRCULAR_REF]"
            active_seen.add(obj_id)
            try:
                sanitized_dict: dict[str, Any] = {}
                for k, v in value.items():
                    safe_key = self.sanitize_text(str(k))
                    if _is_sensitive_key(k):
                        sanitized_dict[safe_key] = _REDACTED
                    else:
                        sanitized_dict[safe_key] = self.sanitize_value(
                            v, depth=depth + 1, seen=active_seen
                        )
                return sanitized_dict
            finally:
                active_seen.discard(obj_id)

        if isinstance(value, list):
            obj_id = id(value)
            if obj_id in active_seen:
                return ["[CIRCULAR_REF]"]
            active_seen.add(obj_id)
            try:
                return [
                    self.sanitize_value(item, depth=depth + 1, seen=active_seen) for item in value
                ]
            finally:
                active_seen.discard(obj_id)

        if isinstance(value, tuple):
            return tuple(
                self.sanitize_value(item, depth=depth + 1, seen=active_seen) for item in value
            )

        if isinstance(value, set | frozenset):
            return [self.sanitize_value(item, depth=depth + 1, seen=active_seen) for item in value]

        try:
            rendered = str(value)
        except Exception as exc:
            return f"<unprintable {type(value).__name__}: {type(exc).__name__}>"
        return self.sanitize_text(rendered)


def _safe_get_message(record: logging.LogRecord, sanitizer: LogSanitizer) -> str:
    """Format `record.getMessage()` safely without leaking unsanitized args on failure."""
    try:
        return sanitizer.sanitize_text(record.getMessage())
    except Exception as exc:
        safe_msg = sanitizer.sanitize_text(str(record.msg))
        safe_args = sanitizer.sanitize_value(record.args)
        return sanitizer.sanitize_text(
            f"{safe_msg} [format_error={type(exc).__name__}; args={safe_args!r}]"
        )


def _safe_format_exception(
    formatter: logging.Formatter,
    record: logging.LogRecord,
    sanitizer: LogSanitizer,
) -> str | None:
    """Format `exc_info` safely and redact secrets in the traceback."""
    if not record.exc_info:
        return None
    try:
        return sanitizer.sanitize_text(formatter.formatException(record.exc_info))
    except Exception as exc:
        return f"[exception_format_error={type(exc).__name__}]"


class SecretRedactingFilter(logging.Filter):
    """Redact known secrets and sensitive structured fields on LogRecord objects."""

    def __init__(self, secrets: Sequence[str] = (), sanitizer: LogSanitizer | None = None) -> None:
        super().__init__()
        self._sanitizer = sanitizer if sanitizer is not None else LogSanitizer(secrets=secrets)

    def filter(self, record: logging.LogRecord) -> bool:
        """Sanitize record message, arguments, and nested extra attributes."""
        if isinstance(record.msg, str):
            record.msg = self._sanitizer.sanitize_text(record.msg)
        else:
            record.msg = self._sanitizer.sanitize_value(record.msg)

        if record.args:
            if isinstance(record.args, Mapping):
                record.args = self._sanitizer.sanitize_value(record.args)
            elif isinstance(record.args, tuple):
                record.args = tuple(self._sanitizer.sanitize_value(arg) for arg in record.args)

        for key in list(record.__dict__.keys()):
            if key in _STANDARD_LOG_ATTRS:
                continue
            if _is_sensitive_key(key):
                record.__dict__[key] = _REDACTED
            else:
                record.__dict__[key] = self._sanitizer.sanitize_value(record.__dict__[key])
        return True


class JsonLogFormatter(logging.Formatter):
    """Single-line JSON log formatter with UTC timestamps and traceback sanitization."""

    def __init__(
        self,
        execution_mode: str = "research",
        sanitizer: LogSanitizer | None = None,
    ) -> None:
        super().__init__()
        self._execution_mode = execution_mode
        self._sanitizer = sanitizer if sanitizer is not None else LogSanitizer()

    def format(self, record: logging.LogRecord) -> str:
        """Serialize a LogRecord into a sanitized JSON line."""
        timestamp = datetime.fromtimestamp(record.created, tz=UTC).isoformat()
        try:
            message = _safe_get_message(record, self._sanitizer)
            payload: dict[str, Any] = {
                "timestamp": timestamp,
                "level": self._sanitizer.sanitize_text(record.levelname),
                "logger": self._sanitizer.sanitize_text(record.name),
                "execution_mode": self._sanitizer.sanitize_text(self._execution_mode),
                "message": message,
            }

            extras: dict[str, Any] = {}
            for key, value in record.__dict__.items():
                if key in _STANDARD_LOG_ATTRS or key == "message":
                    continue
                safe_key = self._sanitizer.sanitize_text(key)
                if _is_sensitive_key(key):
                    extras[safe_key] = _REDACTED
                else:
                    extras[safe_key] = self._sanitizer.sanitize_value(value)
            if extras:
                payload["context"] = extras

            formatted_exc = _safe_format_exception(self, record, self._sanitizer)
            if formatted_exc is not None:
                payload["exception"] = formatted_exc
            if record.stack_info:
                payload["stack"] = self._sanitizer.sanitize_text(
                    self.formatStack(record.stack_info)
                )

            serialized = json.dumps(payload, default=str, ensure_ascii=True)
            return self._sanitizer.sanitize_text(serialized)
        except Exception as exc:
            fallback = {
                "timestamp": timestamp,
                "level": "ERROR",
                "logger": self._sanitizer.sanitize_text(record.name),
                "execution_mode": self._sanitizer.sanitize_text(self._execution_mode),
                "message": f"[logging_format_error={type(exc).__name__}]",
            }
            return self._sanitizer.sanitize_text(json.dumps(fallback, ensure_ascii=True))


class TextLogFormatter(logging.Formatter):
    """Readable text formatter with UTC timestamps and traceback sanitization."""

    def __init__(
        self,
        execution_mode: str = "research",
        sanitizer: LogSanitizer | None = None,
    ) -> None:
        super().__init__()
        self._execution_mode = execution_mode
        self._sanitizer = sanitizer if sanitizer is not None else LogSanitizer()

    def format(self, record: logging.LogRecord) -> str:
        """Format a LogRecord as sanitized plain structured text."""
        timestamp = datetime.fromtimestamp(record.created, tz=UTC).isoformat()
        try:
            message = _safe_get_message(record, self._sanitizer)
            safe_mode = self._sanitizer.sanitize_text(self._execution_mode)
            safe_logger = self._sanitizer.sanitize_text(record.name)
            safe_level = self._sanitizer.sanitize_text(record.levelname)
            lines = [
                f"{timestamp} | {safe_level:<8} | mode={safe_mode} | {safe_logger} | {message}"
            ]
            formatted_exc = _safe_format_exception(self, record, self._sanitizer)
            if formatted_exc is not None:
                lines.append(formatted_exc)
            if record.stack_info:
                lines.append(self._sanitizer.sanitize_text(self.formatStack(record.stack_info)))
            return self._sanitizer.sanitize_text("\n".join(lines))
        except Exception as exc:
            safe_mode = self._sanitizer.sanitize_text(self._execution_mode)
            safe_logger = self._sanitizer.sanitize_text(record.name)
            return self._sanitizer.sanitize_text(
                f"{timestamp} | ERROR    | mode={safe_mode} | {safe_logger} | "
                f"[logging_format_error={type(exc).__name__}]"
            )


class _SafeStreamHandler(logging.StreamHandler[Any]):
    """StreamHandler that never dumps unsanitized LogRecord payloads on handler error."""

    def __init__(self, stream: Any, sanitizer: LogSanitizer) -> None:
        super().__init__(stream=stream)
        self._sanitizer = sanitizer

    def handleError(self, record: logging.LogRecord) -> None:  # noqa: N802
        """Write a sanitized minimal error notice instead of raw record attributes."""
        if not logging.raiseExceptions or self.stream is None:
            return
        safe_logger = self._sanitizer.sanitize_text(record.name)
        try:
            self.stream.write(f"Logging error in logger '{safe_logger}': [record suppressed]\n")
            self.flush()
        except OSError:
            pass


def configure_logging(
    *,
    level: LogLevel = LogLevel.INFO,
    log_format: LogFormat = LogFormat.JSON,
    execution_mode: str = "research",
    secrets: Sequence[str] = (),
    logger_name: str = "quantedge",
) -> logging.Logger:
    """Configure and return the application logger without duplicating handlers."""
    logger = logging.getLogger(logger_name)
    logger.setLevel(getattr(logging, level.value))
    logger.propagate = False

    # Replace existing handlers cleanly so repeated configuration calls stay idempotent.
    for existing in list(logger.handlers):
        logger.removeHandler(existing)
        existing.close()

    sanitizer = LogSanitizer(secrets=secrets)
    handler = _SafeStreamHandler(stream=sys.stderr, sanitizer=sanitizer)
    handler.setLevel(getattr(logging, level.value))
    handler.addFilter(SecretRedactingFilter(sanitizer=sanitizer))
    formatter: logging.Formatter = (
        JsonLogFormatter(execution_mode=execution_mode, sanitizer=sanitizer)
        if log_format == LogFormat.JSON
        else TextLogFormatter(execution_mode=execution_mode, sanitizer=sanitizer)
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger
