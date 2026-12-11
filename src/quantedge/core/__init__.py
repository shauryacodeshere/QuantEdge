"""Core application primitives: configuration, execution modes, and structured logging.

Dependency boundaries:
- May depend only on the Python standard library and validated config libraries (Pydantic).
- Must NOT import domain-specific trading, broker, ingestion, or ML modules.
"""

from quantedge.core.config import (
    AppSettings,
    Environment,
    ExchangeCode,
    ExecutionMode,
    FyersPlan,
    LogFormat,
    LogLevel,
    ParquetCompression,
    load_settings,
)
from quantedge.core.exceptions import (
    ConfigurationError,
    QuantEdgeError,
    UnsafeExecutionModeError,
)
from quantedge.core.logging import configure_logging

__all__ = [
    "AppSettings",
    "ConfigurationError",
    "Environment",
    "ExchangeCode",
    "ExecutionMode",
    "FyersPlan",
    "LogFormat",
    "LogLevel",
    "ParquetCompression",
    "QuantEdgeError",
    "UnsafeExecutionModeError",
    "configure_logging",
    "load_settings",
]
