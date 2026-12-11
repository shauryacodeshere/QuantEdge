"""Validated application configuration and safe execution-mode management.

Security and immutability notes:
- `AppSettings` is frozen (`frozen=True`) after validation.
- Unvalidated construction APIs (`model_construct`, `object.__setattr__`, etc.) must
  never be used for operational settings. `model_construct` is blocked and `model_copy`
  always re-validates updated state.
- Future execution entry points (`execution`, `api`) must independently verify live
  authorization gates (phase readiness, owner sign-off, reconciliation state) rather than
  trusting a configuration object alone.
"""

from __future__ import annotations

import contextvars
import tomllib
from collections.abc import Mapping
from copy import deepcopy
from enum import StrEnum
from pathlib import Path
from typing import Any, Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, SecretStr, ValidationError, field_validator
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    SettingsError,
)

from quantedge.core.exceptions import ConfigurationError, UnsafeExecutionModeError

_TOML_SOURCE_DATA: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "_TOML_SOURCE_DATA", default=None
)


class Environment(StrEnum):
    """Deployment environment identifier."""

    LOCAL = "local"
    DEV = "dev"
    STAGING = "staging"
    PROD = "prod"


class ExecutionMode(StrEnum):
    """Runtime execution mode with strict safety boundaries."""

    RESEARCH = "research"
    BACKTEST = "backtest"
    PAPER = "paper"
    LIVE = "live"


class LogLevel(StrEnum):
    """Supported logging levels."""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogFormat(StrEnum):
    """Supported log output formats."""

    JSON = "json"
    TEXT = "text"


class ExchangeCode(StrEnum):
    """Supported Indian exchange identifiers."""

    NSE = "NSE"
    BSE = "BSE"


class FyersPlan(StrEnum):
    """FYERS API subscription tier governing rate-limit policies."""

    STANDARD = "standard"
    PRIME = "prime"


class ParquetCompression(StrEnum):
    """Supported Parquet compression codecs for historical warehouse storage."""

    ZSTD = "zstd"
    SNAPPY = "snappy"
    UNCOMPRESSED = "uncompressed"


class _TomlDictSettingsSource(PydanticBaseSettingsSource):
    """Settings source supplying parsed TOML defaults below env and dotenv precedence."""

    def __init__(self, settings_cls: type[BaseSettings], data: Mapping[str, Any]) -> None:
        super().__init__(settings_cls)
        self._data = dict(data)

    def get_field_value(self, field: Any, field_name: str) -> tuple[Any, str, bool]:
        return self._data.get(field_name), field_name, False

    def __call__(self) -> dict[str, Any]:
        return dict(self._data)


class _BootstrapConfigLocation(BaseSettings):
    """Minimal settings loader solely for resolving `QUANTEDGE_CONFIG_FILE` consistently.

    Uses the exact same `pydantic-settings` env and dotenv parsing rules (`case_sensitive=False`,
    `env_ignore_empty=True`, `python-dotenv` quoting and inline comments) as `AppSettings`.
    """

    model_config = SettingsConfigDict(
        env_prefix="QUANTEDGE_",
        env_file=None,
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
        env_ignore_empty=True,
        hide_input_in_errors=True,
    )

    config_file: Path | None = Field(default=None)

    @field_validator("config_file", mode="before")
    @classmethod
    def _blank_to_none(cls, value: Any) -> Any:
        if isinstance(value, str) and value.strip() == "":
            return None
        return value


class AppSettings(BaseSettings):
    """Immutable, validated root configuration for QuantEdge.

    Configuration precedence (highest to lowest):
    1. Explicit keyword arguments passed to `AppSettings(...)` / `config_file` argument
    2. Environment variables (`QUANTEDGE_*`, case-insensitive)
    3. Local `.env` file parsed via `python-dotenv` (when present)
    4. TOML configuration file (`configs/*.toml`) loaded via `load_settings()`
    5. Safe defaults defined on fields (default execution mode: `research`)
    """

    model_config = SettingsConfigDict(
        env_prefix="QUANTEDGE_",
        env_file=None,
        env_file_encoding="utf-8",
        extra="forbid",
        case_sensitive=False,
        env_ignore_empty=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    environment: Environment = Field(default=Environment.LOCAL)
    execution_mode: ExecutionMode = Field(default=ExecutionMode.RESEARCH)
    config_file: Path | None = Field(default=None)

    log_level: LogLevel = Field(default=LogLevel.INFO)
    log_format: LogFormat = Field(default=LogFormat.JSON)

    default_exchange: ExchangeCode = Field(default=ExchangeCode.NSE)
    timezone: str = Field(default="Asia/Kolkata")
    data_dir: Path = Field(default=Path("data"))
    reports_dir: Path = Field(default=Path("reports"))

    # Historical data warehouse & operational catalog defaults (no secrets stored).
    warehouse_root: Path | None = Field(default=None)
    warehouse_catalog_path: Path | None = Field(default=None)
    warehouse_compression: ParquetCompression = Field(default=ParquetCompression.ZSTD)
    warehouse_row_group_size: int = Field(default=100_000, ge=1_000, le=5_000_000)
    warehouse_instrument_buckets: int = Field(default=16, ge=1, le=256)
    warehouse_candle_schema_version: str = Field(default="1.0.0", min_length=1)
    warehouse_catalog_schema_version: str = Field(default="1.2.0", min_length=1)
    warehouse_sqlite_wal_mode: bool = Field(default=True)
    warehouse_sqlite_busy_timeout_ms: int = Field(default=5_000, ge=100, le=60_000)

    # Resumable ingestion orchestration & persistent quota defaults (no secrets stored).
    ingestion_ops_db_path: Path | None = Field(default=None)
    ingestion_ops_schema_version: str = Field(default="1.1.0", min_length=1)
    ingestion_default_max_attempts: int = Field(default=3, ge=1, le=20)
    ingestion_job_lease_seconds: int = Field(default=300, ge=10, le=86_400)
    ingestion_allow_real_provider_archival: bool = Field(default=False)
    ingestion_allow_real_provider_execution: bool = Field(default=False)

    # Historical reference data operational database defaults (no secrets stored).
    reference_db_path: Path | None = Field(default=None)
    reference_db_schema_version: str = Field(default="1.0.0", min_length=1)

    # FYERS provider / broker configuration (secrets remain SecretStr; never logged).
    fyers_app_id: SecretStr | None = Field(default=None)
    fyers_secret_key: SecretStr | None = Field(default=None)
    fyers_redirect_uri: str | None = Field(default=None)
    fyers_plan: FyersPlan = Field(default=FyersPlan.STANDARD)
    fyers_token_file: Path = Field(default=Path("secrets/fyers_token.json"))
    fyers_api_base_url: str = Field(default="https://api-t1.fyers.in")
    fyers_request_timeout_s: float = Field(default=15.0, gt=0.0, le=120.0)
    fyers_max_retries: int = Field(default=3, ge=0, le=10)
    fyers_intraday_max_days: int = Field(default=100, ge=1, le=366)
    fyers_daily_max_days: int = Field(default=366, ge=1, le=3660)
    fyers_rate_limit_rps: float | None = Field(default=None, gt=0.0)
    fyers_rate_limit_rpm: int | None = Field(default=None, ge=1)
    fyers_rate_limit_rpd: int | None = Field(default=None, ge=1)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Insert TOML defaults strictly below env and dotenv sources."""
        toml_data = _TOML_SOURCE_DATA.get()
        if toml_data is None:
            return (init_settings, env_settings, dotenv_settings, file_secret_settings)
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            _TomlDictSettingsSource(settings_cls, toml_data),
            file_secret_settings,
        )

    @classmethod
    def model_construct(  # type: ignore[override]
        cls,
        _fields_set: set[str] | None = None,
        **values: Any,
    ) -> Self:
        """Block unvalidated construction for operational safety."""
        raise ConfigurationError(
            "Unvalidated construction via AppSettings.model_construct() is prohibited."
        )

    def model_copy(
        self,
        *,
        update: Mapping[str, Any] | None = None,
        deep: bool = False,
    ) -> Self:
        """Return an immutable, re-validated copy; unvalidated updates are rejected."""
        data: dict[str, Any] = {
            name: (deepcopy(getattr(self, name)) if deep else getattr(self, name))
            for name in type(self).model_fields
        }
        if update is not None:
            data.update(update)
        return type(self).model_validate(data)

    @field_validator(
        "ingestion_allow_real_provider_archival",
        "ingestion_allow_real_provider_execution",
    )
    @classmethod
    def _reject_real_ingestion_in_phase_1c2(cls, value: bool) -> bool:
        """Fail closed while external calendar/corporate-action/licensing gates remain open."""
        if value:
            raise ValueError(
                "Real provider historical ingestion and archival are disabled in Phase 1C.2 "
                "pending explicit owner governance approval."
            )
        return value

    @field_validator("execution_mode")
    @classmethod
    def _reject_live_execution_mode(cls, value: ExecutionMode) -> ExecutionMode:
        """Fail closed whenever live execution is requested during Phase 0."""
        if value == ExecutionMode.LIVE:
            raise ValueError(
                "Execution mode 'live' is disabled during Phase 0 and blocked by safety policy. "
                "Use 'research', 'backtest', or 'paper'."
            )
        return value

    @field_validator("timezone")
    @classmethod
    def _validate_timezone(cls, value: str) -> str:
        """Ensure configured timezone is a valid IANA timezone identifier."""
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError, KeyError):
            raise ValueError("Invalid IANA timezone identifier.") from None
        return value

    @field_validator("fyers_app_id", "fyers_secret_key", mode="before")
    @classmethod
    def _blank_secret_to_none(cls, value: Any) -> Any:
        """Normalize empty environment variable placeholders to None."""
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @field_validator(
        "fyers_redirect_uri",
        "config_file",
        "warehouse_root",
        "warehouse_catalog_path",
        "ingestion_ops_db_path",
        "reference_db_path",
        mode="before",
    )
    @classmethod
    def _blank_optional_to_none(cls, value: Any) -> Any:
        """Normalize blank string env vars for optional fields to None."""
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @field_validator(
        "fyers_rate_limit_rps", "fyers_rate_limit_rpm", "fyers_rate_limit_rpd", mode="before"
    )
    @classmethod
    def _blank_rate_override_to_none(cls, value: Any) -> Any:
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @field_validator("fyers_api_base_url")
    @classmethod
    def _validate_api_base_url(cls, value: str) -> str:
        cleaned = value.strip().rstrip("/")
        if not cleaned.startswith("https://"):
            raise ValueError("fyers_api_base_url must use https://.")
        return cleaned

    @field_validator("fyers_redirect_uri")
    @classmethod
    def _validate_redirect_uri(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned.startswith("https://"):
            raise ValueError("fyers_redirect_uri must use https://.")
        return cleaned

    @property
    def resolved_warehouse_root(self) -> Path:
        """Return configured warehouse root directory (default: `<data_dir>/warehouse`)."""
        if self.warehouse_root is not None:
            return self.warehouse_root
        return self.data_dir / "warehouse"

    @property
    def resolved_warehouse_catalog_path(self) -> Path:
        """Return configured SQLite catalog path (default: `<warehouse_root>/catalog.sqlite`)."""
        if self.warehouse_catalog_path is not None:
            return self.warehouse_catalog_path
        return self.resolved_warehouse_root / "catalog.sqlite"

    @property
    def resolved_ingestion_ops_db_path(self) -> Path:
        """Return SQLite operational ingestion DB path (separate from warehouse catalog)."""
        if self.ingestion_ops_db_path is not None:
            return self.ingestion_ops_db_path
        return self.resolved_warehouse_root / "ingestion_ops.sqlite"

    @property
    def resolved_reference_db_path(self) -> Path:
        """Return SQLite reference-data DB path (separate from warehouse & ingestion DBs)."""
        if self.reference_db_path is not None:
            return self.reference_db_path
        return self.resolved_warehouse_root / "reference_data.sqlite"

    def get_secret_values(self) -> tuple[str, ...]:
        """Return non-empty secret strings strictly for log redaction filters."""
        secrets: list[str] = []
        for secret in (self.fyers_app_id, self.fyers_secret_key):
            if secret is not None:
                raw = secret.get_secret_value()
                if raw:
                    secrets.append(raw)
        return tuple(secrets)

    def safe_summary(self) -> dict[str, str | bool]:
        """Return a non-secret configuration summary safe for CLI output and logs."""
        return {
            "environment": self.environment.value,
            "execution_mode": self.execution_mode.value,
            "log_level": self.log_level.value,
            "log_format": self.log_format.value,
            "default_exchange": self.default_exchange.value,
            "timezone": self.timezone,
            "data_dir": str(self.data_dir),
            "reports_dir": str(self.reports_dir),
            "warehouse_root": str(self.resolved_warehouse_root),
            "warehouse_compression": self.warehouse_compression.value,
            "ingestion_ops_db_path": str(self.resolved_ingestion_ops_db_path),
            "ingestion_real_execution_allowed": self.ingestion_allow_real_provider_execution,
            "ingestion_real_archival_allowed": self.ingestion_allow_real_provider_archival,
            "fyers_credentials_configured": (
                self.fyers_app_id is not None and self.fyers_secret_key is not None
            ),
            "fyers_redirect_uri_configured": self.fyers_redirect_uri is not None,
            "fyers_plan": self.fyers_plan.value,
        }


def _sanitize_validation_error(exc: ValidationError) -> tuple[bool, str]:
    """Build a human-readable error message without raw input values or credentials."""
    is_live_rejected = False
    details: list[str] = []
    for err in exc.errors(include_url=False, include_input=False):
        loc = ".".join(str(part) for part in err.get("loc", ())) or "settings"
        msg = str(err.get("msg", "validation error"))
        if loc == "execution_mode" and "disabled during Phase 0" in msg:
            is_live_rejected = True
        details.append(f"{loc}: {msg}")
    return is_live_rejected, "; ".join(details)


def _read_toml_config(path: Path) -> dict[str, Any]:
    """Load and validate a TOML configuration file with sanitized error reporting."""
    if not path.is_file():
        raise ConfigurationError(f"Configuration file not found: {path.name}")
    try:
        with path.open("rb") as handle:
            parsed = tomllib.load(handle)
    except tomllib.TOMLDecodeError:
        raise ConfigurationError(
            f"Invalid TOML syntax in configuration file {path.name}."
        ) from None
    except OSError:
        raise ConfigurationError(f"Unable to read configuration file {path.name}.") from None
    if not isinstance(parsed, dict):
        raise ConfigurationError(f"Configuration file {path.name} must decode to a TOML table.")
    return parsed


def _resolve_config_file(
    *,
    explicit_config_file: Path | None,
    resolved_env_file: Path | None,
) -> Path | None:
    """Resolve configuration file path: explicit argument overrides `QUANTEDGE_CONFIG_FILE`."""
    if explicit_config_file is not None:
        return explicit_config_file
    try:
        bootstrap = _BootstrapConfigLocation(_env_file=resolved_env_file)
    except ValidationError as exc:
        _, sanitized = _sanitize_validation_error(exc)
        raise ConfigurationError(f"Invalid config_file setting: {sanitized}") from None
    except (OSError, SettingsError):
        raise ConfigurationError("Unable to read environment file.") from None
    return bootstrap.config_file


def load_settings(
    *,
    config_file: Path | None = None,
    env_file: Path | None = Path(".env"),
) -> AppSettings:
    """Load and validate immutable settings across TOML, `.env`, and environment variables.

    Config file path resolution:
    - An explicit `config_file` argument takes precedence over `QUANTEDGE_CONFIG_FILE`.
    - Otherwise, `QUANTEDGE_CONFIG_FILE` is read using unified env/dotenv rules.

    Effective field precedence (highest to lowest):
    1. Environment variables (`QUANTEDGE_*`, case-insensitive)
    2. `.env` file (when `env_file` is provided and exists)
    3. TOML configuration file (if selected)
    4. Built-in `AppSettings` safe defaults (`execution_mode="research"`)
    """
    resolved_env_file: Path | None = (
        env_file if (env_file is not None and env_file.is_file()) else None
    )

    selected_config = _resolve_config_file(
        explicit_config_file=config_file,
        resolved_env_file=resolved_env_file,
    )
    toml_defaults = _read_toml_config(selected_config) if selected_config is not None else None

    init_kwargs: dict[str, Any] = {}
    if selected_config is not None:
        init_kwargs["config_file"] = selected_config

    token = _TOML_SOURCE_DATA.set(toml_defaults)
    try:
        return AppSettings(_env_file=resolved_env_file, **init_kwargs)
    except ValidationError as exc:
        is_live_rejected, sanitized = _sanitize_validation_error(exc)
        if is_live_rejected:
            raise UnsafeExecutionModeError(
                "Execution mode 'live' is disabled during Phase 0 and blocked by safety policy."
            ) from None
        raise ConfigurationError(f"Invalid application configuration: {sanitized}") from None
    except (OSError, SettingsError):
        raise ConfigurationError("Unable to read or parse configuration source.") from None
    finally:
        _TOML_SOURCE_DATA.reset(token)
