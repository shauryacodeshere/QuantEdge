"""Provider-independent strategy protocol, observation batches, and signal contracts.

Dependency boundaries:
- Depends strictly on `core` and `market_data`.
- Strategies NEVER import `storage`, `backtesting`, `portfolio`, `risk`, `execution`,
  `ingestion`, `quality`, or broker SDKs.
- Strategies produce pure `TradingSignal` objects; they NEVER size orders or execute trades.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.core import QuantEdgeError
from quantedge.features.output import FeatureView
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    InstrumentRegistry,
    Timeframe,
    scaled_int64_to_decimal,
)
from quantedge.market_data.strategy_metadata import StrategyInstrumentMetadata


class StrategyError(QuantEdgeError):
    """Base error raised by strategy configuration validation or signal contracts."""


class StrategyConfigurationError(StrategyError):
    """Raised when strategy configuration or subscribed instruments are invalid."""


class SignalDirection(StrEnum):
    """Directional intent emitted by a strategy leg."""

    LONG = "LONG"
    SHORT = "SHORT"
    EXIT = "EXIT"
    FLAT = "FLAT"


def _require_utc(dt: datetime, field_name: str) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC.")
    return dt.astimezone(UTC)


def compute_deterministic_signal_id(
    *,
    strategy_id: str,
    event_time_utc: datetime,
    decision_time_utc: datetime,
    sequence_number: int,
    legs: tuple[SignalLeg, ...],
) -> str:
    """Compute a deterministic reproducible signal ID from canonical signal attributes."""
    payload = {
        "strategy_id": strategy_id,
        "event_time_utc": event_time_utc.astimezone(UTC).isoformat(),
        "decision_time_utc": decision_time_utc.astimezone(UTC).isoformat(),
        "sequence_number": sequence_number,
        "legs": [
            {
                "instrument_id": leg.instrument_id,
                "direction": leg.direction.value,
                "ratio": leg.ratio,
            }
            for leg in legs
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"sig_{hashlib.sha256(encoded).hexdigest()[:24]}"


class SignalLeg(BaseModel):
    """Single instrument leg inside an equity or multi-leg `TradingSignal`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    direction: SignalDirection
    ratio: int = Field(default=1, ge=1)

    @field_validator("instrument_id")
    @classmethod
    def _strip_inst(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("SignalLeg.instrument_id must not be blank.")
        return stripped


class TradingSignal(BaseModel):
    """Pure analytical signal emitted by a strategy (carries no share count or routing)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    signal_id: str = Field(min_length=8)
    strategy_id: str = Field(min_length=1)
    event_time_utc: datetime
    decision_time_utc: datetime
    earliest_executable_time_utc: datetime
    legs: tuple[SignalLeg, ...] = Field(min_length=1)
    conviction: Decimal = Field(ge=Decimal("0"), le=Decimal("1"))
    expected_edge_bps: Decimal | None = Field(default=None)
    regime_label: str | None = Field(default=None)
    valid_until_utc: datetime | None = Field(default=None)
    metadata: dict[str, str | int | float] = Field(default_factory=dict)

    @field_validator("strategy_id")
    @classmethod
    def _strip_strategy_id(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("strategy_id must not be empty.")
        return stripped

    @field_validator("event_time_utc", "decision_time_utc", "earliest_executable_time_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_utc(value, str(info.field_name))

    @field_validator("valid_until_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, "valid_until_utc")

    @field_validator("conviction", "expected_edge_bps")
    @classmethod
    def _require_finite_decimal(cls, value: Decimal | None) -> Decimal | None:
        if value is not None and not value.is_finite():
            raise ValueError("Signal Decimal fields must be finite.")
        return value

    @field_validator("metadata")
    @classmethod
    def _validate_metadata(
        cls, value: Mapping[str, str | int | float]
    ) -> dict[str, str | int | float]:
        out: dict[str, str | int | float] = {}
        for k, v in value.items():
            if isinstance(v, float) and not math.isfinite(v):
                raise ValueError(f"Non-finite float metadata for key {k!r}.")
            out[str(k)] = v
        return out

    @model_validator(mode="after")
    def _validate_temporal_causality(self) -> TradingSignal:
        if self.decision_time_utc < self.event_time_utc:
            raise ValueError(
                "decision_time_utc cannot precede market event_time_utc "
                f"({self.decision_time_utc.isoformat()} < {self.event_time_utc.isoformat()})."
            )
        if self.earliest_executable_time_utc < self.decision_time_utc:
            raise ValueError("earliest_executable_time_utc cannot precede decision_time_utc.")
        if (
            self.valid_until_utc is not None
            and self.valid_until_utc < self.earliest_executable_time_utc
        ):
            raise ValueError("valid_until_utc cannot expire before earliest_executable_time_utc.")
        return self


@dataclass(frozen=True, slots=True)
class CandleObservation:
    """Lightweight immutable historical/live candle event using `Int64 * 10_000` prices.

    Avoids multi-million-row Pydantic/Decimal allocation overhead during 1M+ bar replay while
    exposing exact `Decimal` accessors on demand via `scaled_int64_to_decimal`.
    """

    instrument_id: str
    timeframe: Timeframe
    bar_open_time_utc: datetime
    bar_close_time_utc: datetime
    event_time_utc: datetime
    availability_time_utc: datetime | None
    availability_source: AvailabilitySource
    effective_availability_time_utc: datetime
    source: str
    adjustment_status: AdjustmentStatus
    open_scaled: int
    high_scaled: int
    low_scaled: int
    close_scaled: int
    volume: int | None
    is_complete: bool
    quality_flags: tuple[str, ...]
    sequence_number: int

    def open_decimal(self) -> Decimal:
        """Convert fixed-point open price (`Int64 * 10_000`) to exact `Decimal`."""
        return scaled_int64_to_decimal(self.open_scaled)

    def high_decimal(self) -> Decimal:
        """Convert fixed-point high price (`Int64 * 10_000`) to exact `Decimal`."""
        return scaled_int64_to_decimal(self.high_scaled)

    def low_decimal(self) -> Decimal:
        """Convert fixed-point low price (`Int64 * 10_000`) to exact `Decimal`."""
        return scaled_int64_to_decimal(self.low_scaled)

    def close_decimal(self) -> Decimal:
        """Convert fixed-point close price (`Int64 * 10_000`) to exact `Decimal`."""
        return scaled_int64_to_decimal(self.close_scaled)


@dataclass(frozen=True, slots=True)
class ObservationBatch:
    """Simultaneous market observations emitted at a single monotonic decision timestamp."""

    decision_time_utc: datetime
    earliest_executable_time_utc: datetime
    is_warmup: bool
    observations: tuple[CandleObservation, ...]

    def for_instrument(self, instrument_id: str) -> tuple[CandleObservation, ...]:
        """Return observations in this batch belonging to `instrument_id`."""
        return tuple(obs for obs in self.observations if obs.instrument_id == instrument_id)

    def instrument_ids(self) -> tuple[str, ...]:
        """Return unique sorted instrument IDs present in this batch."""
        return tuple(sorted({obs.instrument_id for obs in self.observations}))


class StrategyState(BaseModel):
    """Serializable strategy diagnostic snapshot emitted after warm-up, replay, or finalize."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_id: str = Field(min_length=1)
    bars_seen: int = Field(ge=0)
    warmup_bars_seen: int = Field(ge=0)
    signals_emitted: int = Field(ge=0)
    last_decision_time_utc: datetime | None = Field(default=None)
    finalized: bool = Field(default=False)
    custom_state: dict[str, str | int | bool] = Field(default_factory=dict)

    @field_validator("last_decision_time_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, "last_decision_time_utc")


@dataclass(frozen=True, slots=True)
class PortfolioView:
    """Time-bounded read-only portfolio view exposed to strategies strictly `<= now`.

    Constructed by `backtesting` from recognized accounting snapshots; carries zero
    imports or mutable handles to `portfolio` ledgers.
    """

    as_of_utc: datetime
    cash_balance: Decimal
    reserved_cash: Decimal
    unsettled_cash: Decimal
    available_cash: Decimal
    total_equity: Decimal | None
    holdings: Mapping[str, int]
    reserved_sell_quantities: Mapping[str, int]

    def quantity_for(self, instrument_id: str) -> int:
        """Return recognized held shares for `instrument_id`."""
        return self.holdings.get(instrument_id, 0)


@runtime_checkable
class StrategyContext(Protocol):
    """Time-bounded read-only historical view exposed to strategies during replay/live runs.

    Guarantees strategies cannot access future warehouse records, execution internals,
    or unrestricted storage connections.
    """

    @property
    def strategy_id(self) -> str:
        """Return active strategy identifier."""

    @property
    def current_time_utc(self) -> datetime:
        """Return monotonic simulation/live decision timestamp."""

    @property
    def earliest_executable_time_utc(self) -> datetime:
        """Return earliest eligible execution timestamp derived from simulation delay rules."""

    @property
    def is_warmup(self) -> bool:
        """Return True while simulation is inside the pre-signal warm-up phase."""

    @property
    def tracked_instruments(self) -> tuple[str, ...]:
        """Return configured universe instrument IDs."""

    @property
    def portfolio_snapshot(self) -> PortfolioView | None:
        """Return read-only recognized portfolio view as of `current_time_utc`, or None."""

    def get_history(
        self,
        instrument_id: str,
        timeframe: Timeframe,
        *,
        limit: int | None = None,
    ) -> tuple[CandleObservation, ...]:
        """Return strictly time-bounded bars where `effective_availability_time_utc <= now`."""

    def get_latest(self, instrument_id: str, timeframe: Timeframe) -> CandleObservation | None:
        """Return latest visible candle for `(instrument_id, timeframe)` or None."""

    def get_instrument_metadata(self, instrument_id: str) -> StrategyInstrumentMetadata | None:
        """Return instrument metadata projected at the current decision cutoff."""


@runtime_checkable
class FeatureStrategyContext(StrategyContext, Protocol):
    """Optional extension for strategies that consume Phase 3A features."""

    @property
    def feature_view(self) -> FeatureView | None:
        """Return the read-only feature view for the active decision."""


@runtime_checkable
class Strategy(Protocol):
    """Provider-independent strategy lifecycle port shared across backtest, paper, and live.

    Security trust model: Strategy plugins execute in-process as trusted Python application
    code (not OS/interpreter-sandboxed untrusted plugins); isolation from future data and
    live brokers relies on architectural boundaries (`StrategyContext`) and import checks.
    """

    @property
    def strategy_id(self) -> str:
        """Stable unique strategy identifier including version."""

    @property
    def required_timeframes(self) -> tuple[Timeframe, ...]:
        """Timeframes expected by the strategy."""

    @property
    def config_digest(self) -> str:
        """Deterministic SHA-256 digest of strategy parameters for reproducibility."""

    def validate_configuration(self, registry: InstrumentRegistry | None = None) -> None:
        """Validate static strategy configuration prior to market replay."""

    def initialize(self, *, tracked_instruments: tuple[str, ...], warmup_bars: int) -> None:
        """Prepare clean deterministic internal state for a run."""

    def on_warmup_observation(self, batch: ObservationBatch, context: StrategyContext) -> None:
        """Consume a warm-up observation batch without emitting tradable signals."""

    def on_market_observation(
        self, batch: ObservationBatch, context: StrategyContext
    ) -> tuple[TradingSignal, ...]:
        """Process active observation batch and emit zero or more `TradingSignal` objects."""

    def state(self) -> StrategyState:
        """Return immutable diagnostic snapshot of internal strategy counters/state."""

    def finalize(self) -> StrategyState:
        """Close strategy resources deterministically and return final state."""
