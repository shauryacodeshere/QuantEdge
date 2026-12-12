"""Versioned feature specifications, provenance and immutable observations."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from enum import StrEnum
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.features.regime_contracts import RegimeSpec
from quantedge.market_data import AdjustmentStatus, AvailabilitySource, Timeframe


def feature_digest(payload: object) -> str:
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


class FeatureKind(StrEnum):
    PERCENT_RETURN = "percent_return"
    SMA = "sma"
    ROC = "roc"
    EMA = "ema"
    RSI = "rsi"
    MACD = "macd"
    MACD_SIGNAL = "macd_signal"
    MACD_HISTOGRAM = "macd_histogram"
    TRUE_RANGE = "true_range"
    ATR = "atr"
    NORMALIZED_ATR = "normalized_atr"
    BOLLINGER_MIDDLE = "bollinger_middle"
    BOLLINGER_UPPER = "bollinger_upper"
    BOLLINGER_LOWER = "bollinger_lower"
    RETURN_VOLATILITY = "rolling_return_volatility"
    Z_SCORE = "rolling_z_score"
    SESSION_VWAP = "approximate_candle_session_vwap"
    RVOL = "trailing_relative_volume"
    SLOT_RVOL = "same_session_slot_relative_volume"
    OBV = "obv"
    MFI = "mfi"
    PLUS_DI = "plus_di"
    MINUS_DI = "minus_di"
    ADX = "adx"
    ALIGNED_VALUE = "backward_aligned_value"
    PEARSON = "rolling_pearson_correlation"
    BETA = "rolling_beta"
    ARITHMETIC_EXCESS = "arithmetic_excess_return"
    GEOMETRIC_RELATIVE = "geometric_relative_return"
    OPENING_GAP = "opening_gap"
    SESSION_PROGRESS = "session_progress"
    PERCENT_DEVIATION = "percent_deviation_from_sma"


DEPENDENT_KINDS = frozenset(
    {
        FeatureKind.ALIGNED_VALUE,
        FeatureKind.PEARSON,
        FeatureKind.BETA,
        FeatureKind.ARITHMETIC_EXCESS,
        FeatureKind.GEOMETRIC_RELATIVE,
    }
)
DIRECTIONAL_KINDS = frozenset({FeatureKind.PLUS_DI, FeatureKind.MINUS_DI, FeatureKind.ADX})
VOLUME_KINDS = frozenset(
    {
        FeatureKind.SESSION_VWAP,
        FeatureKind.RVOL,
        FeatureKind.SLOT_RVOL,
        FeatureKind.OBV,
        FeatureKind.MFI,
    }
)
SESSION_KINDS = frozenset({FeatureKind.OPENING_GAP, FeatureKind.SESSION_PROGRESS})
ADVANCED_KINDS = DIRECTIONAL_KINDS | VOLUME_KINDS | SESSION_KINDS | DEPENDENT_KINDS


MACD_KINDS = frozenset({FeatureKind.MACD, FeatureKind.MACD_SIGNAL, FeatureKind.MACD_HISTOGRAM})
OHLC_KINDS = frozenset({FeatureKind.TRUE_RANGE, FeatureKind.ATR, FeatureKind.NORMALIZED_ATR})
BOLLINGER_KINDS = frozenset(
    {
        FeatureKind.BOLLINGER_MIDDLE,
        FeatureKind.BOLLINGER_UPPER,
        FeatureKind.BOLLINGER_LOWER,
    }
)
ROLLING_PRICE_KINDS = BOLLINGER_KINDS | {
    FeatureKind.PERCENT_RETURN,
    FeatureKind.ROC,
    FeatureKind.SMA,
    FeatureKind.PERCENT_DEVIATION,
    FeatureKind.Z_SCORE,
}


class FeatureStatus(StrEnum):
    VALID = "valid"
    WARMUP = "insufficient_warmup"
    MISSING = "missing_input"
    INVALID = "invalid_input"
    UNAVAILABLE = "unavailable_observation"


def input_kind(kind: str) -> Literal["close_scaled", "ohlc_scaled", "volume", "ohlcv_scaled"]:
    if kind in {FeatureKind.MFI, FeatureKind.SESSION_VWAP}:
        return "ohlcv_scaled"
    if kind in VOLUME_KINDS:
        return "volume"
    if kind in OHLC_KINDS | DIRECTIONAL_KINDS | {FeatureKind.OPENING_GAP}:
        return "ohlc_scaled"
    return "close_scaled"


class AlignmentSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    timeframe: Timeframe
    max_age_seconds: int = Field(strict=True, ge=0, le=604_800)
    instrument_id: str | None = Field(default=None, min_length=1)
    feature_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    session_carry: Literal["same_session", "allow_prior_sessions"] = "same_session"
    max_points: int = Field(default=32, strict=True, ge=1, le=10_000)


class OpeningGapEvidence(BaseModel):
    """Supplier assertion of action coverage for an instrument's session boundary."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    instrument_id: str = Field(min_length=1)
    session_date: date
    known_at_utc: datetime
    outcome: Literal["clear", "corporate_action"]
    source_reference: str = Field(min_length=1)

    @field_validator("known_at_utc")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("Opening gap evidence must have timezone-aware availability.")
        return value.astimezone(UTC)


class FeatureSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: FeatureKind
    timeframe: Timeframe
    periods: int = Field(default=1, strict=True, ge=1, le=10_000)
    adjustment_status: AdjustmentStatus = AdjustmentStatus.RAW
    methodology_version: Literal["1.0"] = "1.0"
    required_input: Literal["close_scaled", "ohlc_scaled", "volume", "ohlcv_scaled"] = (
        "close_scaled"
    )
    fast_period: int | None = Field(
        default=None, strict=True, ge=1, le=10_000, exclude_if=lambda v: v is None
    )
    slow_period: int | None = Field(
        default=None, strict=True, ge=1, le=10_000, exclude_if=lambda v: v is None
    )
    signal_period: int | None = Field(
        default=None, strict=True, ge=1, le=10_000, exclude_if=lambda v: v is None
    )
    multiplier: float | None = Field(
        default=None, gt=0, le=1_000_000, exclude_if=lambda v: v is None
    )

    alignment: AlignmentSpec | None = Field(default=None, exclude_if=lambda v: v is None)

    @model_validator(mode="before")
    @classmethod
    def _defaults(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        data = dict(data)
        kind = data.get("kind")
        if not isinstance(kind, str):
            return data
        if (
            kind
            in {FeatureKind.RSI, FeatureKind.ATR, FeatureKind.NORMALIZED_ATR, FeatureKind.MFI}
            | DIRECTIONAL_KINDS
        ):
            data.setdefault("periods", 14)
        elif kind in BOLLINGER_KINDS | {
            FeatureKind.RETURN_VOLATILITY,
            FeatureKind.Z_SCORE,
            FeatureKind.RVOL,
            FeatureKind.SLOT_RVOL,
            FeatureKind.PEARSON,
            FeatureKind.BETA,
        }:
            data.setdefault("periods", 20)
        data.setdefault("required_input", input_kind(kind))
        if kind in MACD_KINDS:
            for key, period in (("fast_period", 12), ("slow_period", 26), ("signal_period", 9)):
                if data.get(key) is None:
                    data[key] = period
        if kind in BOLLINGER_KINDS and data.get("multiplier") is None:
            data["multiplier"] = 2.0
        return data

    @model_validator(mode="after")
    def _validate_parameters(self) -> FeatureSpec:
        if self.required_input != input_kind(self.kind):
            raise ValueError("Indicator input contract does not match its kind.")
        if self.kind in MACD_KINDS:
            if self.fast_period is None or self.slow_period is None or self.signal_period is None:
                raise ValueError("MACD requires fast, slow and signal periods.")
            if self.fast_period >= self.slow_period or self.periods != 1:
                raise ValueError("MACD requires fast < slow and uses named periods only.")
        elif any(p is not None for p in (self.fast_period, self.slow_period, self.signal_period)):
            raise ValueError("Named EMA periods are for MACD only.")
        if (self.multiplier is not None) != (self.kind in BOLLINGER_KINDS):
            raise ValueError("The standard deviation multiplier is for Bollinger Bands only.")
        if self.kind == FeatureKind.RETURN_VOLATILITY and self.periods < 2:
            raise ValueError("Sample return volatility needs at least two returns.")
        if self.kind == FeatureKind.TRUE_RANGE and self.periods != 1:
            raise ValueError("True range is a one-bar measurement.")
        if (self.alignment is not None) != (self.kind in DEPENDENT_KINDS):
            raise ValueError("Dependent features require explicit alignment settings.")
        if (
            self.alignment is not None
            and self.kind != FeatureKind.ALIGNED_VALUE
            and (not self.alignment.instrument_id or self.alignment.feature_id is not None)
        ):
            raise ValueError("Relative returns require an explicit benchmark candle stream.")
        if self.kind in {FeatureKind.PEARSON, FeatureKind.BETA} and self.periods < 2:
            raise ValueError("Rolling dependence requires at least two paired returns.")
        if (
            self.kind
            in SESSION_KINDS
            | {
                FeatureKind.OBV,
                FeatureKind.SESSION_VWAP,
                FeatureKind.ALIGNED_VALUE,
                FeatureKind.ARITHMETIC_EXCESS,
                FeatureKind.GEOMETRIC_RELATIVE,
            }
            and self.periods != 1
        ):
            raise ValueError("This indicator does not take a rolling period.")
        if self.kind == FeatureKind.SLOT_RVOL and self.timeframe == Timeframe.D1:
            raise ValueError("Same-slot RVOL requires intraday observations.")
        return self

    @property
    def lookback(self) -> int:
        if self.kind in MACD_KINDS:
            if self.slow_period is None or self.signal_period is None:
                raise ValueError("MACD periods are missing.")
            return self.slow_period + (
                0 if self.kind == FeatureKind.MACD else self.signal_period - 1
            )
        if self.kind == FeatureKind.ADX:
            return 2 * self.periods
        return self.periods + int(
            self.kind
            in {
                FeatureKind.PERCENT_RETURN,
                FeatureKind.ROC,
                FeatureKind.RSI,
                FeatureKind.RETURN_VOLATILITY,
                FeatureKind.PEARSON,
                FeatureKind.BETA,
                FeatureKind.MFI,
                FeatureKind.PLUS_DI,
                FeatureKind.MINUS_DI,
                FeatureKind.RVOL,
            }
        )

    @property
    def unit(self) -> str:
        if self.kind == FeatureKind.RETURN_VOLATILITY:
            return "fraction_per_" + self.timeframe.value + "_bar"
        if self.kind in {
            FeatureKind.PERCENT_RETURN,
            FeatureKind.ROC,
            FeatureKind.PERCENT_DEVIATION,
            FeatureKind.NORMALIZED_ATR,
        }:
            return "fraction"
        if self.kind == FeatureKind.RSI:
            return "index_0_to_100"
        if self.kind == FeatureKind.Z_SCORE:
            return "standard_deviations"
        if self.kind in DIRECTIONAL_KINDS | {FeatureKind.MFI}:
            return "index_0_to_100"
        if self.kind == FeatureKind.OBV:
            return "traded_volume"
        if self.kind in {FeatureKind.RVOL, FeatureKind.SLOT_RVOL, FeatureKind.BETA}:
            return "ratio"
        if self.kind == FeatureKind.PEARSON:
            return "correlation"
        if self.kind in SESSION_KINDS | {
            FeatureKind.ARITHMETIC_EXCESS,
            FeatureKind.GEOMETRIC_RELATIVE,
        }:
            return "fraction"
        if self.kind == FeatureKind.ALIGNED_VALUE:
            return "dependency_unit"
        return "price"

    @property
    def feature_id(self) -> str:
        return feature_digest(self.model_dump(mode="json"))


def regime_id(spec: RegimeSpec) -> str:
    return feature_digest(spec.model_dump(mode="json"))


class FeatureConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    specs: tuple[FeatureSpec, ...] = Field(min_length=1)
    allow_estimated_availability: bool = True
    gap_policy: Literal["reset"] = "reset"
    session_policy: Literal["reset", "carry_adjacent_sessions"] = "reset"
    opening_gap_evidence: tuple[OpeningGapEvidence, ...] = Field(
        default=(), exclude_if=lambda v: not v
    )

    regimes: tuple[RegimeSpec, ...] = Field(default=(), exclude_if=lambda v: not v)

    @model_validator(mode="after")
    def _validate_registry(self) -> FeatureConfig:
        ordered = tuple(sorted(self.specs, key=lambda spec: spec.feature_id))
        if len({spec.feature_id for spec in ordered}) != len(ordered):
            raise ValueError("Duplicate feature registration.")
        # Registration order has no effect on a feature set's behavior or identity.
        entries = tuple(
            sorted(self.opening_gap_evidence, key=lambda e: (e.instrument_id, e.session_date))
        )
        if len({(e.instrument_id, e.session_date) for e in entries}) != len(entries):
            raise ValueError("Duplicate opening gap evidence.")
        feature_ids = {
            spec.feature_id: spec for spec in ordered if spec.kind not in DEPENDENT_KINDS
        }
        for spec in ordered:
            alignment = spec.alignment
            if alignment and alignment.feature_id:
                dependency = feature_ids.get(alignment.feature_id)
                if dependency is None or dependency.timeframe != alignment.timeframe:
                    raise ValueError(
                        "Alignment requires a registered non-dependent feature on its timeframe."
                    )
        regimes = tuple(sorted(self.regimes, key=regime_id))
        if len({regime_id(spec) for spec in regimes}) != len(regimes):
            raise ValueError("Duplicate regime registration.")
        for regime in regimes:
            _validate_regime_features(regime, feature_ids)
        object.__setattr__(self, "regimes", regimes)
        object.__setattr__(self, "opening_gap_evidence", entries)
        object.__setattr__(self, "specs", ordered)
        return self


def _validate_regime_features(regime: RegimeSpec, features: dict[str, FeatureSpec]) -> None:
    fast = features.get(regime.fast_ema_id)
    slow = features.get(regime.slow_ema_id)
    adx = features.get(regime.adx_id)
    volatility = features.get(regime.volatility_id)
    if (
        fast is None
        or slow is None
        or adx is None
        or volatility is None
        or fast.kind != FeatureKind.EMA
        or slow.kind != FeatureKind.EMA
        or fast.periods >= slow.periods
        or adx.kind != FeatureKind.ADX
        or volatility.kind not in {FeatureKind.NORMALIZED_ATR, FeatureKind.RETURN_VOLATILITY}
        or any(spec.timeframe != regime.timeframe for spec in (fast, slow, adx, volatility))
    ):
        raise ValueError("Regime requires registered native EMA, ADX and volatility features.")


class FeatureSource(BaseModel):
    """Input identity supplied by the verified reader, or by a synthetic offline fixture."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str = Field(min_length=1)
    dataset_version: str = Field(min_length=1)
    snapshot_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    provider: str = Field(min_length=1)
    adjustment_status: AdjustmentStatus
    input_policy_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    implementation_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    instrument_ids: tuple[str, ...] = Field(min_length=1)
    start_time_utc: datetime
    end_time_utc: datetime

    @field_validator("start_time_utc", "end_time_utc")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("Feature source timestamps must be timezone-aware.")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _validate_scope(self) -> FeatureSource:
        if self.start_time_utc >= self.end_time_utc:
            raise ValueError("Feature sources require an ordered timezone-aware window.")
        if len(set(self.instrument_ids)) != len(self.instrument_ids) or any(
            not instrument or instrument != instrument.strip() for instrument in self.instrument_ids
        ):
            raise ValueError("Feature sources require unique, nonblank instrument IDs.")
        object.__setattr__(self, "instrument_ids", tuple(sorted(self.instrument_ids)))
        return self


class FeatureManifest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    source: FeatureSource
    config: FeatureConfig
    calendar_digest: str
    adjusted_history_limitation: Literal["retrospective_or_unverified_basis"] | None = None

    @property
    def manifest_id(self) -> str:
        return feature_digest(self.model_dump(mode="json"))


@dataclass(frozen=True, slots=True)
class FeatureValue:
    manifest_id: str
    feature_id: str
    instrument_id: str
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus
    decision_time_utc: datetime
    bar_close_time_utc: datetime | None
    effective_availability_time_utc: datetime | None
    availability_source: AvailabilitySource | None
    includes_estimated_inputs: bool | None
    value: float | None
    status: FeatureStatus
    reason: str | None = None


class FeatureObservation(Protocol):
    """Structural port implemented by replay's immutable CandleObservation."""

    @property
    def instrument_id(self) -> str: ...
    @property
    def timeframe(self) -> Timeframe: ...
    @property
    def bar_open_time_utc(self) -> datetime: ...
    @property
    def bar_close_time_utc(self) -> datetime: ...
    @property
    def event_time_utc(self) -> datetime: ...
    @property
    def effective_availability_time_utc(self) -> datetime: ...
    @property
    def availability_time_utc(self) -> datetime | None: ...
    @property
    def availability_source(self) -> AvailabilitySource: ...
    @property
    def source(self) -> str: ...
    @property
    def adjustment_status(self) -> AdjustmentStatus: ...
    @property
    def close_scaled(self) -> int | None: ...
    @property
    def is_complete(self) -> bool: ...
    @property
    def quality_flags(self) -> tuple[str, ...]: ...


class OHLCFeatureObservation(FeatureObservation, Protocol):
    """Optional typed extension for range indicators."""

    @property
    def open_scaled(self) -> int | None: ...
    @property
    def high_scaled(self) -> int | None: ...
    @property
    def low_scaled(self) -> int | None: ...


class VolumeFeatureObservation(FeatureObservation, Protocol):
    """Optional typed volume input. None denotes unavailable volume."""

    @property
    def volume(self) -> int | None: ...


class FeatureBatch(Protocol):
    @property
    def decision_time_utc(self) -> datetime: ...
    @property
    def observations(self) -> tuple[FeatureObservation, ...]: ...
