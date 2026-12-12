"""Versioned inputs and immutable research observations for market regimes."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.market_data import AdjustmentStatus, Timeframe


class RegimeScope(StrEnum):
    INSTRUMENT = "instrument"
    BENCHMARK = "benchmark"


class EvidenceQuality(StrEnum):
    SUFFICIENT = "sufficient"
    INSUFFICIENT = "insufficient"
    STALE = "stale"
    INVALID = "invalid"


class TrendDirection(StrEnum):
    BEARISH = "bearish"
    NEUTRAL = "neutral"
    BULLISH = "bullish"
    UNKNOWN = "unknown"


class TrendStrength(StrEnum):
    WEAK = "weak"
    TRANSITIONAL = "transitional"
    STRONG = "strong"
    UNKNOWN = "unknown"


class VolatilityRegime(StrEnum):
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    UNKNOWN = "unknown"


class RegimeSpec(BaseModel):
    """Use explicitly registered native features on one timeframe and price basis."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    methodology_version: Literal["1.0"] = "1.0"
    scope: RegimeScope = RegimeScope.INSTRUMENT
    instrument_id: str | None = Field(default=None, min_length=1)
    timeframe: Timeframe
    fast_ema_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    slow_ema_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    adx_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    volatility_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    max_age_seconds: int = Field(strict=True, ge=0, le=604_800)
    trend_threshold: float = Field(default=0.005, gt=0, le=1)
    adx_weak: float = Field(default=20, gt=0, lt=100)
    adx_strong: float = Field(default=25, gt=0, lt=100)
    low_percentile: float = Field(default=0.25, gt=0, lt=1)
    high_percentile: float = Field(default=0.75, gt=0, lt=1)
    reference_window: int = Field(default=100, strict=True, ge=2, le=10_000)
    confirmation: int = Field(default=1, strict=True, ge=1, le=10_000)
    trend_hysteresis: float = Field(default=0, ge=0)
    adx_hysteresis: float = Field(default=0, ge=0)
    volatility_hysteresis: float = Field(default=0, ge=0, lt=1)

    @model_validator(mode="after")
    def _validate_thresholds(self) -> "RegimeSpec":
        if self.scope == RegimeScope.BENCHMARK and not self.instrument_id:
            raise ValueError("Benchmark regimes require an explicit instrument.")
        if self.trend_hysteresis >= self.trend_threshold:
            raise ValueError("Trend hysteresis must be smaller than the trend threshold.")
        if not self.adx_weak < self.adx_strong or self.adx_hysteresis >= min(
            self.adx_weak, 100 - self.adx_strong, (self.adx_strong - self.adx_weak) / 2
        ):
            raise ValueError("ADX thresholds and hysteresis must define distinct reachable bands.")
        if self.low_percentile >= self.high_percentile:
            raise ValueError("Volatility percentiles must be ordered.")
        return self


@dataclass(frozen=True, slots=True)
class Evidence:
    quality: EvidenceQuality
    reason: str | None = None
    value: float | None = None
    includes_estimated_inputs: bool | None = None


@dataclass(frozen=True, slots=True)
class RegimeObservation:
    manifest_id: str
    regime_id: str
    scope: RegimeScope
    instrument_id: str
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus
    decision_time_utc: datetime
    bar_close_time_utc: datetime | None
    effective_availability_time_utc: datetime | None
    direction: TrendDirection
    strength: TrendStrength
    volatility: VolatilityRegime
    direction_evidence: Evidence
    strength_evidence: Evidence
    volatility_evidence: Evidence
    volatility_reference_size: int
    volatility_low_cutoff: float | None = None
    volatility_high_cutoff: float | None = None
