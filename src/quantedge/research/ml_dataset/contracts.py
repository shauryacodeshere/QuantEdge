"""Versioned contracts for offline synthetic dataset construction."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Literal

from pydantic import AwareDatetime, Field, model_validator

from quantedge.backtesting.contracts import CorporateActionCoverage, IndexUniverseSelection
from quantedge.backtesting.fingerprints import digest
from quantedge.features import FeatureConfig, regime_id
from quantedge.market_data import AdjustmentStatus, Timeframe
from quantedge.research.contracts import Contract, Hash


class Partition(StrEnum):
    TRAIN = "train"
    VALIDATION = "validation"
    TEST = "test"
    HOLDOUT = "holdout"


class Split(Contract):
    partition: Partition
    first_session: date
    last_session: date

    @model_validator(mode="after")
    def _ordered(self) -> "Split":
        if self.first_session > self.last_session:
            raise ValueError("Partition session bounds are reversed.")
        return self


class FeatureColumn(Contract):
    name: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_]{0,47}$")
    feature_id: Hash
    timeframe: Timeframe
    field: Literal["value", "direction", "strength", "volatility"] = "value"
    max_age_seconds: int = Field(default=86400, strict=True, ge=0, le=604800)
    same_session: bool = True
    source_instrument: str | None = None
    regime_scope: Literal["instrument", "benchmark"] = "instrument"


class LabelKind(StrEnum):
    FORWARD_RETURN = "forward_return"
    BINARY = "binary"
    THREE_CLASS = "three_class"
    TRIPLE_BARRIER = "triple_barrier"


class LabelSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    name: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_]{0,47}$")
    kind: LabelKind
    horizon_sessions: int = Field(strict=True, ge=1, le=63)
    upper: Decimal | None = Field(default=None, max_digits=17, decimal_places=12)
    lower: Decimal | None = Field(default=None, max_digits=17, decimal_places=12)
    entry: Literal["observed_decision_close_reference"] = "observed_decision_close_reference"
    overnight: Literal["include_next_trading_session"] = "include_next_trading_session"
    ambiguity: Literal["exclude"] = "exclude"

    @model_validator(mode="after")
    def _thresholds(self) -> "LabelSpec":
        match self.kind:
            case LabelKind.FORWARD_RETURN:
                valid = self.upper is None and self.lower is None
            case LabelKind.BINARY:
                valid = self.upper is not None and self.upper >= -1 and self.lower is None
            case LabelKind.THREE_CLASS:
                valid = (
                    self.upper is not None
                    and self.lower is not None
                    and -1 <= self.lower <= 0 <= self.upper
                    and self.lower < self.upper
                )
            case LabelKind.TRIPLE_BARRIER:
                valid = (
                    self.upper is not None
                    and self.lower is not None
                    and -1 < self.lower < 0 < self.upper
                )
        if not valid:
            raise ValueError("Invalid label thresholds or barriers.")
        return self


class DatasetSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    classification: Literal["synthetic_exploratory"] = "synthetic_exploratory"
    dataset_id: str = Field(min_length=1)
    dataset_version: str = Field(min_length=1)
    dataset_sha256: Hash
    calendar_sha256: Hash
    calendar_known_at: AwareDatetime
    instruments_sha256: Hash
    universe_known_at: AwareDatetime
    reference_sha256: Hash | None = None
    universe: IndexUniverseSelection | None = None
    no_actions: CorporateActionCoverage
    first_session: date
    last_session: date
    instruments: tuple[str, ...] = Field(min_length=1, max_length=32)
    context_instruments: tuple[str, ...] = Field(default=(), max_length=16)
    adjustment: Literal[AdjustmentStatus.RAW] = AdjustmentStatus.RAW
    feature_config: FeatureConfig
    columns: tuple[FeatureColumn, ...] = Field(min_length=1, max_length=32)
    labels: tuple[LabelSpec, ...] = Field(min_length=1, max_length=12)
    splits: tuple[Split, ...]
    separation_sessions: int = Field(default=0, strict=True, ge=0, le=30)
    warmup_sessions: int = Field(default=0, strict=True, ge=0, le=63)
    label_lag_sessions: int = Field(default=0, strict=True, ge=0, le=5)
    missing_features: Literal["exclude", "keep_null"] = "exclude"

    @model_validator(mode="after")
    def _validate(self) -> "DatasetSpec":
        if not timedelta(0) <= self.last_session - self.first_session <= timedelta(days=366):
            raise ValueError("Synthetic dataset horizon exceeds 367 calendar days.")
        ids = (*self.instruments, *self.context_instruments)
        if len(set(ids)) != len(ids) or any(not item or item != item.strip() for item in ids):
            raise ValueError("Universe and context require unique stable instrument IDs.")
        if len(self.feature_config.specs) > 64 or len(self.feature_config.regimes) > 16:
            raise ValueError("Too many registered feature or regime dependencies.")
        if self.feature_config.allow_estimated_availability:
            raise ValueError("ML features require observed availability.")
        coverage = self.no_actions
        if (
            not coverage.contains_synthetic
            or coverage.covered_from_date > self.first_session
            or coverage.covered_to_date < self.last_session
            or not set(ids) <= set(coverage.covered_instrument_ids)
        ):
            raise ValueError("Full synthetic no-action coverage is required.")
        if (self.universe is None) != (self.reference_sha256 is None):
            raise ValueError("An as-of universe requires a pinned reference digest.")
        if self.universe is not None and self.universe.known_as_of_utc != self.universe_known_at:
            raise ValueError("Universe availability cutoff differs from reference evidence.")
        features = {item.feature_id: item.timeframe for item in self.feature_config.specs}
        regimes = {regime_id(item): item.timeframe for item in self.feature_config.regimes}
        for column in self.columns:
            registry = features if column.field == "value" else regimes
            if (
                registry.get(column.feature_id) != column.timeframe
                or (column.source_instrument is not None and column.source_instrument not in ids)
                or (column.field == "value" and column.regime_scope != "instrument")
            ):
                raise ValueError("Feature column does not match registered methodology/timeframe.")
        if len({item.name for item in self.columns}) != len(self.columns):
            raise ValueError("Duplicate output column.")
        if len({item.name for item in self.labels}) != len(self.labels):
            raise ValueError("Duplicate label name.")
        if tuple(item.partition for item in self.splits) not in (
            (Partition.TRAIN, Partition.VALIDATION, Partition.TEST),
            (Partition.TRAIN, Partition.VALIDATION, Partition.TEST, Partition.HOLDOUT),
        ):
            raise ValueError("Require ordered train, validation, test and optional final holdout.")
        previous = None
        for split in self.splits:
            if (
                not self.first_session
                <= split.first_session
                <= split.last_session
                <= self.last_session
                or (previous is not None and split.first_session <= previous)
            ):
                raise ValueError("Partitions must be disjoint and inside the horizon.")
            previous = split.last_session
        return self

    @property
    def spec_id(self) -> str:
        return digest(self.model_dump(mode="json"))


@dataclass(frozen=True, slots=True)
class FeatureCell:
    value: float | str | None
    available_at: datetime | None
    status: str


type Exclusion = Literal[
    "warmup",
    "outside_as_of_universe",
    "decision_close_unavailable",
    "missing_feature",
    "invalid_entry_price",
    "invalid_future_price",
    "missing_candle",
    "incomplete_horizon",
    "ambiguous_barriers",
    "purged_partition_cutoff",
]


@dataclass(frozen=True, slots=True)
class LabelResult:
    reason: Exclusion | None = None
    outcome_at: datetime | None = None
    available_at: datetime | None = None
    reference_return: Decimal | None = None
    target_class: str | None = None
    event: str | None = None
