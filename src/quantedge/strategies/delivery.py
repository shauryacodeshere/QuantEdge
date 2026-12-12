"""Daily research signals and passive controls for delivery-accounted replay."""

from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from math import prod
from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.features import (
    AlignmentSpec,
    EvidenceQuality,
    FeatureKind,
    FeatureSpec,
    FeatureStatus,
    FeatureView,
    RegimeScope,
    TrendDirection,
)
from quantedge.features.contracts import feature_digest
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    InstrumentRegistry,
    InstrumentTradingStatus,
    InstrumentType,
    Timeframe,
)
from quantedge.strategies.contracts import (
    CandleObservation,
    FeatureStrategyContext,
    ObservationBatch,
    PortfolioView,
    SignalDirection,
    SignalLeg,
    StrategyConfigurationError,
    StrategyContext,
    StrategyState,
    TradingSignal,
    compute_deterministic_signal_id,
)


@dataclass(frozen=True, slots=True)
class DeliveryView:
    session_date: date | None
    session_open: datetime | None
    session_close: datetime | None
    previous_session_date: date | None
    pending: frozenset[str]
    working_entries: frozenset[str] = frozenset()


@runtime_checkable
class DeliveryStrategyContext(FeatureStrategyContext, Protocol):
    @property
    def delivery_view(self) -> DeliveryView | None: ...


class DeliveryConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    schema_version: Literal["1.0"] = "1.0"
    instruments: tuple[str, ...] = ()
    universe_known_at_utc: datetime
    universe_source: str = Field(min_length=1)
    close_max_age_seconds: int = Field(default=900, ge=1, le=7200)
    entry_wait_days: int = Field(default=7, ge=1, le=30)

    @field_validator("universe_known_at_utc")
    @classmethod
    def _known_utc(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("Universe availability must be timezone-aware.")
        return value.astimezone(UTC)

    @field_validator("instruments")
    @classmethod
    def _normalize_instruments(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if len(set(value)) != len(value) or any(not i or i != i.strip() for i in value):
            raise ValueError("Universe IDs must be unique and nonblank.")
        return tuple(sorted(value))


class ActiveDeliveryConfig(DeliveryConfig):
    instruments: tuple[str, ...] = Field(min_length=1)
    atr_period: int = Field(default=14, ge=1, le=1000)
    atr_stop_multiplier: Decimal = Field(default=Decimal("2"), gt=0, le=100)
    benchmark_id: str | None = Field(default=None, min_length=1)
    benchmark_regime_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def _benchmark(self) -> "ActiveDeliveryConfig":
        if self.benchmark_id in self.instruments or (
            self.benchmark_regime_id is not None and self.benchmark_id is None
        ):
            raise ValueError("Use a separate, named analytical benchmark.")
        return self


class EmaSwingConfig(ActiveDeliveryConfig):
    fast_period: int = Field(default=20, ge=1, le=1000)
    slow_period: int = Field(default=50, ge=2, le=1000)
    adx_minimum: Decimal | None = Field(default=None, gt=0, le=100)
    adx_period: int = Field(default=14, ge=1, le=1000)
    trail_atr_multiplier: Decimal | None = Field(default=None, gt=0, le=100)
    max_holding_days: int = Field(default=90, ge=1, le=3650)

    @model_validator(mode="after")
    def _ema_order(self) -> "EmaSwingConfig":
        if self.fast_period >= self.slow_period:
            raise ValueError("Fast EMA period must be smaller than slow EMA period.")
        return self


class RelativeStrengthConfig(ActiveDeliveryConfig):
    benchmark_id: str = Field(min_length=1)
    lookback: int = Field(default=20, ge=1, le=1000)
    top_k: int = Field(default=3, ge=1, le=1000)
    rebalance_weekdays: tuple[int, ...] = (4,)
    require_positive_absolute: bool = False

    @model_validator(mode="after")
    def _rebalance(self) -> "RelativeStrengthConfig":
        if self.top_k > len(self.instruments):
            raise ValueError("Top K cannot exceed the fixed universe.")
        days = self.rebalance_weekdays
        if not days or len(set(days)) != len(days) or any(day not in range(5) for day in days):
            raise ValueError("Supply unique rebalance weekdays from Monday (0) through Friday (4).")
        object.__setattr__(self, "rebalance_weekdays", tuple(sorted(days)))
        return self


class BuyAndHoldConfig(DeliveryConfig):
    instruments: tuple[str, ...] = Field(min_length=1)
    allocation_fraction: Decimal = Field(default=Decimal("1"), gt=0, le=1)


class CashOnlyConfig(DeliveryConfig):
    instruments: tuple[str, ...] = Field(default=(), max_length=0)
    interest_rate: Literal[0] = 0


type Reading = tuple[CandleObservation, dict[str, Decimal], date | None]


class DeliveryStrategy[ConfigT: DeliveryConfig](ABC):
    """Daily signals on the existing decision-scoped feature and portfolio views."""

    strategy_id: str

    def __init__(self, config: ConfigT):
        self.config = config
        self._features = self._feature_specs()
        self._ids = {name: feature.feature_id for name, feature in self._features.items()}
        self._bars = self._warmup = self._signals = 0
        self._decision: datetime | None = None
        self._finalized = False
        self._seen: dict[str, date] = {}
        self._benchmark_gate: date | None = None

    @staticmethod
    def _feature(kind: FeatureKind, periods: int) -> FeatureSpec:
        return FeatureSpec(kind=kind, timeframe=Timeframe.D1, periods=periods)

    @property
    def required_features(self) -> tuple[FeatureSpec, ...]:
        return tuple(self._features.values())

    @property
    def required_timeframes(self) -> tuple[Timeframe, ...]:
        return (Timeframe.D1,) if self.config.instruments else ()

    @property
    def config_digest(self) -> str:
        return feature_digest(
            {"strategy_id": self.strategy_id, **self.config.model_dump(mode="json")}
        )

    def validate_configuration(self, registry: InstrumentRegistry | None = None) -> None:
        if registry is None:
            raise StrategyConfigurationError(
                "Delivery research requires a dated instrument registry."
            )
        for name in self.config.instruments:
            instrument = registry.find(name)
            if instrument is None or instrument.instrument_type != InstrumentType.EQUITY:
                raise StrategyConfigurationError(f"Delivery candidate {name!r} must be an equity.")

    def initialize(self, *, tracked_instruments: tuple[str, ...], warmup_bars: int) -> None:
        self._bars = self._warmup = self._signals = 0
        self._decision = self._benchmark_gate = None
        self._finalized = False
        self._seen.clear()
        if not set(self.config.instruments) <= set(tracked_instruments):
            raise StrategyConfigurationError(
                "Delivery universe is outside the replay instrument set."
            )
        self._reset()

    def state(self) -> StrategyState:
        return StrategyState(
            strategy_id=self.strategy_id,
            bars_seen=self._bars,
            warmup_bars_seen=self._warmup,
            signals_emitted=self._signals,
            last_decision_time_utc=self._decision,
            finalized=self._finalized,
            custom_state={"universe_size": len(self.config.instruments)},
        )

    def finalize(self) -> StrategyState:
        self._finalized = True
        return self.state()

    def on_warmup_observation(self, batch: ObservationBatch, context: StrategyContext) -> None:
        self._consume(batch, context, warmup=True)

    def on_market_observation(
        self, batch: ObservationBatch, context: StrategyContext
    ) -> tuple[TradingSignal, ...]:
        return self._consume(batch, context, warmup=False)

    def _consume(
        self, batch: ObservationBatch, context: StrategyContext, *, warmup: bool
    ) -> tuple[TradingSignal, ...]:
        now = context.current_time_utc
        if self._decision is not None and now <= self._decision:
            return ()
        self._decision = now
        if not isinstance(context, DeliveryStrategyContext) or context.delivery_view is None:
            raise StrategyConfigurationError(
                "Delivery strategies require the governed replay context."
            )
        delivery, portfolio = context.delivery_view, context.portfolio_snapshot
        if portfolio is None:
            raise StrategyConfigurationError("Delivery strategies require recognized accounting.")
        self._observe_benchmark(context.feature_view, delivery, now)
        readings = []
        for bar in sorted(batch.observations, key=lambda item: item.instrument_id):
            if not self._eligible_bar(bar, delivery, now):
                continue
            name = bar.instrument_id
            day = bar.bar_open_time_utc.astimezone(IST).date()
            prior = self._seen.get(name)
            if prior is not None and prior >= day:
                continue
            self._seen[name] = day
            self._bars += 1
            self._warmup += int(warmup)
            meta = context.get_instrument_metadata(name)
            if (
                meta is None
                or not meta.is_tradable_on(day)
                or meta.trading_status_on(day, known_as_of_utc=now)
                != InstrumentTradingStatus.ACTIVE
            ):
                continue
            readings.append((bar, self._values(context.feature_view, bar, now), prior))
        signals = self._decide(context, delivery, portfolio, readings, warmup)
        self._signals += len(signals)
        return signals

    def _eligible_bar(self, bar: CandleObservation, view: DeliveryView, now: datetime) -> bool:
        return (
            bar.timeframe == Timeframe.D1
            and bar.instrument_id in self.config.instruments
            and (bar.bar_open_time_utc, bar.bar_close_time_utc)
            == (view.session_open, view.session_close)
            and bar.is_complete
            and bar.adjustment_status == AdjustmentStatus.RAW
            and bar.availability_source == AvailabilitySource.OBSERVED
            and bar.availability_time_utc == bar.effective_availability_time_utc
            and bar.bar_close_time_utc
            <= bar.event_time_utc
            <= bar.effective_availability_time_utc
            <= now
            and now - bar.bar_close_time_utc <= timedelta(seconds=self.config.close_max_age_seconds)
            and 0
            < bar.low_scaled
            <= min(bar.open_scaled, bar.close_scaled)
            <= max(bar.open_scaled, bar.close_scaled)
            <= bar.high_scaled
        )

    def _values(
        self,
        view: FeatureView | None,
        bar: CandleObservation,
        now: datetime,
    ) -> dict[str, Decimal]:
        values: dict[str, Decimal] = {}
        if view is None or view.decision_time_utc != now:
            return values
        for name, identity in self._ids.items():
            row = view.get(bar.instrument_id, Timeframe.D1, identity)
            if (
                row is not None
                and row.status == FeatureStatus.VALID
                and row.value is not None
                and row.bar_close_time_utc == bar.bar_close_time_utc
                and row.effective_availability_time_utc is not None
                and bar.effective_availability_time_utc
                <= row.effective_availability_time_utc
                <= now
                and row.adjustment_status == AdjustmentStatus.RAW
                and row.includes_estimated_inputs is False
            ):
                values[name] = Decimal(str(row.value))
        return values

    def _observe_benchmark(
        self,
        features: FeatureView | None,
        delivery: DeliveryView,
        now: datetime,
    ) -> None:
        config = self.config
        if (
            not isinstance(config, ActiveDeliveryConfig)
            or config.benchmark_regime_id is None
            or config.benchmark_id is None
            or features is None
        ):
            return
        row = features.get_regime(
            config.benchmark_id,
            Timeframe.D1,
            config.benchmark_regime_id,
            scope=RegimeScope.BENCHMARK,
        )
        if (
            row is not None
            and row.direction == TrendDirection.BULLISH
            and row.direction_evidence.quality == EvidenceQuality.SUFFICIENT
            and row.direction_evidence.includes_estimated_inputs is False
            and row.adjustment_status == AdjustmentStatus.RAW
            and row.bar_close_time_utc == delivery.session_close
            and row.effective_availability_time_utc is not None
            and row.effective_availability_time_utc <= now
        ):
            self._benchmark_gate = delivery.session_date

    def _entry_gate(self, delivery: DeliveryView) -> bool:
        return (
            not isinstance(self.config, ActiveDeliveryConfig)
            or self.config.benchmark_regime_id is None
            or self._benchmark_gate == delivery.session_date
        )

    def _signal(
        self,
        context: StrategyContext,
        bar: CandleObservation,
        direction: SignalDirection,
        reason: str,
        **parameters: Decimal,
    ) -> TradingSignal:
        legs = (SignalLeg(instrument_id=bar.instrument_id, direction=direction),)
        now = context.current_time_utc
        metadata: dict[str, str | int | float] = {
            "reason": reason,
            "reference_price": str(bar.close_decimal()),
            **{key: str(value) for key, value in parameters.items()},
        }
        return TradingSignal(
            signal_id=compute_deterministic_signal_id(
                strategy_id=self.strategy_id,
                event_time_utc=bar.event_time_utc,
                decision_time_utc=now,
                sequence_number=bar.sequence_number,
                legs=legs,
            ),
            strategy_id=self.strategy_id,
            event_time_utc=bar.event_time_utc,
            decision_time_utc=now,
            earliest_executable_time_utc=context.earliest_executable_time_utc,
            valid_until_utc=now + timedelta(days=self.config.entry_wait_days)
            if direction == SignalDirection.LONG
            else None,
            legs=legs,
            conviction=Decimal("1"),
            metadata=metadata,
        )

    def _feature_specs(self) -> dict[str, FeatureSpec]:
        return {}

    def _reset(self) -> None:
        """Clear state for replays using the same plugin instance."""
        return None

    @abstractmethod
    def _decide(
        self,
        context: StrategyContext,
        delivery: DeliveryView,
        portfolio: PortfolioView,
        readings: list[Reading],
        warmup: bool,
    ) -> tuple[TradingSignal, ...]: ...


class EmaSwingTrendFollowing(DeliveryStrategy[EmaSwingConfig]):
    strategy_id = "ema_swing_trend_v1"

    def __init__(self, config: EmaSwingConfig):
        super().__init__(config)
        self._spreads: dict[str, Decimal] = {}

    def _feature_specs(self) -> dict[str, FeatureSpec]:
        specs = {
            "fast": self._feature(FeatureKind.EMA, self.config.fast_period),
            "slow": self._feature(FeatureKind.EMA, self.config.slow_period),
            "atr": self._feature(FeatureKind.ATR, self.config.atr_period),
        }
        if self.config.adx_minimum is not None:
            specs["adx"] = self._feature(FeatureKind.ADX, self.config.adx_period)
        return specs

    def _reset(self) -> None:
        self._spreads.clear()

    def _decide(
        self,
        context: StrategyContext,
        delivery: DeliveryView,
        portfolio: PortfolioView,
        readings: list[Reading],
        warmup: bool,
    ) -> tuple[TradingSignal, ...]:
        signals = []
        for bar, values, previous in readings:
            name = bar.instrument_id
            prior = self._spreads.pop(name, None)
            if not {"fast", "slow"} <= values.keys():
                continue
            spread = values["fast"] - values["slow"]
            self._spreads[name] = spread
            if warmup or name in delivery.pending:
                continue
            contiguous = previous is not None and previous == delivery.previous_session_date
            atr = values.get("atr", Decimal("0"))
            if portfolio.quantity_for(name) > 0:
                if contiguous and prior is not None and prior >= 0 > spread:
                    signals.append(
                        self._signal(context, bar, SignalDirection.EXIT, "bearish_crossover")
                    )
                elif self.config.trail_atr_multiplier is not None and atr > 0:
                    candidate = bar.close_decimal() - self.config.trail_atr_multiplier * atr
                    if candidate > 0:
                        signals.append(
                            self._signal(
                                context,
                                bar,
                                SignalDirection.FLAT,
                                "trailing_stop_proposal",
                                trailing_stop=candidate,
                            )
                        )
            elif (
                contiguous
                and prior is not None
                and prior <= 0 < spread
                and atr > 0
                and self._entry_gate(delivery)
                and (
                    self.config.adx_minimum is None
                    or (values.get("adx", Decimal("-1")) >= self.config.adx_minimum)
                )
            ):
                signals.append(
                    self._signal(
                        context,
                        bar,
                        SignalDirection.LONG,
                        "bullish_crossover",
                        stop_distance=atr * self.config.atr_stop_multiplier,
                    )
                )
        return tuple(signals)


@dataclass(frozen=True, slots=True)
class _Rank:
    bar: CandleObservation
    score: Decimal
    distance: Decimal
    eligible: bool


class RelativeStrengthMomentum(DeliveryStrategy[RelativeStrengthConfig]):
    strategy_id = "relative_strength_momentum_v1"

    def __init__(self, config: RelativeStrengthConfig):
        super().__init__(config)
        self._returns: dict[str, deque[Decimal]] = {}
        self._cohort: dict[str, _Rank] = {}
        self._date: date | None = None
        self._completed = False

    def _feature_specs(self) -> dict[str, FeatureSpec]:
        specs = {
            "relative": FeatureSpec(
                kind=FeatureKind.GEOMETRIC_RELATIVE,
                timeframe=Timeframe.D1,
                alignment=AlignmentSpec(
                    timeframe=Timeframe.D1,
                    instrument_id=self.config.benchmark_id,
                    max_age_seconds=self.config.close_max_age_seconds,
                ),
            ),
            "atr": self._feature(FeatureKind.ATR, self.config.atr_period),
        }
        if self.config.require_positive_absolute:
            specs["absolute"] = self._feature(FeatureKind.ROC, self.config.lookback)
        return specs

    def _reset(self) -> None:
        self._returns.clear()
        self._cohort.clear()
        self._date = None
        self._completed = False

    def _decide(
        self,
        context: StrategyContext,
        delivery: DeliveryView,
        portfolio: PortfolioView,
        readings: list[Reading],
        warmup: bool,
    ) -> tuple[TradingSignal, ...]:
        day = delivery.session_date
        if day != self._date:
            self._date = day
            self._cohort.clear()
            self._completed = False
        for bar, values, previous in readings:
            window = self._returns.setdefault(bar.instrument_id, deque(maxlen=self.config.lookback))
            relative = values.get("relative")
            if previous is None or previous != delivery.previous_session_date or relative is None:
                window.clear()
            if relative is None or relative <= -1:
                continue
            window.append(1 + relative)
            atr = values.get("atr")
            absolute = values.get("absolute")
            if (
                len(window) == self.config.lookback
                and atr is not None
                and atr > 0
                and (not self.config.require_positive_absolute or absolute is not None)
            ):
                self._cohort[bar.instrument_id] = _Rank(
                    bar,
                    prod(window, start=Decimal("1")) - 1,
                    atr * self.config.atr_stop_multiplier,
                    not self.config.require_positive_absolute
                    or (absolute is not None and absolute > 0),
                )
        if (
            warmup
            or self._completed
            or day is None
            or day.weekday() not in self.config.rebalance_weekdays
            or len(self._cohort) != len(self.config.instruments)
            or delivery.session_close is None
            or context.current_time_utc - delivery.session_close
            > timedelta(seconds=self.config.close_max_age_seconds)
        ):
            return ()
        if not self._entry_gate(delivery):
            return ()
        self._completed = True
        ranked = sorted(
            (reading for reading in self._cohort.values() if reading.eligible),
            key=lambda row: (-row.score, row.bar.instrument_id),
        )[: self.config.top_k]
        selected = {row.bar.instrument_id for row in ranked}
        held = {name for name in self.config.instruments if portfolio.quantity_for(name) > 0}
        signals = [
            self._signal(
                context, self._cohort[name].bar, SignalDirection.EXIT, "rank_deterioration"
            )
            for name in sorted(held - selected - delivery.pending)
        ]
        signals.extend(
            self._signal(
                context, self._cohort[name].bar, SignalDirection.FLAT, "rank_cancel_pending_entry"
            )
            for name in sorted(delivery.working_entries - selected)
        )
        vacancies = max(0, self.config.top_k - len(held | delivery.pending))
        new = [row for row in ranked if row.bar.instrument_id not in held | delivery.pending]
        signals.extend(
            self._signal(
                context,
                row.bar,
                SignalDirection.LONG,
                "top_k_relative_strength",
                stop_distance=row.distance,
                relative_score=row.score,
            )
            for row in new[:vacancies]
        )
        return tuple(signals)


class BuyAndHoldBaseline(DeliveryStrategy[BuyAndHoldConfig]):
    strategy_id = "buy_and_hold_delivery_v1"

    def __init__(self, config: BuyAndHoldConfig):
        super().__init__(config)
        self._attempted = False
        self._cohort: dict[str, CandleObservation] = {}

    def _reset(self) -> None:
        self._attempted = False
        self._cohort.clear()

    def _decide(
        self,
        context: StrategyContext,
        delivery: DeliveryView,
        portfolio: PortfolioView,
        readings: list[Reading],
        warmup: bool,
    ) -> tuple[TradingSignal, ...]:
        if warmup or self._attempted:
            return ()
        self._cohort = {
            name: bar
            for name, bar in self._cohort.items()
            if bar.bar_close_time_utc == delivery.session_close
        }
        self._cohort.update((bar.instrument_id, bar) for bar, _, _ in readings)
        if (
            len(self._cohort) != len(self.config.instruments)
            or delivery.session_close is None
            or context.current_time_utc - delivery.session_close
            > timedelta(seconds=self.config.close_max_age_seconds)
        ):
            return ()
        self._attempted = True
        allocation = portfolio.available_cash * self.config.allocation_fraction / len(self._cohort)
        return tuple(
            self._signal(
                context,
                self._cohort[name],
                SignalDirection.LONG,
                "passive_initial_allocation",
                cash_budget=allocation,
            )
            for name in self.config.instruments
        )


class CashOnlyBaseline(DeliveryStrategy[CashOnlyConfig]):
    strategy_id = "cash_only_v1"

    def _decide(
        self,
        context: StrategyContext,
        delivery: DeliveryView,
        portfolio: PortfolioView,
        readings: list[Reading],
        warmup: bool,
    ) -> tuple[TradingSignal, ...]:
        return ()
