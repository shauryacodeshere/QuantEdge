"""Long-only intraday research signals from completed candles and native features."""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from types import MappingProxyType
from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.features import (
    EvidenceQuality,
    FeatureKind,
    FeatureSpec,
    FeatureStatus,
    FeatureView,
    TrendDirection,
    TrendStrength,
)
from quantedge.features.contracts import feature_digest
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    InstrumentRegistry,
    InstrumentType,
    Timeframe,
)
from quantedge.strategies.contracts import (
    CandleObservation,
    FeatureStrategyContext,
    ObservationBatch,
    SignalDirection,
    SignalLeg,
    StrategyConfigurationError,
    StrategyContext,
    StrategyState,
    TradingSignal,
    compute_deterministic_signal_id,
)


@dataclass(frozen=True, slots=True)
class IntradaySession:
    opening: datetime
    closing: datetime
    entry_deadline: datetime
    liquidation_cutoff: datetime
    segments: tuple[tuple[datetime, datetime], ...]


@dataclass(frozen=True, slots=True)
class IntradayView:
    """Entry execution times known at this decision, plus working orders."""

    session: IntradaySession | None
    pending: frozenset[str]
    held_since: Mapping[str, datetime]

    def __post_init__(self) -> None:
        object.__setattr__(self, "held_since", MappingProxyType(dict(self.held_since)))


@runtime_checkable
class IntradayStrategyContext(FeatureStrategyContext, Protocol):
    @property
    def intraday_view(self) -> IntradayView | None: ...


class IntradayConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    schema_version: Literal["1.0"] = "1.0"
    timeframe: Timeframe = Timeframe.M1
    entry_minutes_from_open: int = Field(default=120, ge=1, le=720)
    max_signal_age_seconds: int = Field(default=60, ge=0, le=3600)
    confirmation_bars: int = Field(default=2, ge=1, le=100)
    stop_fraction: Decimal = Field(default=Decimal("0.01"), gt=0, le=Decimal("0.5"))
    atr_multiplier: Decimal | None = Field(default=None, gt=0, le=100)
    atr_period: int = Field(default=14, ge=1, le=1000)
    rvol_minimum: Decimal | None = Field(default=None, gt=0)
    rvol_period: int = Field(default=20, ge=1, le=1000)
    regime_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def _intraday(self) -> "IntradayConfig":
        if self.timeframe.minutes is None:
            raise ValueError("An intraday timeframe is required.")
        return self


class OpeningRangeConfig(IntradayConfig):
    range_minutes: int = Field(default=15, ge=1, le=180)

    @model_validator(mode="after")
    def _range(self) -> "OpeningRangeConfig":
        width = self.timeframe.minutes
        if (
            width is None
            or self.range_minutes % width
            or self.range_minutes >= (self.entry_minutes_from_open)
        ):
            raise ValueError("Opening range must align to the timeframe and precede entry cutoff.")
        return self


class VwapTrendConfig(IntradayConfig):
    fast_ema: int = Field(default=9, ge=1, le=1000)
    slow_ema: int = Field(default=21, ge=2, le=1000)
    pullback_tolerance: Decimal = Field(default=Decimal("0.003"), ge=0, lt=1)
    adx_minimum: Decimal | None = Field(default=None, gt=0, le=100)
    adx_period: int = Field(default=14, ge=1, le=1000)

    @model_validator(mode="after")
    def _ema_order(self) -> "VwapTrendConfig":
        if self.fast_ema >= self.slow_ema:
            raise ValueError("Fast EMA period must precede slow EMA period.")
        return self


class MeanReversionConfig(IntradayConfig):
    period: int = Field(default=20, ge=2, le=1000)
    entry_z: Decimal = Field(default=Decimal("2"), gt=0)
    recovery_z: Decimal = Field(default=Decimal("1"), ge=0)
    maximum_hold_minutes: int = Field(default=30, ge=1, le=720)

    @model_validator(mode="after")
    def _recovery(self) -> "MeanReversionConfig":
        if self.recovery_z >= self.entry_z:
            raise ValueError("Recovery Z magnitude must be smaller than entry deviation.")
        return self


@dataclass(slots=True)
class _State:
    opening: datetime | None = None
    last_close: datetime | None = None
    last_close_scaled: int | None = None
    prev_close_scaled: int | None = None
    range_high: Decimal | None = None
    range_complete: bool = False
    range_broken: bool = False
    breakout_consumed: bool = False
    armed: bool = False
    confirmations: int = 0

    def reset_setup(self) -> None:
        self.armed = False
        self.confirmations = 0


@dataclass(frozen=True, slots=True)
class _Entry:
    reason: str
    target: Decimal | None = None


class IntradayStrategy[ConfigT: IntradayConfig](ABC):
    """Shared callback, clocks and evidence checks. Order sizing belongs to the portfolio."""

    strategy_id: str
    requires_weak_trend = False

    def __init__(self, config: ConfigT):
        self.config = config
        self._features = self._strategy_features()
        if config.atr_multiplier is not None:
            self._features["atr"] = self._feature(FeatureKind.ATR, config.atr_period)
        if config.rvol_minimum is not None:
            self._features["rvol"] = self._feature(FeatureKind.RVOL, config.rvol_period)
        self._feature_ids = {name: spec.feature_id for name, spec in self._features.items()}
        self._states: dict[str, _State] = {}
        self._bars = self._warmup = self._signals = 0
        self._decision: datetime | None = None
        self._finalized = False

    def _feature(self, kind: FeatureKind, periods: int = 1) -> FeatureSpec:
        return FeatureSpec(kind=kind, timeframe=self.config.timeframe, periods=periods)

    @property
    def required_timeframes(self) -> tuple[Timeframe, ...]:
        return (self.config.timeframe,)

    @property
    def required_features(self) -> tuple[FeatureSpec, ...]:
        return tuple(self._features.values())

    @property
    def config_digest(self) -> str:
        return feature_digest(
            {"strategy_id": self.strategy_id, **self.config.model_dump(mode="json")}
        )

    def validate_configuration(self, registry: InstrumentRegistry | None = None) -> None:
        if registry is None:
            raise StrategyConfigurationError("Intraday strategies require an instrument registry.")

    def initialize(self, *, tracked_instruments: tuple[str, ...], warmup_bars: int) -> None:
        self._states = {name: _State() for name in tracked_instruments}
        self._bars = self._warmup = self._signals = 0
        self._decision = None
        self._finalized = False

    def state(self) -> StrategyState:
        return StrategyState(
            strategy_id=self.strategy_id,
            bars_seen=self._bars,
            warmup_bars_seen=self._warmup,
            signals_emitted=self._signals,
            last_decision_time_utc=self._decision,
            finalized=self._finalized,
            custom_state={"instrument_states": len(self._states)},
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
        if not isinstance(context, IntradayStrategyContext) or context.intraday_view is None:
            raise StrategyConfigurationError(
                "Intraday strategies require the managed replay context."
            )
        view = context.intraday_view
        portfolio = context.portfolio_snapshot
        if portfolio is None:
            raise StrategyConfigurationError("Intraday strategies require recognized accounting.")
        decision = context.current_time_utc
        if self._decision is not None and decision <= self._decision:
            return ()
        self._decision = decision
        session = view.session
        if session is None:
            return ()
        features = context.feature_view
        signals = []
        # Range construction can use each visible bar. A signal uses only the latest bar
        # in the decision for that instrument, matching the current feature view.
        bars = sorted(
            (bar for bar in batch.observations if bar.timeframe == self.config.timeframe),
            key=lambda bar: (bar.instrument_id, bar.bar_open_time_utc),
        )
        latest = {bar.instrument_id: bar for bar in bars}
        for bar in bars:
            if not session.opening <= bar.bar_open_time_utc < session.closing:
                continue
            state = self._states[bar.instrument_id]
            if state.opening != session.opening:
                state = self._states[bar.instrument_id] = _State(opening=session.opening)
            if state.last_close is not None and bar.bar_open_time_utc < state.last_close:
                continue
            contiguous = state.last_close == bar.bar_open_time_utc
            if not contiguous:
                state.reset_setup()
            state.last_close = bar.bar_close_time_utc
            state.prev_close_scaled = state.last_close_scaled if contiguous else None
            state.last_close_scaled = None
            self._bars += 1
            self._warmup += int(warmup)
            if not self._eligible(bar, decision, session):
                state.reset_setup()
                if state.opening == bar.bar_open_time_utc or not state.range_complete:
                    state.range_broken = True
                continue
            state.last_close_scaled = bar.close_scaled
            self._observe_bar(state, bar, session, contiguous)
            if (
                warmup
                or latest[bar.instrument_id] is not bar
                or decision >= session.liquidation_cutoff
            ):
                continue
            instrument = context.get_instrument_metadata(bar.instrument_id)
            if (
                instrument is None
                or instrument.instrument_type != InstrumentType.EQUITY
                or bar.instrument_id in view.pending
            ):
                state.reset_setup()
                continue
            values = self._values(features, bar, decision)
            held = portfolio.quantity_for(bar.instrument_id)
            if held > 0:
                state.reset_setup()
                reason = self._exit(bar, values)
                if reason:
                    signals.append(self._signal(bar, context, SignalDirection.EXIT, reason))
                continue
            if decision >= session.entry_deadline or (
                context.earliest_executable_time_utc >= session.entry_deadline
            ):
                state.reset_setup()
                continue
            distance = self._stop_distance(bar, values)
            if distance is None or not self._filters(features, bar, decision, values):
                state.reset_setup()
                continue
            entry = self._entry(state, bar, values)
            if entry:
                signals.append(
                    self._signal(
                        bar,
                        context,
                        SignalDirection.LONG,
                        entry.reason,
                        deadline=session.entry_deadline,
                        distance=distance,
                        target=entry.target,
                    )
                )
        self._signals += len(signals)
        return tuple(signals)

    def _eligible(self, bar: CandleObservation, now: datetime, session: IntradaySession) -> bool:
        return (
            bar.adjustment_status == AdjustmentStatus.RAW
            and bar.is_complete
            and bar.availability_source == AvailabilitySource.OBSERVED
            and bar.availability_time_utc == bar.effective_availability_time_utc
            and bar.bar_open_time_utc
            < bar.bar_close_time_utc
            <= bar.event_time_utc
            <= bar.effective_availability_time_utc
            <= now
            and now - bar.bar_close_time_utc
            <= timedelta(seconds=self.config.max_signal_age_seconds)
            and 0
            < bar.low_scaled
            <= min(bar.open_scaled, bar.close_scaled)
            <= max(bar.open_scaled, bar.close_scaled)
            <= bar.high_scaled
            and any(
                a <= bar.bar_open_time_utc < bar.bar_close_time_utc <= b
                for a, b in session.segments
            )
        )

    def _values(
        self, view: FeatureView | None, bar: CandleObservation, now: datetime
    ) -> dict[str, Decimal]:
        values = {}
        if view is not None and view.decision_time_utc == now:
            for name, identity in self._feature_ids.items():
                row = view.get(bar.instrument_id, bar.timeframe, identity)
                if (
                    row is not None
                    and row.status == FeatureStatus.VALID
                    and row.value is not None
                    and row.bar_close_time_utc == bar.bar_close_time_utc
                    and row.effective_availability_time_utc == bar.effective_availability_time_utc
                    and row.adjustment_status == AdjustmentStatus.RAW
                    and row.includes_estimated_inputs is False
                ):
                    values[name] = Decimal(str(row.value))
        return values

    def _filters(
        self,
        view: FeatureView | None,
        bar: CandleObservation,
        decision: datetime,
        values: dict[str, Decimal],
    ) -> bool:
        if self.config.rvol_minimum is not None and (
            "rvol" not in values or values["rvol"] < self.config.rvol_minimum
        ):
            return False
        if self.config.regime_id is None:
            return True
        if view is None or view.decision_time_utc != decision:
            return False
        row = view.get_regime(bar.instrument_id, bar.timeframe, self.config.regime_id)
        if (
            row is None
            or row.adjustment_status != AdjustmentStatus.RAW
            or row.bar_close_time_utc != bar.bar_close_time_utc
            or row.effective_availability_time_utc != bar.effective_availability_time_utc
        ):
            return False
        evidence = row.strength_evidence if self.requires_weak_trend else row.direction_evidence
        return (
            evidence.quality == EvidenceQuality.SUFFICIENT
            and evidence.includes_estimated_inputs is False
            and (
                row.strength == TrendStrength.WEAK
                if self.requires_weak_trend
                else row.direction == TrendDirection.BULLISH
            )
        )

    def _stop_distance(self, bar: CandleObservation, values: dict[str, Decimal]) -> Decimal | None:
        multiplier = self.config.atr_multiplier
        if multiplier is None:
            return bar.close_decimal() * self.config.stop_fraction
        atr = values.get("atr")
        return atr * multiplier if atr is not None and atr > 0 else None

    def _signal(
        self,
        bar: CandleObservation,
        context: StrategyContext,
        direction: SignalDirection,
        reason: str,
        *,
        deadline: datetime | None = None,
        distance: Decimal | None = None,
        target: Decimal | None = None,
    ) -> TradingSignal:
        legs = (SignalLeg(instrument_id=bar.instrument_id, direction=direction),)
        metadata: dict[str, str | int | float] = {
            "reason": reason,
            "reference_price": str(bar.close_decimal()),
        }
        if distance is not None:
            metadata["stop_distance"] = str(distance)
        if target is not None:
            metadata["target_price"] = str(target)
        return TradingSignal(
            signal_id=compute_deterministic_signal_id(
                strategy_id=self.strategy_id,
                event_time_utc=bar.event_time_utc,
                decision_time_utc=context.current_time_utc,
                sequence_number=bar.sequence_number,
                legs=legs,
            ),
            strategy_id=self.strategy_id,
            event_time_utc=bar.event_time_utc,
            decision_time_utc=context.current_time_utc,
            earliest_executable_time_utc=context.earliest_executable_time_utc,
            valid_until_utc=deadline,
            legs=legs,
            conviction=Decimal("1"),
            metadata=metadata,
        )

    def _confirm(self, state: _State, condition: bool) -> bool:
        state.confirmations = (
            min(state.confirmations + 1, self.config.confirmation_bars + 1) if condition else 0
        )
        return state.confirmations == self.config.confirmation_bars

    def _observe_bar(
        self, state: _State, bar: CandleObservation, session: IntradaySession, contiguous: bool
    ) -> None:
        """Optional observation hook for features local to a strategy."""
        return None

    @abstractmethod
    def _strategy_features(self) -> dict[str, FeatureSpec]: ...

    @abstractmethod
    def _entry(
        self, state: _State, bar: CandleObservation, values: dict[str, Decimal]
    ) -> _Entry | None: ...

    def _exit(
        self,
        bar: CandleObservation,
        values: dict[str, Decimal],
    ) -> str | None:
        return None


class OpeningRangeBreakout(IntradayStrategy[OpeningRangeConfig]):
    strategy_id = "opening_range_breakout_v1"

    def __init__(self, config: OpeningRangeConfig | None = None):
        super().__init__(config or OpeningRangeConfig())

    def _strategy_features(self) -> dict[str, FeatureSpec]:
        return {}

    def _observe_bar(
        self, state: _State, bar: CandleObservation, session: IntradaySession, contiguous: bool
    ) -> None:
        end = session.opening + timedelta(minutes=self.config.range_minutes)
        if state.range_complete and state.range_high is not None:
            if bar.close_decimal() <= state.range_high:
                state.breakout_consumed = False
            return
        if state.range_broken or bar.bar_close_time_utc > end:
            return
        if not contiguous and bar.bar_open_time_utc != session.opening:
            state.range_broken = True
            return
        high = bar.high_decimal()
        state.range_high = high if state.range_high is None else max(state.range_high, high)
        state.range_complete = bar.bar_close_time_utc == end

    def _entry(
        self, state: _State, bar: CandleObservation, values: dict[str, Decimal]
    ) -> _Entry | None:
        crossed = (
            state.range_complete
            and state.range_high is not None
            and (bar.close_decimal() > state.range_high)
        )
        if not state.breakout_consumed and self._confirm(state, crossed):
            state.breakout_consumed = True
            return _Entry("opening_range_breakout")
        return None


class VwapTrendFollowing(IntradayStrategy[VwapTrendConfig]):
    strategy_id = "vwap_trend_following_v1"

    def __init__(self, config: VwapTrendConfig | None = None):
        super().__init__(config or VwapTrendConfig())

    def _strategy_features(self) -> dict[str, FeatureSpec]:
        values = {
            "vwap": self._feature(FeatureKind.SESSION_VWAP),
            "fast": self._feature(FeatureKind.EMA, self.config.fast_ema),
            "slow": self._feature(FeatureKind.EMA, self.config.slow_ema),
        }
        if self.config.adx_minimum is not None:
            values["adx"] = self._feature(FeatureKind.ADX, self.config.adx_period)
        return values

    def _entry(
        self, state: _State, bar: CandleObservation, values: dict[str, Decimal]
    ) -> _Entry | None:
        adx = self.config.adx_minimum
        if not {"vwap", "fast", "slow"} <= values.keys() or (
            adx is not None and values.get("adx", Decimal("-1")) < adx
        ):
            state.reset_setup()
            return None
        close, vwap = bar.close_decimal(), values["vwap"]
        if values["fast"] <= values["slow"] or close < vwap * (1 - self.config.pullback_tolerance):
            state.reset_setup()
        elif close <= vwap:
            state.armed = True
            state.confirmations = 0
        elif state.armed and self._confirm(state, True):
            state.reset_setup()
            return _Entry("vwap_recovery")
        return None

    def _exit(
        self,
        bar: CandleObservation,
        values: dict[str, Decimal],
    ) -> str | None:
        if ("vwap" in values and bar.close_decimal() <= values["vwap"]) or (
            {"fast", "slow"} <= values.keys() and values["fast"] <= values["slow"]
        ):
            return "vwap_trend_invalidated"
        return None


class StatisticalMeanReversion(IntradayStrategy[MeanReversionConfig]):
    strategy_id = "statistical_mean_reversion_v1"
    requires_weak_trend = True

    def __init__(self, config: MeanReversionConfig | None = None):
        super().__init__(config or MeanReversionConfig())

    def _strategy_features(self) -> dict[str, FeatureSpec]:
        return {
            "z": self._feature(FeatureKind.Z_SCORE, self.config.period),
            "mean": self._feature(FeatureKind.SMA, self.config.period),
        }

    def _entry(
        self, state: _State, bar: CandleObservation, values: dict[str, Decimal]
    ) -> _Entry | None:
        if not {"z", "mean"} <= values.keys() or bar.close_decimal() >= values["mean"]:
            state.reset_setup()
            return None
        z = values["z"]
        if z <= -self.config.entry_z:
            state.armed = True
            state.confirmations = 0
        elif state.armed and self._confirm(
            state,
            z >= -self.config.recovery_z
            and state.prev_close_scaled is not None
            and bar.close_scaled > state.prev_close_scaled,
        ):
            state.reset_setup()
            return _Entry("negative_z_recovery", values["mean"])
        return None
