"""Deterministic infrastructure-verification strategies for Phase 2A replay tests ONLY.

These classes verify replay ordering, warm-up isolation, simultaneous observation batching,
higher-timeframe causality, and bar-close execution constraints. They do NOT represent
research or production trading strategies.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from decimal import Decimal

from quantedge.market_data import InstrumentRegistry, InstrumentType, Timeframe
from quantedge.strategies.contracts import (
    CandleObservation,
    ObservationBatch,
    SignalDirection,
    SignalLeg,
    StrategyConfigurationError,
    StrategyContext,
    StrategyState,
    TradingSignal,
    compute_deterministic_signal_id,
)


class BarCountProbeStrategy:
    """Minimal test strategy asserting causal bounds & emitting periodic deterministic probes.

    IS_TEST_ONLY_INFRASTRUCTURE_STRATEGY = True (not for live trading or alpha evaluation).
    """

    IS_TEST_ONLY_INFRASTRUCTURE_STRATEGY = True

    def __init__(
        self,
        *,
        strategy_id: str = "test_bar_count_probe_v1",
        target_instrument_id: str,
        timeframe: Timeframe = Timeframe.M1,
        emit_every_n_bars: int = 5,
        record_observations: bool = True,
        lookback_window_check: int = 0,
    ) -> None:
        if not target_instrument_id.strip():
            raise StrategyConfigurationError("target_instrument_id must not be empty.")
        if emit_every_n_bars < 1:
            raise StrategyConfigurationError("emit_every_n_bars must be >= 1.")
        self._strategy_id = strategy_id
        self._target_instrument_id = target_instrument_id.strip()
        self._timeframe = timeframe
        self._emit_every_n_bars = emit_every_n_bars
        self._record_observations = record_observations
        self._lookback_window_check = lookback_window_check

        self._bars_seen = 0
        self._warmup_bars_seen = 0
        self._signals_emitted = 0
        self._last_decision_time_utc: datetime | None = None
        self._finalized = False
        self._next_direction = SignalDirection.LONG
        self.observed_sequence: list[tuple[str, Timeframe, datetime, datetime]] = []

    @property
    def strategy_id(self) -> str:
        return self._strategy_id

    @property
    def required_timeframes(self) -> tuple[Timeframe, ...]:
        return (self._timeframe,)

    @property
    def config_digest(self) -> str:
        payload = {
            "class": "BarCountProbeStrategy",
            "strategy_id": self._strategy_id,
            "target_instrument_id": self._target_instrument_id,
            "timeframe": self._timeframe.value,
            "emit_every_n_bars": self._emit_every_n_bars,
            "lookback_window_check": self._lookback_window_check,
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    def validate_configuration(self, registry: InstrumentRegistry | None = None) -> None:
        if registry is not None:
            inst = registry.get(self._target_instrument_id)
            if inst.instrument_type == InstrumentType.INDEX or not any(
                spec.is_tradable for spec in inst.specifications
            ):
                raise StrategyConfigurationError(
                    f"Target instrument {self._target_instrument_id!r} cannot be signaled because "
                    "non-tradable INDEX instruments are ineligible for trade legs."
                )

    def initialize(self, *, tracked_instruments: tuple[str, ...], warmup_bars: int) -> None:
        if warmup_bars < 0:
            raise StrategyConfigurationError("warmup_bars must be >= 0.")
        if self._target_instrument_id not in tracked_instruments:
            raise StrategyConfigurationError(
                f"Target {self._target_instrument_id!r} is missing from tracked_instruments."
            )
        self._bars_seen = 0
        self._warmup_bars_seen = 0
        self._signals_emitted = 0
        self._last_decision_time_utc = None
        self._finalized = False
        self._next_direction = SignalDirection.LONG
        self.observed_sequence.clear()

    def _consume_batch_common(self, batch: ObservationBatch, context: StrategyContext) -> None:
        self._bars_seen += 1
        self._last_decision_time_utc = context.current_time_utc
        if self._record_observations:
            for obs in batch.observations:
                if obs.effective_availability_time_utc > context.current_time_utc:
                    raise _causality_error(obs, context.current_time_utc)
                self.observed_sequence.append(
                    (
                        obs.instrument_id,
                        obs.timeframe,
                        obs.effective_availability_time_utc,
                        obs.bar_open_time_utc,
                    )
                )
        if self._lookback_window_check > 0:
            hist = context.get_history(
                self._target_instrument_id,
                self._timeframe,
                limit=self._lookback_window_check,
            )
            for h_obs in hist:
                if h_obs.effective_availability_time_utc > context.current_time_utc:
                    raise _causality_error(h_obs, context.current_time_utc)

    def on_warmup_observation(self, batch: ObservationBatch, context: StrategyContext) -> None:
        self._warmup_bars_seen += 1
        self._consume_batch_common(batch, context)

    def on_market_observation(
        self, batch: ObservationBatch, context: StrategyContext
    ) -> tuple[TradingSignal, ...]:
        self._consume_batch_common(batch, context)
        matching = [
            obs
            for obs in batch.observations
            if obs.instrument_id == self._target_instrument_id and obs.timeframe == self._timeframe
        ]
        if not matching:
            return ()
        active_bars = self._bars_seen - self._warmup_bars_seen
        if active_bars % self._emit_every_n_bars != 0:
            return ()

        trigger_obs = matching[-1]
        leg = SignalLeg(instrument_id=self._target_instrument_id, direction=self._next_direction)
        sig = TradingSignal(
            signal_id=compute_deterministic_signal_id(
                strategy_id=self._strategy_id,
                event_time_utc=trigger_obs.event_time_utc,
                decision_time_utc=context.current_time_utc,
                sequence_number=trigger_obs.sequence_number,
                legs=(leg,),
            ),
            strategy_id=self._strategy_id,
            event_time_utc=trigger_obs.event_time_utc,
            decision_time_utc=context.current_time_utc,
            earliest_executable_time_utc=context.earliest_executable_time_utc,
            legs=(leg,),
            conviction=Decimal("1.0"),
            metadata={
                "trigger_bar_open_utc": trigger_obs.bar_open_time_utc.isoformat(),
                "trigger_bar_close_utc": trigger_obs.bar_close_time_utc.isoformat(),
                "active_bar_index": active_bars,
            },
        )
        self._signals_emitted += 1
        self._next_direction = (
            SignalDirection.EXIT
            if self._next_direction == SignalDirection.LONG
            else SignalDirection.LONG
        )
        return (sig,)

    def state(self) -> StrategyState:
        return StrategyState(
            strategy_id=self._strategy_id,
            bars_seen=self._bars_seen,
            warmup_bars_seen=self._warmup_bars_seen,
            signals_emitted=self._signals_emitted,
            last_decision_time_utc=self._last_decision_time_utc,
            finalized=self._finalized,
            custom_state={"next_direction": self._next_direction.value},
        )

    def finalize(self) -> StrategyState:
        self._finalized = True
        return self.state()


class MultiTimeframeProbeStrategy:
    """Test-only probe verifying primary + higher timeframe availability causality.

    IS_TEST_ONLY_INFRASTRUCTURE_STRATEGY = True.
    """

    IS_TEST_ONLY_INFRASTRUCTURE_STRATEGY = True

    def __init__(
        self,
        *,
        strategy_id: str = "test_mtf_probe_v1",
        target_instrument_id: str,
        primary_timeframe: Timeframe = Timeframe.M1,
        higher_timeframe: Timeframe = Timeframe.M5,
    ) -> None:
        if primary_timeframe == higher_timeframe:
            raise StrategyConfigurationError("primary_timeframe and higher_timeframe must differ.")
        self._strategy_id = strategy_id
        self._target_instrument_id = target_instrument_id.strip()
        self._primary_timeframe = primary_timeframe
        self._higher_timeframe = higher_timeframe
        self._bars_seen = 0
        self._warmup_bars_seen = 0
        self._signals_emitted = 0
        self._last_decision_time_utc: datetime | None = None
        self._finalized = False
        self.higher_tf_snapshots: list[tuple[datetime, datetime | None]] = []

    @property
    def strategy_id(self) -> str:
        return self._strategy_id

    @property
    def required_timeframes(self) -> tuple[Timeframe, ...]:
        return (self._primary_timeframe, self._higher_timeframe)

    @property
    def config_digest(self) -> str:
        payload = {
            "class": "MultiTimeframeProbeStrategy",
            "strategy_id": self._strategy_id,
            "target_instrument_id": self._target_instrument_id,
            "primary_timeframe": self._primary_timeframe.value,
            "higher_timeframe": self._higher_timeframe.value,
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    def validate_configuration(self, registry: InstrumentRegistry | None = None) -> None:
        if registry is not None:
            inst = registry.get(self._target_instrument_id)
            if inst.instrument_type == InstrumentType.INDEX or not any(
                spec.is_tradable for spec in inst.specifications
            ):
                raise StrategyConfigurationError(
                    f"Target instrument {self._target_instrument_id!r} is non-tradable."
                )

    def initialize(self, *, tracked_instruments: tuple[str, ...], warmup_bars: int) -> None:
        if warmup_bars < 0:
            raise StrategyConfigurationError("warmup_bars must be >= 0.")
        self._bars_seen = 0
        self._warmup_bars_seen = 0
        self._signals_emitted = 0
        self._last_decision_time_utc = None
        self._finalized = False
        self.higher_tf_snapshots.clear()

    def _record_step(self, context: StrategyContext) -> None:
        self._bars_seen += 1
        self._last_decision_time_utc = context.current_time_utc
        latest_htf = context.get_latest(self._target_instrument_id, self._higher_timeframe)
        if (
            latest_htf is not None
            and latest_htf.effective_availability_time_utc > context.current_time_utc
        ):
            raise _causality_error(latest_htf, context.current_time_utc)
        self.higher_tf_snapshots.append(
            (
                context.current_time_utc,
                latest_htf.bar_close_time_utc if latest_htf is not None else None,
            )
        )

    def on_warmup_observation(self, batch: ObservationBatch, context: StrategyContext) -> None:
        del batch
        self._warmup_bars_seen += 1
        self._record_step(context)

    def on_market_observation(
        self, batch: ObservationBatch, context: StrategyContext
    ) -> tuple[TradingSignal, ...]:
        self._record_step(context)
        htf_bars = [
            obs
            for obs in batch.observations
            if obs.instrument_id == self._target_instrument_id
            and obs.timeframe == self._higher_timeframe
        ]
        if not htf_bars:
            return ()
        trigger = htf_bars[-1]
        leg = SignalLeg(instrument_id=self._target_instrument_id, direction=SignalDirection.LONG)
        sig = TradingSignal(
            signal_id=compute_deterministic_signal_id(
                strategy_id=self._strategy_id,
                event_time_utc=trigger.event_time_utc,
                decision_time_utc=context.current_time_utc,
                sequence_number=trigger.sequence_number,
                legs=(leg,),
            ),
            strategy_id=self._strategy_id,
            event_time_utc=trigger.event_time_utc,
            decision_time_utc=context.current_time_utc,
            earliest_executable_time_utc=context.earliest_executable_time_utc,
            legs=(leg,),
            conviction=Decimal("0.5"),
            metadata={"htf_close_utc": trigger.bar_close_time_utc.isoformat()},
        )
        self._signals_emitted += 1
        return (sig,)

    def state(self) -> StrategyState:
        return StrategyState(
            strategy_id=self._strategy_id,
            bars_seen=self._bars_seen,
            warmup_bars_seen=self._warmup_bars_seen,
            signals_emitted=self._signals_emitted,
            last_decision_time_utc=self._last_decision_time_utc,
            finalized=self._finalized,
        )

    def finalize(self) -> StrategyState:
        self._finalized = True
        return self.state()


def _causality_error(
    obs: CandleObservation, current_time_utc: datetime
) -> StrategyConfigurationError:
    return StrategyConfigurationError(
        f"Look-ahead violation: observed {obs.instrument_id} {obs.timeframe.value} "
        f"avail={obs.effective_availability_time_utc.isoformat()} > "
        f"now={current_time_utc.isoformat()}"
    )
