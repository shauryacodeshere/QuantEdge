"""Unit tests for Phase 2A strategy, portfolio proposal, clock, and backtest contracts."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting import (
    AvailabilityPolicy,
    BacktestConfig,
    BacktestLookaheadError,
    BacktestSimulationPolicy,
    ExecutionTimingPolicy,
    ResearchRunMode,
    SessionFilterPolicy,
    SimulationClock,
    TimeBoundedStrategyContext,
    assert_signal_not_executable_before,
)
from quantedge.core import ExecutionMode
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    Exchange,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SettlementType,
    Timeframe,
)
from quantedge.portfolio import OrderIntent, OrderIntentLeg, OrderSide, OrderType
from quantedge.strategies import (
    BarCountProbeStrategy,
    CandleObservation,
    ObservationBatch,
    SignalDirection,
    SignalLeg,
    StrategyConfigurationError,
    TradingSignal,
    compute_deterministic_signal_id,
)


def _obs(
    inst_id: str,
    open_utc: datetime,
    *,
    tf: Timeframe = Timeframe.M1,
    avail_utc: datetime | None = None,
    seq: int = 1,
) -> CandleObservation:
    close_utc = open_utc + (timedelta(minutes=5) if tf == Timeframe.M5 else timedelta(minutes=1))
    eff_avail = avail_utc or close_utc
    return CandleObservation(
        instrument_id=inst_id,
        timeframe=tf,
        bar_open_time_utc=open_utc,
        bar_close_time_utc=close_utc,
        event_time_utc=close_utc,
        availability_time_utc=eff_avail,
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        effective_availability_time_utc=eff_avail,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        open_scaled=1_000_000,
        high_scaled=1_050_000,
        low_scaled=990_000,
        close_scaled=1_025_000,
        volume=100,
        is_complete=True,
        quality_flags=(),
        sequence_number=seq,
    )


@pytest.mark.unit
def test_simulation_clock_monotonicity_and_same_bar_open_prevention() -> None:
    clock = SimulationClock(execution_timing=ExecutionTimingPolicy(execution_delay_seconds=1))
    t0 = datetime(2025, 1, 6, 3, 45, tzinfo=UTC)  # 09:15 IST bar_open
    t1 = t0 + timedelta(minutes=1)  # 09:16 IST bar_close
    t2 = t1 + timedelta(minutes=1)

    dec_t1, exec_t1 = clock.advance_to(t1, is_warmup=False, event_count=2)
    assert dec_t1 == t1
    assert exec_t1 == t1 + timedelta(seconds=1)

    # Naive rejected
    with pytest.raises(BacktestLookaheadError, match="timezone-aware"):
        clock.advance_to(datetime(2025, 1, 6, 3, 47), is_warmup=False)

    # Equal timestamp rejected (simultaneous events must share one batch)
    with pytest.raises(BacktestLookaheadError, match="Duplicate decision tick"):
        clock.advance_to(t1, is_warmup=False)

    # Backwards clock movement rejected
    with pytest.raises(BacktestLookaheadError, match="Clock reversal prevented"):
        clock.advance_to(t0, is_warmup=False)

    clock.advance_to(t2, is_warmup=False, event_count=1)
    assert clock.snapshot().steps_executed == 2

    # Same-bar open execution regression:
    # Signal generated at bar_close (t1) cannot declare earliest_executable_time = bar_open (t0)
    trigger = _obs("NSE:EQ:SYNTH_A", t0)
    leg = SignalLeg(instrument_id="NSE:EQ:SYNTH_A", direction=SignalDirection.LONG)
    with pytest.raises(ValueError, match="earliest_executable_time_utc"):
        TradingSignal(
            signal_id="sig_bad_same_bar_open",
            strategy_id="test_strat",
            event_time_utc=t1,
            decision_time_utc=t1,
            earliest_executable_time_utc=t0,
            legs=(leg,),
            conviction=Decimal("1.0"),
        )

    valid_sig = TradingSignal(
        signal_id=compute_deterministic_signal_id(
            strategy_id="test_strat",
            event_time_utc=t1,
            decision_time_utc=t1,
            sequence_number=1,
            legs=(leg,),
        ),
        strategy_id="test_strat",
        event_time_utc=t1,
        decision_time_utc=t1,
        earliest_executable_time_utc=exec_t1,
        legs=(leg,),
        conviction=Decimal("1.0"),
    )
    # Attempting to fill a close signal at that same candle's open (t0) MUST fail
    with pytest.raises(BacktestLookaheadError, match="Same-bar open execution forbidden"):
        assert_signal_not_executable_before(
            valid_sig,
            proposed_execution_time_utc=t0,
            trigger_observation=trigger,
        )
    # Attempting to execute before execution_delay_seconds (t1 before t1+1s) MUST fail
    with pytest.raises(BacktestLookaheadError, match="Premature execution rejected"):
        assert_signal_not_executable_before(
            valid_sig,
            proposed_execution_time_utc=t1,
            trigger_observation=trigger,
        )
    # Executing at or after earliest_executable_time succeeds
    assert_signal_not_executable_before(
        valid_sig, proposed_execution_time_utc=exec_t1, trigger_observation=trigger
    )


@pytest.mark.unit
def test_time_bounded_context_rejects_future_and_caps_buffer() -> None:
    t0 = datetime(2025, 1, 6, 3, 45, tzinfo=UTC)
    t1 = t0 + timedelta(minutes=1)
    t2 = t1 + timedelta(minutes=1)

    ctx = TimeBoundedStrategyContext(
        strategy_id="s1",
        tracked_instruments=("NSE:EQ:A",),
        max_history_window=2,
    )
    future_obs = _obs("NSE:EQ:A", t1, avail_utc=t2)
    with pytest.raises(BacktestLookaheadError, match="Future observation"):
        ctx.begin_tick(
            decision_time_utc=t1,
            earliest_executable_time_utc=t1,
            is_warmup=False,
            observations=(future_obs,),
        )

    # Bounded buffer keeps peak <= max_history_window (2) across 10 observations
    for idx in range(10):
        open_i = t0 + timedelta(minutes=idx)
        close_i = open_i + timedelta(minutes=1)
        ctx.begin_tick(
            decision_time_utc=close_i,
            earliest_executable_time_utc=close_i,
            is_warmup=False,
            observations=(_obs("NSE:EQ:A", open_i, seq=idx + 1),),
        )
    assert ctx.peak_buffer_items == 2
    hist = ctx.get_history("NSE:EQ:A", Timeframe.M1)
    assert len(hist) == 2
    assert hist[0].bar_open_time_utc == t0 + timedelta(minutes=8)
    assert hist[-1].close_decimal() == Decimal("102.5000")


@pytest.mark.unit
def test_config_governance_guards_order_intent_and_index_signal_rejection() -> None:
    t0 = datetime(2025, 1, 6, 3, 45, tzinfo=UTC)
    t1 = t0 + timedelta(minutes=1)

    # AUTHORITATIVE_BACKTEST rejects synthetic / unverified shortcuts cleanly
    with pytest.raises(ValueError, match="AUTHORITATIVE_BACKTEST strictly forbids"):
        BacktestConfig(
            strategy_id="s1",
            dataset_id="ds",
            dataset_version="v1",
            instrument_ids=("NSE:EQ:A",),
            timeframes=(Timeframe.M1,),
            start_time_utc=t0,
            end_time_utc=t1,
            run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
            allow_synthetic_data=True,
        )
    with pytest.raises(ValueError, match="allow_unknown_availability=True"):
        BacktestConfig(
            strategy_id="s1",
            dataset_id="ds",
            dataset_version="v1",
            instrument_ids=("NSE:EQ:A",),
            timeframes=(Timeframe.M1,),
            start_time_utc=t0,
            end_time_utc=t1,
            run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
            simulation_policy=BacktestSimulationPolicy(allow_unknown_availability=True),
        )

    # OrderIntent separates proposal contracts cleanly and forbids RESEARCH mode
    with pytest.raises(ValueError, match="cannot be 'research'"):
        OrderIntent(
            intent_id="intent_001",
            idempotency_key="idem_key_001",
            signal_id="sig_000001",
            strategy_id="s1",
            execution_mode=ExecutionMode.RESEARCH,
            event_time_utc=t1,
            processing_time_utc=t1,
            earliest_executable_time_utc=t1 + timedelta(seconds=1),
            legs=(OrderIntentLeg(instrument_id="NSE:EQ:A", side=OrderSide.BUY, quantity=10),),
            estimated_notional=Decimal("1025.00"),
            estimated_margin_required=Decimal("1025.00"),
        )
    intent = OrderIntent(
        intent_id="intent_001",
        idempotency_key="idem_key_001",
        signal_id="sig_000001",
        strategy_id="s1",
        execution_mode=ExecutionMode.BACKTEST,
        event_time_utc=t1,
        processing_time_utc=t1,
        earliest_executable_time_utc=t1 + timedelta(seconds=1),
        legs=(
            OrderIntentLeg(
                instrument_id="NSE:EQ:A",
                side=OrderSide.BUY,
                quantity=10,
                order_type=OrderType.LIMIT,
                limit_price=Decimal("102.50"),
            ),
        ),
        estimated_notional=Decimal("1025.00"),
        estimated_margin_required=Decimal("1025.00"),
    )
    assert intent.execution_mode == ExecutionMode.BACKTEST

    # BarCountProbeStrategy rejects non-tradable INDEX as signaling leg
    from datetime import date

    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:IDX:NIFTY50",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="NIFTY50",
                settlement_type=SettlementType.NONE,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=False,
                    ),
                ),
            )
        ]
    )
    idx_strat = BarCountProbeStrategy(target_instrument_id="NSE:IDX:NIFTY50")
    with pytest.raises(StrategyConfigurationError, match="non-tradable INDEX"):
        idx_strat.validate_configuration(registry=reg)
    assert ObservationBatch is not None
    assert AvailabilityPolicy.OBSERVED_ONLY is not None
    assert SessionFilterPolicy.VERIFIED_REGULAR_ONLY is not None


@pytest.mark.unit
def test_audit_subsecond_execution_delay_limit_zero_and_authoritative_config_bypasses() -> None:
    from quantedge.storage import IntegrityCheckMode

    # 1. Context get_history(..., limit=0) must return () rather than slicing the entire deque
    t_open = datetime(2025, 1, 6, 3, 45, tzinfo=UTC)  # 09:15:00 IST
    t_close = t_open + timedelta(minutes=1)  # 09:16:00 IST
    t_avail = t_close + timedelta(milliseconds=250)  # 09:16:00.250 IST
    ctx = TimeBoundedStrategyContext(
        strategy_id="s1", tracked_instruments=("NSE:EQ:A",), max_history_window=5
    )
    obs = _obs("NSE:EQ:A", t_open, avail_utc=t_avail)
    ctx.begin_tick(
        decision_time_utc=t_avail,
        earliest_executable_time_utc=t_avail,
        is_warmup=False,
        observations=(obs,),
    )
    assert ctx.get_history("NSE:EQ:A", Timeframe.M1, limit=0) == ()

    # 2. Subsecond availability (09:16:00.250) cannot fill at 09:16:00.000
    clock = SimulationClock(execution_timing=ExecutionTimingPolicy(execution_delay_seconds=0))
    dec_dt, exec_dt = clock.advance_to(t_avail, is_warmup=False, event_count=1)
    assert dec_dt == t_avail
    assert exec_dt == t_avail

    leg = SignalLeg(instrument_id="NSE:EQ:A", direction=SignalDirection.LONG)
    sig = TradingSignal(
        signal_id="sig_subsec_001",
        strategy_id="s1",
        event_time_utc=t_close,
        decision_time_utc=t_avail,
        earliest_executable_time_utc=exec_dt,
        legs=(leg,),
        conviction=Decimal("1.0"),
    )
    with pytest.raises(BacktestLookaheadError, match="Premature execution rejected"):
        assert_signal_not_executable_before(
            sig, proposed_execution_time_utc=t_close, trigger_observation=obs
        )

    # OrderIntent rejects earliest_executable_time (09:16:00.000) < processing_time
    with pytest.raises(ValueError, match=r"09:16:00\.250"):
        OrderIntent(
            intent_id="intent_subsec_bad",
            idempotency_key="idem_subsec_bad",
            signal_id=sig.signal_id,
            strategy_id="s1",
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=t_close,
            processing_time_utc=t_avail,
            earliest_executable_time_utc=t_close,
            legs=(OrderIntentLeg(instrument_id="NSE:EQ:A", side=OrderSide.BUY, quantity=1),),
            estimated_notional=Decimal("102.50"),
            estimated_margin_required=Decimal("102.50"),
        )

    # 3. AUTHORITATIVE_BACKTEST blocks diagnostic policy bypasses cleanly
    with pytest.raises(ValueError, match="ALLOW_UNVERIFIED_CALENDAR"):
        BacktestConfig(
            strategy_id="s1",
            dataset_id="ds",
            dataset_version="v1",
            instrument_ids=("NSE:EQ:A",),
            timeframes=(Timeframe.M1,),
            start_time_utc=t_open,
            end_time_utc=t_close,
            run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
            simulation_policy=BacktestSimulationPolicy(
                session_filter_policy=SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR
            ),
        )
    with pytest.raises(ValueError, match="exclude_post_close=True"):
        BacktestConfig(
            strategy_id="s1",
            dataset_id="ds",
            dataset_version="v1",
            instrument_ids=("NSE:EQ:A",),
            timeframes=(Timeframe.M1,),
            start_time_utc=t_open,
            end_time_utc=t_close,
            run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
            simulation_policy=BacktestSimulationPolicy(exclude_post_close=False),
        )
    with pytest.raises(ValueError, match="CHECKSUM"):
        BacktestConfig(
            strategy_id="s1",
            dataset_id="ds",
            dataset_version="v1",
            instrument_ids=("NSE:EQ:A",),
            timeframes=(Timeframe.M1,),
            start_time_utc=t_open,
            end_time_utc=t_close,
            run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
            integrity_mode=IntegrityCheckMode.FAST_STAT,
        )
