"""Bounded-memory ~1M-row Phase 2C replay+execution vs execution+accounting benchmark."""

from __future__ import annotations

import json
import platform
import resource
import sys
import tempfile
import time as pytime
import tracemalloc
from datetime import UTC, datetime, time
from decimal import Decimal
from pathlib import Path

import polars as pl
from scripts.benchmark_backtest_replay import _build_universe_and_calendar, _generate_day_chunk

from quantedge.backtesting import (
    BacktestConfig,
    BacktestRunStore,
    BacktestSimulationPolicy,
    FixedBpsSlippageModel,
    FixedLotSyntheticIntentProposer,
    LiquidityPolicy,
    ResearchRunMode,
    SessionFilterPolicy,
    SimulationExecutionPolicy,
    SizedSyntheticIntentProposer,
    run_backtest_replay,
)
from quantedge.market_data import IST, AdjustmentStatus, Timeframe
from quantedge.portfolio import (
    AccountingPolicy,
    PositionSizingPolicy,
    SaleProceedsAvailabilityMode,
    SettlementPolicy,
    SizingMethod,
    build_synthetic_nse_equity_fee_schedule,
)
from quantedge.storage import (
    DatasetIdentity,
    HistoricalWarehouse,
    IntegrityCheckMode,
    WarehouseConfig,
    WarehouseLayer,
)
from quantedge.strategies import (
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


class _RotatingLongExitProbeStrategy:
    """Deterministic high-activity benchmark strategy generating 400+ orders across 50 symbols."""

    def __init__(
        self,
        *,
        strategy_id: str,
        instrument_ids: tuple[str, ...],
        emit_every_n_ticks: int = 40,
        hold_ticks: int = 20,
    ) -> None:
        self._id = strategy_id
        self._insts = instrument_ids
        self._emit_every = emit_every_n_ticks
        self._hold_ticks = hold_ticks
        self._warmup = 0
        self._bars_seen = 0
        self._warmup_seen = 0
        self._signals = 0
        self._last_dec: datetime | None = None
        self._finalized = False

    @property
    def strategy_id(self) -> str:
        return self._id

    @property
    def required_timeframes(self) -> tuple[Timeframe, ...]:
        return (Timeframe.M1,)

    @property
    def config_digest(self) -> str:
        import hashlib

        return hashlib.sha256(
            f"{self._id}:{len(self._insts)}:{self._emit_every}:{self._hold_ticks}".encode()
        ).hexdigest()

    def validate_configuration(self, registry: object | None = None) -> None:
        _ = registry
        if not self._insts:
            raise StrategyConfigurationError("instrument_ids must not be empty.")

    def initialize(self, *, tracked_instruments: tuple[str, ...], warmup_bars: int) -> None:
        _ = tracked_instruments
        self._warmup = warmup_bars
        self._bars_seen = 0
        self._warmup_seen = 0
        self._signals = 0
        self._last_dec = None
        self._finalized = False

    def on_warmup_observation(self, batch: ObservationBatch, context: StrategyContext) -> None:
        _ = context
        self._warmup_seen += len(batch.observations)
        self._last_dec = batch.decision_time_utc

    def on_market_observation(
        self, batch: ObservationBatch, context: StrategyContext
    ) -> tuple[TradingSignal, ...]:
        self._bars_seen += len(batch.observations)
        self._last_dec = batch.decision_time_utc
        tick_idx = self._bars_seen // max(1, len(batch.observations))
        target_obs: CandleObservation | None = None
        mod = tick_idx % self._emit_every
        if mod == 0 or mod == self._hold_ticks:
            inst = self._insts[(tick_idx // self._emit_every) % len(self._insts)]
            for obs in batch.observations:
                if obs.instrument_id == inst:
                    target_obs = obs
                    break
        if target_obs is None:
            return ()
        direction = SignalDirection.LONG if mod == 0 else SignalDirection.EXIT
        self._signals += 1
        legs = (SignalLeg(instrument_id=target_obs.instrument_id, direction=direction, ratio=1),)
        return (
            TradingSignal(
                signal_id=compute_deterministic_signal_id(
                    strategy_id=self._id,
                    event_time_utc=target_obs.event_time_utc,
                    decision_time_utc=context.current_time_utc,
                    sequence_number=self._signals,
                    legs=legs,
                ),
                strategy_id=self._id,
                event_time_utc=target_obs.event_time_utc,
                decision_time_utc=context.current_time_utc,
                earliest_executable_time_utc=context.earliest_executable_time_utc,
                legs=legs,
                conviction=Decimal("0.75"),
            ),
        )

    def state(self) -> StrategyState:
        return StrategyState(
            strategy_id=self._id,
            bars_seen=self._bars_seen,
            warmup_bars_seen=self._warmup_seen,
            signals_emitted=self._signals,
            last_decision_time_utc=self._last_dec,
            finalized=self._finalized,
        )

    def finalize(self) -> StrategyState:
        self._finalized = True
        return self.state()


def _peak_rss_mib() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / (1024.0 * 1024.0) if sys.platform == "darwin" else raw / 1024.0


def run_benchmark() -> dict[str, object]:
    """Compare replay+execution vs replay+execution+accounting across 1,012,500 1m bars."""
    num_instruments = 50
    num_days = 54  # 50 * 54 * 375 = 1,012,500 rows
    reg, cal, inst_ids, trading_days = _build_universe_and_calendar(
        num_instruments=num_instruments, num_days=num_days
    )
    ingested_utc = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)

    with tempfile.TemporaryDirectory(prefix="qe_bench_p2c_") as tmp:
        wh_root = Path(tmp) / "wh"
        wh = HistoricalWarehouse(
            WarehouseConfig(
                warehouse_root=wh_root,
                catalog_path=wh_root / "catalog.sqlite",
                instrument_buckets=16,
            )
        )
        ds = DatasetIdentity(
            dataset_id="bench_p2c_m1",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
            adjustment_status=AdjustmentStatus.RAW,
        )
        for i in range(0, len(trading_days), 6):
            chunk_days = trading_days[i : i + 6]
            df_chunk = _generate_day_chunk(
                inst_ids=inst_ids, trading_days=chunk_days, ingested_utc=ingested_utc
            )
            df_raw = df_chunk.with_columns(
                pl.lit(AdjustmentStatus.RAW.value).alias("adjustment_status")
            )
            wh.write_silver_candles(df_raw, dataset=ds)
        wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

        start_utc = datetime.combine(trading_days[0], time(9, 15), tzinfo=IST).astimezone(UTC)
        end_utc = datetime.combine(trading_days[-1], time(15, 30), tzinfo=IST).astimezone(UTC)
        sched = build_synthetic_nse_equity_fee_schedule()
        exec_pol = SimulationExecutionPolicy(
            liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.10")),
            slippage_model=FixedBpsSlippageModel(bps=Decimal("5")),
        )

        # Config 1: Replay + Execution (no Phase 2C accounting)
        cfg_exec = BacktestConfig(
            strategy_id="bench_p2c_rotating_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.RAW,
            instrument_ids=tuple(inst_ids),
            timeframes=(Timeframe.M1,),
            start_time_utc=start_utc,
            end_time_utc=end_utc,
            run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
            allow_synthetic_data=True,
            warmup_bars=375,
            replay_batch_size=50_000,
            max_history_window=500,
            duckdb_memory_limit_mb=512,
            integrity_mode=IntegrityCheckMode.FAST_STAT,
            simulation_policy=BacktestSimulationPolicy(
                session_filter_policy=SessionFilterPolicy.VERIFIED_REGULAR_ONLY,
                require_verified_calendar=True,
            ),
            execution_policy=exec_pol,
            collect_signals=False,
        )
        # Config 2: Replay + Execution + Accounting (Phase 2C)
        acct_pol = AccountingPolicy(
            initial_capital=Decimal("5000000.00"),
            settlement_policy=SettlementPolicy(
                sale_proceeds_mode=SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED,
                settlement_lag_trading_days=1,
            ),
            max_retained_equity_snapshots=1000,
        )
        size_pol = PositionSizingPolicy(
            method=SizingMethod.FIXED_NOTIONAL,
            fixed_notional_inr=Decimal("100000.00"),
            max_single_position_pct=Decimal("0.15"),
            max_gross_exposure_pct=Decimal("0.95"),
        )
        cfg_acct = cfg_exec.model_copy(
            update={
                "accounting_policy": acct_pol,
                "sizing_policy": size_pol,
                "fee_schedules": (sched,),
            }
        )

        def _make_strat() -> _RotatingLongExitProbeStrategy:
            return _RotatingLongExitProbeStrategy(
                strategy_id="bench_p2c_rotating_v1",
                instrument_ids=tuple(inst_ids),
                emit_every_n_ticks=40,
                hold_ticks=20,
            )

        # 1. Profiled Replay + Execution
        tracemalloc.start()
        t0 = pytime.perf_counter()
        res_exec = run_backtest_replay(
            warehouse=wh,
            config=cfg_exec,
            strategy=_make_strat(),
            registry=reg,
            calendar=cal,
            order_proposer=FixedLotSyntheticIntentProposer(quantity_per_signal=50),
        )
        exec_prof_s = pytime.perf_counter() - t0
        _, exec_heap_b = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        # 2. Profiled Replay + Execution + Accounting
        tracemalloc.start()
        t1 = pytime.perf_counter()
        res_acct_prof = run_backtest_replay(
            warehouse=wh,
            config=cfg_acct,
            strategy=_make_strat(),
            registry=reg,
            calendar=cal,
            order_proposer=SizedSyntheticIntentProposer(registry=reg),
        )
        acct_prof_s = pytime.perf_counter() - t1
        _, acct_heap_b = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        # 3. Unprofiled Replay + Execution + Accounting
        t2 = pytime.perf_counter()
        res_acct_unprof = run_backtest_replay(
            warehouse=wh,
            persist_run=True,
            config=cfg_acct,
            strategy=_make_strat(),
            registry=reg,
            calendar=cal,
            order_proposer=SizedSyntheticIntentProposer(registry=reg),
        )
        acct_unprof_s = pytime.perf_counter() - t2
        rss_mib = _peak_rss_mib()

        store = BacktestRunStore(wh_root)
        persisted_report = res_acct_unprof.accounting_report
        if persisted_report is None or persisted_report.equity_history_ref is None:
            raise RuntimeError("Benchmark requires a persisted equity history.")
        equity_path = (
            wh_root / "gold" / "backtest_runs" / persisted_report.equity_history_ref.relative_path
        )
        verified_rows = sum(1 for _ in store.load_equity_history(res_acct_unprof.identity.run_id))

        ex_rep = res_acct_prof.execution_report
        ac_rep = res_acct_prof.accounting_report
        candles = res_acct_prof.diagnostics.observations_dispatched
        return {
            "hardware": {
                "platform": platform.platform(),
                "machine": platform.machine(),
                "python": platform.python_version(),
            },
            "workload": {
                "candles": candles,
                "instruments": num_instruments,
                "trading_days": num_days,
                "signals_emitted": res_acct_prof.diagnostics.signals_emitted,
            },
            "execution_summary": ex_rep.diagnostics.model_dump(mode="json") if ex_rep else None,
            "accounting_summary": (
                {
                    "initial_capital": str(ac_rep.initial_capital),
                    "final_cash_balance": str(ac_rep.final_cash_balance),
                    "final_available_cash": str(ac_rep.final_available_cash),
                    "final_unsettled_cash": str(ac_rep.final_unsettled_cash),
                    "final_equity": str(ac_rep.final_equity_snapshot.total_equity),
                    "verified_persisted_rows": verified_rows,
                    "equity_parquet_bytes": equity_path.stat().st_size,
                    "cash_ledger_entries": ac_rep.cash_ledger_entries_count,
                    "position_ledger_entries": ac_rep.position_ledger_entries_count,
                    "cost_breakdowns": ac_rep.cost_breakdowns_count,
                    "equity_snapshots_emitted": ac_rep.diagnostics.equity_snapshots_emitted,
                    "cumulative_transaction_costs": str(ac_rep.cumulative_transaction_costs),
                    "cumulative_slippage_attribution": str(ac_rep.cumulative_slippage_attribution),
                    "reconciliation_checks_passed": ac_rep.diagnostics.reconciliation_checks_passed,
                }
                if ac_rep
                else None
            ),
            "performance": {
                "exec_only_profiled_s": round(exec_prof_s, 3),
                "exec_only_profiled_cps": round(candles / exec_prof_s, 1),
                "exec_only_heap_mib": round(exec_heap_b / (1024 * 1024), 2),
                "exec_plus_acct_profiled_s": round(acct_prof_s, 3),
                "exec_plus_acct_profiled_cps": round(candles / acct_prof_s, 1),
                "exec_plus_acct_heap_mib": round(acct_heap_b / (1024 * 1024), 2),
                "exec_plus_acct_unprofiled_s": round(acct_unprof_s, 3),
                "exec_plus_acct_unprofiled_cps": round(candles / acct_unprof_s, 1),
                "peak_process_rss_mib": round(rss_mib, 2),
            },
            "reproducibility": {
                "exec_only_fingerprint": res_exec.identity.result_fingerprint_sha256,
                "acct_fingerprint_1": res_acct_prof.accounting_fingerprint_sha256,
                "acct_fingerprint_2": res_acct_unprof.accounting_fingerprint_sha256,
                "result_fingerprint_1": res_acct_prof.identity.result_fingerprint_sha256,
                "result_fingerprint_2": res_acct_unprof.identity.result_fingerprint_sha256,
                "fingerprints_identical": (
                    res_acct_prof.identity.result_fingerprint_sha256
                    == res_acct_unprof.identity.result_fingerprint_sha256
                    and res_acct_prof.accounting_fingerprint_sha256
                    == res_acct_unprof.accounting_fingerprint_sha256
                ),
            },
        }


if __name__ == "__main__":
    print(json.dumps(run_benchmark(), indent=2))
