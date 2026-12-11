"""Integration tests for Phase 2C execution+accounting replay, corporate actions, and CLI."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from quantedge.backtesting import (
    BacktestConfig,
    BacktestDataError,
    BacktestGovernanceError,
    BacktestRunStore,
    BacktestSimulationPolicy,
    CorporateActionCoverage,
    ExecutionTimingPolicy,
    FixedBpsSlippageModel,
    FixedLotSyntheticIntentProposer,
    LiquidityPolicy,
    OhlcExecutionSimulator,
    ResearchRunMode,
    SessionFilterPolicy,
    SimulationExecutionPolicy,
    SizedSyntheticIntentProposer,
    run_backtest_replay,
)
from quantedge.cli import main as cli_main
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    IST,
    AdjustmentStatus,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SessionType,
    Timeframe,
    TradingDayEntry,
)
from quantedge.portfolio import (
    AccountingPolicy,
    FeeScheduleError,
    FeeScheduleRegistry,
    FeeScheduleVerification,
    FeeSourceStatus,
    HoldingIntent,
    IntradayEodPolicy,
    PortfolioReconciliationError,
    PositionSizingPolicy,
    ProductType,
    SaleProceedsAvailabilityMode,
    SettlementCalendar,
    SettlementPolicy,
    SettlementVerificationStatus,
    SizingMethod,
    TransactionCostEngine,
    UnsupportedCorporateActionError,
    build_synthetic_nse_equity_fee_schedule,
    round_inr,
)
from quantedge.reference_data import (
    CorporateActionLedger,
    CorporateActionRecord,
    CorporateActionType,
)
from quantedge.storage import (
    DatasetIdentity,
    HistoricalWarehouse,
    IntegrityCheckMode,
    WarehouseConfig,
    WarehouseLayer,
)
from quantedge.strategies import BarCountProbeStrategy, PortfolioView


def _setup_synthetic_warehouse(
    tmp_path: Path, *, adj: AdjustmentStatus = AdjustmentStatus.RAW
) -> tuple[
    HistoricalWarehouse, DatasetIdentity, InstrumentRegistry, ExchangeCalendar, list[datetime]
]:
    tcs = Instrument(
        instrument_id="NSE_EQ_TCS",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="TCS",
        listing_date=date(2004, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2004, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"synthetic": "NSE_EQ_TCS"},
            ),
        ),
    )
    reg = InstrumentRegistry.from_instruments([tcs])
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2025, 1, 2),
                is_trading_day=True,
                session=SessionSchedule(session_type=SessionType.REGULAR),
                availability_source="OBSERVED",
                availability_time_utc=datetime(2025, 1, 2, 3, 45, tzinfo=UTC),
            )
        ]
    )
    wh_root = tmp_path / "wh"
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=wh_root,
            catalog_path=wh_root / "catalog.sqlite",
            instrument_buckets=4,
        )
    )
    ds = DatasetIdentity(
        dataset_id="p2c_replay_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=adj,
    )
    n_rows = 12
    base_open = datetime.combine(date(2025, 1, 2), time(9, 15), tzinfo=IST).astimezone(UTC)
    opens = [base_open + timedelta(minutes=i) for i in range(n_rows)]
    closes = [o + timedelta(minutes=1) for o in opens]
    df = pl.DataFrame(
        {
            "instrument_id": ["NSE_EQ_TCS"] * n_rows,
            "timeframe": ["1m"] * n_rows,
            "bar_open_time": opens,
            "bar_close_time": closes,
            "event_time": closes,
            "availability_time": closes,
            "availability_source": ["OBSERVED"] * n_rows,
            "ingestion_time": [datetime(2026, 1, 1, tzinfo=UTC)] * n_rows,
            "timestamp_provenance": ["synthetic:p2c"] * n_rows,
            "open": [3_000_0000 + i * 10_000 for i in range(n_rows)],
            "high": [3_005_0000 + i * 10_000 for i in range(n_rows)],
            "low": [2_998_0000 + i * 10_000 for i in range(n_rows)],
            "close": [3_002_0000 + i * 10_000 for i in range(n_rows)],
            "volume": [10_000] * n_rows,
            "source": ["synthetic"] * n_rows,
            "adjustment_status": [adj.value] * n_rows,
            "is_complete": [True] * n_rows,
            "schema_version": [CANDLE_SCHEMA_VERSION] * n_rows,
            "quality_flags": [[]] * n_rows,
        },
        schema=CANDLE_POLARS_SCHEMA,
    )
    wh.write_silver_candles(df, dataset=ds)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")
    return wh, ds, reg, cal, opens


def test_end_to_end_replay_accounting_determinism_visibility_and_fingerprints(
    tmp_path: Path,
) -> None:
    """Integrated 8-step replay preserves causality, reconciles cash/MTM, and hashes policies."""
    wh, ds, reg, cal, opens = _setup_synthetic_warehouse(tmp_path)
    sched_a = build_synthetic_nse_equity_fee_schedule(
        schedule_id="sched_a", brokerage_cap=Decimal("20.00")
    )
    sched_b = build_synthetic_nse_equity_fee_schedule(
        schedule_id="sched_b", brokerage_cap=Decimal("5.00")
    )

    observed_views: list[PortfolioView] = []

    class _PortfolioObservingStrategy(BarCountProbeStrategy):
        def on_market_observation(self, batch, context):  # type: ignore[override]
            if context.portfolio_snapshot is not None:
                assert context.portfolio_snapshot.as_of_utc <= context.current_time_utc
                observed_views.append(context.portfolio_snapshot)
            return super().on_market_observation(batch, context)

    def _run(cap: Decimal, sched) -> tuple[object, object]:
        cfg = BacktestConfig(
            strategy_id="test_bar_count_probe_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.RAW,
            instrument_ids=("NSE_EQ_TCS",),
            timeframes=(Timeframe.M1,),
            start_time_utc=opens[0],
            end_time_utc=opens[-1] + timedelta(minutes=1),
            run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
            allow_synthetic_data=True,
            warmup_bars=2,
            integrity_mode=IntegrityCheckMode.CHECKSUM,
            simulation_policy=BacktestSimulationPolicy(
                session_filter_policy=SessionFilterPolicy.VERIFIED_REGULAR_ONLY,
                require_verified_calendar=True,
            ),
            execution_policy=SimulationExecutionPolicy(
                slippage_model=FixedBpsSlippageModel(bps=Decimal("5"))
            ),
            accounting_policy=AccountingPolicy(initial_capital=cap),
            sizing_policy=PositionSizingPolicy(
                method=SizingMethod.FIXED_NOTIONAL,
                fixed_notional_inr=Decimal("30000.00"),
            ),
            fee_schedules=(sched,),
        )
        strat = _PortfolioObservingStrategy(
            strategy_id="test_bar_count_probe_v1",
            target_instrument_id="NSE_EQ_TCS",
            timeframe=Timeframe.M1,
            emit_every_n_bars=3,
            record_observations=False,
        )
        observed_views.clear()
        proposer = SizedSyntheticIntentProposer(registry=reg)
        res = run_backtest_replay(
            warehouse=wh,
            config=cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            order_proposer=proposer,
            persist_run=True,
        )
        return res, cfg

    res1, _ = _run(Decimal("200000.00"), sched_a)
    res2, _ = _run(Decimal("200000.00"), sched_a)
    res_diff_cap, _ = _run(Decimal("250000.00"), sched_a)
    res_diff_fee, _ = _run(Decimal("200000.00"), sched_b)

    assert res1.accounting_report is not None  # type: ignore[attr-defined]
    acct_rep = res1.accounting_report  # type: ignore[attr-defined]
    assert acct_rep.diagnostics.fills_applied >= 1
    assert acct_rep.diagnostics.reconciliation_checks_passed >= 1
    assert acct_rep.cumulative_transaction_costs > Decimal("0.00")
    assert acct_rep.cumulative_slippage_attribution > Decimal("0.00")
    eq = acct_rep.final_equity_snapshot
    assert eq.total_equity == round_inr(eq.cash_balance + eq.positions_market_value)

    # Identical inputs -> byte-identical accounting & overall fingerprints.
    assert res1.accounting_fingerprint_sha256 == res2.accounting_fingerprint_sha256  # type: ignore[attr-defined]
    assert res1.identity.result_fingerprint_sha256 == res2.identity.result_fingerprint_sha256  # type: ignore[attr-defined]
    # Changing initial capital or fee schedule changes digests cleanly.
    assert (
        res1.identity.result_fingerprint_sha256 != res_diff_cap.identity.result_fingerprint_sha256
    )  # type: ignore[attr-defined]
    assert res1.accounting_fingerprint_sha256 != res_diff_fee.accounting_fingerprint_sha256  # type: ignore[attr-defined]
    assert len(observed_views) == 10  # 10 active ticks observed strictly with <= now views

    # Verify CLI inspection of the persisted Phase 2C run works offline!
    run_id = res1.identity.run_id  # type: ignore[attr-defined]
    cfg_toml = tmp_path / "cli_check.toml"
    cfg_toml.write_text(
        f'execution_mode = "research"\nwarehouse_root = "{(tmp_path / "wh").as_posix()}"\n',
        encoding="utf-8",
    )
    env_empty = tmp_path / ".env"
    env_empty.write_text("", encoding="utf-8")
    assert (
        cli_main(
            [
                "portfolio-reconcile",
                "--config",
                str(cfg_toml),
                "--env-file",
                str(env_empty),
                "--run-id",
                run_id,
            ]
        )
        == 0
    )


def _mock_verified_schedule(schedule_id: str, start: date, end: date):
    schedule = build_synthetic_nse_equity_fee_schedule(
        schedule_id=schedule_id, effective_from=start, effective_to=end
    )
    return schedule.model_copy(
        update={
            "verification": FeeScheduleVerification(
                source_name="unit-test fixture",
                source_document="mock verification for governance tests",
                status=FeeSourceStatus.VERIFIED,
                verified_at_utc=datetime(2024, 12, 31, tzinfo=UTC),
            )
        }
    )


def test_unsupported_corporate_actions_and_authoritative_accounting_gates(tmp_path: Path) -> None:
    """Held positions block unsupported corporate action ex_date crossings; strict auth gates."""
    wh, ds, reg, cal, opens = _setup_synthetic_warehouse(tmp_path)
    sched_synth = build_synthetic_nse_equity_fee_schedule(status=FeeSourceStatus.SYNTHETIC_TEST)

    ca_ledger = CorporateActionLedger(
        [
            CorporateActionRecord(
                action_id="ca_split_tcs",
                instrument_id="NSE_EQ_TCS",
                action_type=CorporateActionType.SPLIT,
                ex_date=date(2025, 1, 2),
                effective_date=date(2025, 1, 2),
                ratio_numerator=2,
                ratio_denominator=1,
                availability_source="OBSERVED",
                availability_time_utc=datetime(2025, 1, 1, 10, 0, tzinfo=UTC),
                ingestion_time_utc=datetime(2025, 1, 1, 10, 5, tzinfo=UTC),
                source_id="synthetic_fixture",
            )
        ]
    )
    cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        start_time_utc=opens[0],
        end_time_utc=opens[-1] + timedelta(minutes=1),
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(),
        fee_schedules=(sched_synth,),
    )
    with pytest.raises(UnsupportedCorporateActionError, match="crossed unsupported SPLIT ex_date"):
        run_backtest_replay(
            warehouse=wh,
            config=cfg,
            strategy=BarCountProbeStrategy(
                strategy_id="test_bar_count_probe_v1",
                target_instrument_id="NSE_EQ_TCS",
                timeframe=Timeframe.M1,
            ),
            registry=reg,
            calendar=cal,
            corporate_action_ledger=ca_ledger,
            initial_positions={"NSE_EQ_TCS": 10},
            initial_position_prices={"NSE_EQ_TCS": Decimal("3000.00")},
            order_proposer=FixedLotSyntheticIntentProposer(quantity_per_signal=5),
        )

    # Holdings also cross an ex-date when the warehouse has no candle on that date.
    gap_date = date(2025, 1, 3)
    with pytest.raises(UnsupportedCorporateActionError, match=gap_date.isoformat()):
        run_backtest_replay(
            warehouse=wh,
            config=cfg.model_copy(update={"end_time_utc": opens[-1] + timedelta(days=1)}),
            strategy=BarCountProbeStrategy(target_instrument_id="NSE_EQ_TCS"),
            registry=reg,
            calendar=cal,
            corporate_action_ledger=CorporateActionLedger(
                [
                    ca_ledger.latest_records()[0].model_copy(
                        update={"ex_date": gap_date, "effective_date": gap_date}
                    )
                ]
            ),
            initial_positions={"NSE_EQ_TCS": 10},
            initial_position_prices={"NSE_EQ_TCS": Decimal("3000.00")},
        )

    # AUTHORITATIVE_BACKTEST forbids SYNTHETIC_TEST fee schedule and non-RAW adjustment prices.
    with pytest.raises(ValueError, match="VERIFIED required"):
        BacktestConfig(
            strategy_id="test_bar_count_probe_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.RAW,
            instrument_ids=("NSE_EQ_TCS",),
            timeframes=(Timeframe.M1,),
            start_time_utc=opens[0],
            end_time_utc=opens[-1] + timedelta(minutes=1),
            run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
            allow_synthetic_data=False,
            accounting_policy=AccountingPolicy(),
            fee_schedules=(sched_synth,),
        )

    with pytest.raises(FeeScheduleError, match="synthetic fee preset"):
        build_synthetic_nse_equity_fee_schedule(status=FeeSourceStatus.VERIFIED)
    sched_ver = _mock_verified_schedule("ver_raw_gate", date(2025, 1, 1), date(2025, 12, 31))
    with pytest.raises(ValueError, match=r"AdjustmentStatus\.RAW"):
        BacktestConfig(
            strategy_id="test_bar_count_probe_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.SPLIT_ADJUSTED,
            instrument_ids=("NSE_EQ_TCS",),
            timeframes=(Timeframe.M1,),
            start_time_utc=opens[0],
            end_time_utc=opens[-1] + timedelta(minutes=1),
            run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
            allow_synthetic_data=False,
            accounting_policy=AccountingPolicy(),
            fee_schedules=(sched_ver,),
        )

    # Also verify runtime guard against model_construct bypass.
    bypass_cfg = BacktestConfig.model_construct(
        schema_version="1.0.0",
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        start_time_utc=opens[0],
        end_time_utc=opens[-1] + timedelta(minutes=1),
        run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
        allow_synthetic_data=False,
        warmup_bars=0,
        replay_batch_size=1000,
        max_history_window=500,
        duckdb_memory_limit_mb=512,
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        quality_report_revision=None,
        seed=None,
        code_revision=None,
        simulation_policy=BacktestSimulationPolicy(),
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(),
        sizing_policy=None,
        fee_schedules=(sched_ver,),
        collect_signals=True,
    )
    with pytest.raises(BacktestGovernanceError, match=r"AdjustmentStatus\.RAW"):
        run_backtest_replay(
            warehouse=wh,
            config=bypass_cfg,
            strategy=BarCountProbeStrategy(
                strategy_id="test_bar_count_probe_v1",
                target_instrument_id="NSE_EQ_TCS",
                timeframe=Timeframe.M1,
            ),
            registry=reg,
            calendar=cal,
        )


def test_simulator_atomic_rollback_and_all_portfolio_cli_commands(
    tmp_path: Path, capsys: object
) -> None:
    """Verify integrated simulator position authority & all 6 offline portfolio CLI subcommands."""
    _, _, _reg, _, _ = _setup_synthetic_warehouse(tmp_path)
    sched = build_synthetic_nse_equity_fee_schedule()
    from quantedge.portfolio import AccountingPolicy, PortfolioAccountant

    acct = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal("100000.00")),
        cost_engine=TransactionCostEngine(registry=FeeScheduleRegistry((sched,))),
        opened_at_utc=datetime(2025, 1, 2, 3, 45, tzinfo=UTC),
    )
    sim = OhlcExecutionSimulator(accountant=acct)
    acct.seed_position(
        instrument_id="NSE_EQ_TCS",
        quantity=50,
        average_price=Decimal("3000.00"),
        at_utc=datetime(2025, 1, 2, 3, 45, tzinfo=UTC),
    )
    assert sim.position_for("NSE_EQ_TCS") == 50

    cfg_toml = tmp_path / "research.toml"
    cfg_toml.write_text('execution_mode = "research"\n', encoding="utf-8")
    env_empty = tmp_path / ".env"
    env_empty.write_text("", encoding="utf-8")

    for sub in (
        "portfolio-simulate",
        "portfolio-cash-ledger",
        "portfolio-positions",
        "portfolio-costs",
        "portfolio-equity",
        "portfolio-reconcile",
    ):
        code = cli_main([sub, "--config", str(cfg_toml), "--env-file", str(env_empty)])
        assert code == 0
        out = json.loads(capsys.readouterr().out)  # type: ignore[attr-defined]
        assert out["status"] == "ok"
        assert out["network_contacted"] is False
    acct.close()


def _build_short_session_warehouse(
    tmp_path: Path,
    *,
    tag: str,
    opens: list[datetime],
    volumes: list[int],
    avail_times: list[datetime] | None = None,
) -> tuple[HistoricalWarehouse, DatasetIdentity, InstrumentRegistry, ExchangeCalendar]:
    wh_root = tmp_path / f"wh_{tag}"
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=wh_root,
            catalog_path=wh_root / "catalog.sqlite",
            instrument_buckets=2,
        )
    )
    tcs = Instrument(
        instrument_id="NSE_EQ_TCS",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="TCS",
        listing_date=date(2004, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2004, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"synthetic": "NSE_EQ_TCS"},
            ),
        ),
    )
    reg = InstrumentRegistry.from_instruments([tcs])
    # Regular session ending at 09:50 IST (04:20 UTC) so cutoff - 3m = 09:47 IST
    sess = SessionSchedule(
        session_type=SessionType.REGULAR,
        local_open=time(9, 15),
        local_close=time(9, 50),
    )
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2025, 1, 2),
                is_trading_day=True,
                session=sess,
                availability_source="OBSERVED",
                availability_time_utc=datetime(2025, 1, 2, 3, 45, tzinfo=UTC),
            )
        ]
    )
    ds = DatasetIdentity(
        layer=WarehouseLayer.SILVER,
        dataset_id=f"ds_eod_{tag}",
        dataset_version="v1",
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )
    rows = {
        "instrument_id": ["NSE_EQ_TCS"] * len(opens),
        "timeframe": ["1m"] * len(opens),
        "bar_open_time": opens,
        "bar_close_time": [o + timedelta(minutes=1) for o in opens],
        "event_time": [o + timedelta(minutes=1) for o in opens],
        "availability_time": avail_times or [o + timedelta(minutes=1) for o in opens],
        "availability_source": ["OBSERVED"] * len(opens),
        "ingestion_time": [datetime(2025, 1, 2, 12, 0, tzinfo=UTC)] * len(opens),
        "timestamp_provenance": ["synthetic"] * len(opens),
        "open": [10_000_000] * len(opens),
        "high": [10_100_000] * len(opens),
        "low": [9_900_000] * len(opens),
        "close": [10_000_000] * len(opens),
        "volume": volumes,
        "source": ["synthetic"] * len(opens),
        "adjustment_status": ["RAW"] * len(opens),
        "schema_version": [CANDLE_SCHEMA_VERSION] * len(opens),
        "is_complete": [True] * len(opens),
        "quality_flags": [[] for _ in opens],
    }
    wh.write_silver_candles(pl.DataFrame(rows, schema=CANDLE_POLARS_SCHEMA), dataset=ds)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version=ds.dataset_version)
    return wh, ds, reg, cal


def test_audit_intraday_forced_squareoff_causality_and_fail_closed(tmp_path: Path) -> None:
    """Verify causal INTRADAY forced square-off and fail-closed on missing/zero/partial/delayed."""
    base_open = datetime(2025, 1, 2, 4, 14, tzinfo=UTC)  # 09:44 IST (session closes 09:50 = 04:20)
    sched = build_synthetic_nse_equity_fee_schedule()

    def _run_case(
        *,
        tag: str,
        minute_offsets: list[int],
        volumes: list[int],
        avail_overrides: dict[int, datetime] | None = None,
        max_vol_part: Decimal = Decimal("0.10"),
    ) -> object:
        opens = [base_open + timedelta(minutes=m) for m in minute_offsets]
        avails = [o + timedelta(minutes=1) for o in opens]
        if avail_overrides:
            for idx, dt in avail_overrides.items():
                avails[idx] = dt
        wh, ds, reg, cal = _build_short_session_warehouse(
            tmp_path, tag=tag, opens=opens, volumes=volumes, avail_times=avails
        )
        cfg = BacktestConfig(
            strategy_id="test_bar_count_probe_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.RAW,
            instrument_ids=("NSE_EQ_TCS",),
            timeframes=(Timeframe.M1,),
            start_time_utc=opens[0],
            end_time_utc=datetime(2025, 1, 2, 4, 30, tzinfo=UTC),
            run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
            allow_synthetic_data=True,
            simulation_policy=BacktestSimulationPolicy(
                execution_timing=ExecutionTimingPolicy(execution_delay_seconds=0)
            ),
            execution_policy=SimulationExecutionPolicy(
                liquidity_policy=LiquidityPolicy(max_volume_participation=max_vol_part)
            ),
            accounting_policy=AccountingPolicy(
                initial_capital=Decimal("200000.00"),
                default_product_type=ProductType.INTRADAY,
                holding_intent=HoldingIntent.INTRADAY_SQUARE_OFF,
                intraday_eod_policy=IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR,
                intraday_square_off_lead_minutes=3,  # cutoff = 04:17 UTC (09:47 IST)
            ),
            sizing_policy=PositionSizingPolicy(
                method=SizingMethod.FIXED_QUANTITY, fixed_quantity=20
            ),
            fee_schedules=(sched,),
        )

        class _SingleBuyEntryStrategy(BarCountProbeStrategy):
            def on_market_observation(self, batch, context):
                if self._signals_emitted:
                    return ()
                return super().on_market_observation(batch, context)

        s_inst = _SingleBuyEntryStrategy(
            target_instrument_id="NSE_EQ_TCS",
            emit_every_n_bars=1,
            record_observations=False,
        )
        return run_backtest_replay(
            warehouse=wh,
            config=cfg,
            strategy=s_inst,
            registry=reg,
            calendar=cal,
            order_proposer=SizedSyntheticIntentProposer(registry=reg),
        )

    # 1. Success: bar 0 (04:14), bar 1 (04:15 fills BUY), bar 2 (04:16->04:17 hits cutoff),
    # bar 3 (04:17->04:18 fills causal square-off SELL strictly AFTER trigger bar!).
    ok_res = _run_case(
        tag="ok",
        minute_offsets=[0, 1, 2, 3],
        volumes=[1_000, 1_000, 1_000, 1_000],
    )
    ok_exec = ok_res.execution_report  # type: ignore[attr-defined]
    ok_acct = ok_res.accounting_report  # type: ignore[attr-defined]
    assert ok_acct.final_positions[0].quantity == 0
    sq_orders = [
        o for o in ok_exec.final_orders if o.strategy_id == "__system_intraday_square_off__"
    ]
    assert len(sq_orders) == 1
    assert sq_orders[0].created_at_utc == datetime(2025, 1, 2, 4, 17, tzinfo=UTC)
    sq_fills = [f for f in ok_exec.fills if f.order_id == sq_orders[0].order_id]
    assert len(sq_fills) == 1
    # Crucial causality check: forced exit CANNOT fill retroactively at 04:16 bar!
    assert sq_fills[0].bar_open_time_utc >= sq_orders[0].earliest_executable_time_utc

    # 2. Missing final session candle (stops at 04:16->04:17 trigger, no bar at 04:17+): fail closed
    with pytest.raises(PortfolioReconciliationError, match="FORCE_LIQUIDATE_AT_ELIGIBLE_BAR"):
        _run_case(
            tag="missing_last",
            minute_offsets=[0, 1, 2],
            volumes=[1_000, 1_000, 1_000],
        )

    # 3. Zero liquidity on square-off bar (vol=0 at 04:17): fail closed without fabricating fill
    with pytest.raises(PortfolioReconciliationError, match="FORCE_LIQUIDATE_AT_ELIGIBLE_BAR"):
        _run_case(
            tag="zero_liq",
            minute_offsets=[0, 1, 2, 3],
            volumes=[1_000, 1_000, 1_000, 0],
        )

    # 4. Partial square-off only (10% of 100 = 10 of 20 shares): remaining overnight fails closed
    with pytest.raises(PortfolioReconciliationError, match="FORCE_LIQUIDATE_AT_ELIGIBLE_BAR"):
        _run_case(
            tag="partial_liq",
            minute_offsets=[0, 1, 2, 3],
            volumes=[1_000, 1_000, 1_000, 100],
        )

    # Delayed availability at the session close leaves no eligible exit bar.
    with pytest.raises(PortfolioReconciliationError, match="FORCE_LIQUIDATE_AT_ELIGIBLE_BAR"):
        _run_case(
            tag="delayed_avail",
            minute_offsets=[0, 1, 2, 3],
            volumes=[1_000, 1_000, 1_000, 1_000],
            avail_overrides={2: datetime(2025, 1, 2, 4, 20, tzinfo=UTC)},
        )

    with pytest.raises(PortfolioReconciliationError, match="FORCE_LIQUIDATE_AT_ELIGIBLE_BAR"):
        _run_case(
            tag="exit_reported_after_close",
            minute_offsets=[0, 1, 2, 3],
            volumes=[1000] * 4,
            avail_overrides={3: datetime(2025, 1, 2, 4, 21, tzinfo=UTC)},
        )


def test_audit_persisted_complete_equity_history_and_policy_fingerprints(tmp_path: Path) -> None:
    """Verify complete Parquet equity history survives deque limit & detects tampering cleanly."""
    wh, ds, reg, cal, opens = _setup_synthetic_warehouse(tmp_path)
    sched = build_synthetic_nse_equity_fee_schedule()

    def _run_cfg(
        *, persist: bool, settle_mode: SaleProceedsAvailabilityMode, max_ret: int
    ) -> object:
        cfg = BacktestConfig(
            strategy_id="test_bar_count_probe_v1",
            dataset_id=ds.dataset_id,
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.RAW,
            instrument_ids=("NSE_EQ_TCS",),
            timeframes=(Timeframe.M1,),
            start_time_utc=opens[0],
            end_time_utc=opens[-1] + timedelta(minutes=1),
            run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
            allow_synthetic_data=True,
            warmup_bars=2,
            execution_policy=SimulationExecutionPolicy(),
            accounting_policy=AccountingPolicy(
                initial_capital=Decimal("200000.00"),
                max_retained_equity_snapshots=max_ret,
                settlement_policy=SettlementPolicy(sale_proceeds_mode=settle_mode),
            ),
            sizing_policy=PositionSizingPolicy(
                method=SizingMethod.FIXED_NOTIONAL,
                fixed_notional_inr=Decimal("30000.00"),
            ),
            fee_schedules=(sched,),
        )
        strat = BarCountProbeStrategy(
            strategy_id="test_bar_count_probe_v1",
            target_instrument_id="NSE_EQ_TCS",
            timeframe=Timeframe.M1,
            emit_every_n_bars=3,
            record_observations=False,
        )
        return run_backtest_replay(
            warehouse=wh,
            config=cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            order_proposer=SizedSyntheticIntentProposer(registry=reg),
            persist_run=persist,
        )

    res_nopers = _run_cfg(
        persist=False, settle_mode=SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED, max_ret=3
    )
    res_pers = _run_cfg(
        persist=True, settle_mode=SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED, max_ret=3
    )
    res_settle_diff = _run_cfg(
        persist=False, settle_mode=SaleProceedsAvailabilityMode.PARTIAL_IMMEDIATE_80PCT, max_ret=3
    )

    # Persistence does NOT alter deterministic content fingerprints, whereas settlement policy DOES!
    assert res_nopers.accounting_fingerprint_sha256 == res_pers.accounting_fingerprint_sha256  # type: ignore[attr-defined]
    assert (
        res_nopers.identity.result_fingerprint_sha256 == res_pers.identity.result_fingerprint_sha256
    )  # type: ignore[attr-defined]
    assert (
        res_nopers.identity.result_fingerprint_sha256
        != res_settle_diff.identity.result_fingerprint_sha256
    )  # type: ignore[attr-defined]

    rep = res_pers.accounting_report  # type: ignore[attr-defined]
    assert rep.equity_preview_truncated is True
    assert rep.equity_preview_retained_count == 3
    assert rep.equity_history_total_count == 14  # init + 12 bars + final report
    assert rep.equity_history_complete_persisted is True
    assert rep.equity_history_ref is not None

    store = BacktestRunStore(wh.config.warehouse_root)
    streamed = list(store.load_equity_history(res_pers.identity.run_id))  # type: ignore[attr-defined]
    assert len(streamed) == rep.equity_history_total_count
    assert streamed[-1] == rep.final_equity_snapshot

    # Tamper detection on persisted .equity.parquet
    eq_file = store._equity_path(res_pers.identity.run_id)  # type: ignore[attr-defined]
    eq_file.write_bytes(b"corrupted")
    with pytest.raises(BacktestDataError, match="SHA-256 mismatch"):
        list(store.load_equity_history(res_pers.identity.run_id))  # type: ignore[attr-defined]


def test_audit_authoritative_governance_gates_complete(tmp_path: Path) -> None:
    """Verify AUTHORITATIVE_BACKTEST settlement, contiguous fee, CA coverage & readiness gates."""
    from quantedge.backtesting import validate_authoritative_accounting_policy
    from quantedge.market_data import AdjustmentStatus

    sched_p1 = _mock_verified_schedule("ver_p1", date(2025, 1, 1), date(2025, 1, 2))
    sched_p2 = _mock_verified_schedule("ver_p2", date(2025, 1, 3), date(2025, 12, 31))
    sched_gap = _mock_verified_schedule("ver_gap", date(2025, 1, 4), date(2025, 12, 31))
    verified_sp = SettlementPolicy(
        verification_status=SettlementVerificationStatus.VERIFIED,
        sale_proceeds_mode=SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED,
        effective_from=date(2025, 1, 1),
        effective_to=date(2025, 12, 31),
        settlement_cycle="T+1_SEBI_EQUITY",
        source_document="SEBI/HO/MRD/2023",
    )
    t_start = datetime(2025, 1, 2, 3, 45, tzinfo=UTC)
    t_end = datetime(2025, 1, 5, 10, 0, tzinfo=UTC)

    # 1. Contiguous verified fee schedules across boundary pass; gap fails closed!
    assert (
        validate_authoritative_accounting_policy(
            accounting_policy=AccountingPolicy(settlement_policy=verified_sp),
            fee_schedules=(sched_p1, sched_p2),
            adjustment_status=AdjustmentStatus.RAW,
            start_time_utc=t_start,
            end_time_utc=t_end,
        )
        is None
    )
    assert "contiguously" in (
        validate_authoritative_accounting_policy(
            accounting_policy=AccountingPolicy(settlement_policy=verified_sp),
            fee_schedules=(sched_p1, sched_gap),
            adjustment_status=AdjustmentStatus.RAW,
            start_time_utc=t_start,
            end_time_utc=t_end,
        )
        or ""
    )

    # 2. Immediate & unverified / out-of-range settlement policies fail closed!
    assert "IMMEDIATE_RESEARCH_ASSUMPTION" in (
        validate_authoritative_accounting_policy(
            accounting_policy=AccountingPolicy(
                settlement_policy=verified_sp.model_copy(
                    update={
                        "sale_proceeds_mode": (
                            SaleProceedsAvailabilityMode.IMMEDIATE_RESEARCH_ASSUMPTION
                        )
                    }
                )
            ),
            fee_schedules=(sched_p1, sched_p2),
            adjustment_status=AdjustmentStatus.RAW,
            start_time_utc=t_start,
            end_time_utc=t_end,
        )
        or ""
    )
    assert "VERIFIED required" in (
        validate_authoritative_accounting_policy(
            accounting_policy=AccountingPolicy(
                settlement_policy=verified_sp.model_copy(
                    update={"verification_status": SettlementVerificationStatus.SYNTHETIC_TEST}
                )
            ),
            fee_schedules=(sched_p1, sched_p2),
            adjustment_status=AdjustmentStatus.RAW,
            start_time_utc=t_start,
            end_time_utc=t_end,
        )
        or ""
    )

    # An empty corporate-action ledger still requires coverage evidence.
    wh, ds, reg, cal, opens = _setup_synthetic_warehouse(tmp_path)
    cfg_auth = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        start_time_utc=opens[0],
        end_time_utc=opens[-1] + timedelta(minutes=1),
        run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
        allow_synthetic_data=False,
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(settlement_policy=verified_sp),
        fee_schedules=(sched_p1, sched_p2),
    )
    strat = BarCountProbeStrategy(
        strategy_id="test_bar_count_probe_v1",
        target_instrument_id="NSE_EQ_TCS",
        timeframe=Timeframe.M1,
    )
    empty_ca = CorporateActionLedger([])
    sc_ver = SettlementCalendar.from_date_range(
        calendar_id="nse_auth_settle",
        verification_status=SettlementVerificationStatus.VERIFIED,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 5),
    )
    # Missing corporate_action_coverage -> rejected before replay!
    with pytest.raises(
        BacktestGovernanceError,
        match="corporate_action_ledger and verified corporate_action_coverage",
    ):
        run_backtest_replay(
            warehouse=wh,
            config=cfg_auth,
            strategy=strat,
            registry=reg,
            calendar=cal,
            corporate_action_ledger=empty_ca,
            settlement_calendar=sc_ver,
            source_root=tmp_path,  # wait: check git gate vs CA gate order!
        )
    # Synthetic CA coverage rejected too!
    synth_cov = CorporateActionCoverage(
        covered_instrument_ids=("NSE_EQ_TCS",),
        covered_from_date=date(2025, 1, 1),
        covered_to_date=date(2025, 1, 5),
        is_verified=True,
        contains_synthetic=True,
        source_id="synthetic",
    )
    with pytest.raises(BacktestGovernanceError, match="verified and non-synthetic"):
        run_backtest_replay(
            warehouse=wh,
            config=cfg_auth,
            strategy=strat,
            registry=reg,
            calendar=cal,
            corporate_action_ledger=empty_ca,
            corporate_action_coverage=synth_cov,
            settlement_calendar=sc_ver,
        )
