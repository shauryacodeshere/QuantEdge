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
    availability_source: str = "OBSERVED",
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
        "availability_source": [availability_source] * len(opens),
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


@pytest.fixture
def performance_source(tmp_path: Path):
    wh, ds, reg, cal, opens = _setup_synthetic_warehouse(tmp_path)
    cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version=ds.dataset_version,
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        start_time_utc=opens[0],
        end_time_utc=opens[-1] + timedelta(minutes=1),
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(max_retained_equity_snapshots=2),
        fee_schedules=(build_synthetic_nse_equity_fee_schedule(),),
    )
    run = run_backtest_replay(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        config=cfg,
        strategy=BarCountProbeStrategy(target_instrument_id="NSE_EQ_TCS", emit_every_n_bars=2),
        order_proposer=SizedSyntheticIntentProposer(registry=reg),
        persist_run=True,
    )
    return wh.config.warehouse_root, run


def test_phase2d_persisted_run_report_and_cli(
    performance_source, capsys: pytest.CaptureFixture[str]
) -> None:
    from quantedge.analytics.contracts import AnalyticsConfig
    from quantedge.analytics.engine import evaluate
    from quantedge.analytics.report_store import ReportStore

    root, run = performance_source
    run_id = run.identity.run_id
    files = list((root / "gold" / "backtest_runs").iterdir())
    before = {p: p.read_bytes() for p in files}
    report = evaluate(root, run_id, AnalyticsConfig())
    assert report.diagnostics.rows == 14 and report.sessions == ()
    assert report.diagnostics.incomplete_sessions == (date(2025, 1, 2),)
    assert (
        report.returns.final_equity.value
        == run.accounting_report.final_equity_snapshot.total_equity
    )
    assert (
        report.costs.transaction_costs.value == run.accounting_report.cumulative_transaction_costs
    )
    assert report.trades.fills.value == len(run.execution_report.fills)
    assert report.trades.completed.value == sum(
        e.quantity_after == 0 for e in run.position_fill_entries
    )
    assert report == evaluate(root, run_id, AnalyticsConfig())
    assert (
        report.identity
        != evaluate(root, run_id, AnalyticsConfig(annual_risk_free=Decimal(".05"))).identity
    )
    assert cli_main(["analytics-validate-config"]) == 0
    capsys.readouterr()
    assert (
        cli_main(["analytics-evaluate-run", "--warehouse-root", str(root), "--run-id", run_id]) == 0
    )
    report_id = json.loads(capsys.readouterr().out)["report_id"]
    store = ReportStore(root)
    assert store.load(report_id) == report
    for cmd in ("analytics-inspect-report", "analytics-diagnostics"):
        assert cli_main([cmd, "--warehouse-root", str(root), "--report-id", report_id]) == 0
    assert {p: p.read_bytes() for p in files} == before
    envelope = json.loads(store.path(report_id).read_bytes())
    envelope["report"]["schema_version"] = "unknown"
    store.path(report_id).write_text(json.dumps(envelope))
    with pytest.raises(ValueError, match="checksum"):
        store.load(report_id)
    from quantedge.analytics.contracts import digest

    envelope["sha256"] = digest(envelope["report"])
    store.path(report_id).write_text(json.dumps(envelope))
    with pytest.raises(ValueError, match="schema_version"):
        store.load(report_id)
    equity = next(p for p in files if p.suffix == ".parquet")
    equity.write_bytes(before[equity][:-10])
    with pytest.raises(BacktestDataError):
        evaluate(root, run_id, AnalyticsConfig())
    equity.unlink()
    with pytest.raises(BacktestDataError):
        evaluate(root, run_id, AnalyticsConfig())


@pytest.mark.parametrize(
    ("outcomes", "wins", "losses", "pf"),
    [
        ([20, 20], 2, 0, None),
        ([-10, -10], 0, 2, 0),
        ([20, -10, 0], 1, 1, 2),
    ],
)
def test_phase2d_episode_denominators_and_fee_attribution(
    performance_source, outcomes, wins, losses, pf
):
    from quantedge.analytics.trades import trade_summary
    from quantedge.portfolio import OrderSide

    _, run = performance_source
    acct = run.accounting_report
    f0 = run.execution_report.fills[0]
    e0 = run.position_fill_entries[0]
    fills = []
    entries = []
    episode_fills = [
        [(1, 1, 0), (1, 2, 0), (-1, 1, 5), (-1, 0, outcome - 5)] for outcome in outcomes
    ]
    episode_fills.append([(1, 1, 0), (1, 2, 0), (-1, 1, 7)])
    for episode in episode_fills:
        for delta, after, realized in episode:
            fid = f"fixture_fill_{len(fills):03d}"
            when = e0.timestamp_utc + timedelta(minutes=len(fills))
            fills.append(
                f0.model_copy(
                    update={
                        "fill_id": fid,
                        "quantity": 1,
                        "recognized_at_utc": when,
                        "side": OrderSide.BUY if delta > 0 else OrderSide.SELL,
                        "gross_notional": f0.execution_price,
                    }
                )
            )
            entries.append(
                e0.model_copy(
                    update={
                        "fill_id": fid,
                        "quantity_delta": delta,
                        "quantity_after": after,
                        "timestamp_utc": when,
                        "fees": Decimal(1),
                        "realized_net_pnl_delta": Decimal(realized),
                    }
                )
            )
    summary = acct.model_copy(
        update={
            **{k: Decimal(0) for k in type(acct).model_fields if k.startswith("cumulative_")},
            "cumulative_transaction_costs": Decimal(len(entries)),
            "cumulative_brokerage": Decimal(len(entries)),
            "cost_breakdowns_count": len(entries),
            "final_positions": (acct.final_positions[0].model_copy(update={"quantity": 1}),),
            "final_equity_snapshot": acct.final_equity_snapshot.model_copy(
                update={"net_realized_pnl": Decimal(sum(outcomes) + 7)}
            ),
        }
    )
    ex = run.execution_report.model_copy(
        update={
            "fills": tuple(fills),
            "diagnostics": run.execution_report.diagnostics.model_copy(
                update={"total_fills": len(fills)}
            ),
        }
    )
    trades, costs, buy, sell = trade_summary(
        run.model_copy(update={"position_fill_entries": tuple(entries), "execution_report": ex}),
        summary,
    )
    assert trades.completed.value == len(outcomes)
    assert trades.wins.value == wins and trades.losses.value == losses
    assert trades.break_even.value == len(outcomes) - wins - losses
    assert trades.win_rate.value == Decimal(wins) / len(outcomes)
    assert trades.profit_factor.value == pf
    assert trades.expectancy.value == Decimal(sum(outcomes)) / len(outcomes)
    assert costs.average_per_completed_trade.value == 4 and costs.average_per_fill.value == 1
    assert buy.value == (2 * len(outcomes) + 2) * f0.execution_price
    assert sell.value == (2 * len(outcomes) + 1) * f0.execution_price
    assert trades.open_episodes.value == 1
    assert trades.open_realized_net_pnl.value == 7
    assert trades.closed_realized_net_pnl.value == sum(outcomes)
    assert trades.open_transaction_charges.value == 3
    assert trades.closed_transaction_charges.value == 4 * len(outcomes)
    if wins == 0:
        assert trades.payoff_ratio.status == "not_applicable"
        assert trades.payoff_ratio.value is None


def test_phase2d_cash_flows_stale_and_legacy_history(performance_source):
    from quantedge.analytics.contracts import AnalyticsConfig
    from quantedge.analytics.engine import _evaluate_verified_history

    root, run = performance_source
    # This fixture intentionally edits history or metadata to exercise analytics branches.
    run = run.model_copy(
        update=dict.fromkeys(
            ("integrity_version", "accounting_evidence", "signals_sha256", "evidence_sha256")
        )
    )

    rows = list(BacktestRunStore(root).load_equity_history(run.identity.run_id))
    cfg = AnalyticsConfig()
    with pytest.raises(ValueError, match="endpoints"):
        _evaluate_verified_history(run, rows[:-1], cfg)
    with pytest.raises(ValueError, match="capital flows"):
        _evaluate_verified_history(
            run,
            [
                rows[0],
                rows[1].model_copy(
                    update={
                        "cash_balance": rows[1].cash_balance + 100,
                        "total_equity": rows[1].total_equity + 100,
                    }
                ),
            ],
            cfg,
        )
    stale = rows.copy()
    stale[1] = rows[1].model_copy(update={"stale_instrument_ids": ("NSE_EQ_TCS",)})
    with pytest.raises(ValueError, match="Stale"):
        _evaluate_verified_history(run, stale, cfg)
    assert (
        _evaluate_verified_history(
            run, stale, AnalyticsConfig(valuation_policy="allow_stale")
        ).diagnostics.stale_rows
        == 1
    )
    legacy = _evaluate_verified_history(
        run.model_copy(update={"position_fill_entries": None, "session_bounds": None}), rows, cfg
    )
    assert (
        legacy.trades.completed.status == "unsupported"
        and legacy.session_drawdown.maximum_fraction.status == "missing"
    )
    with pytest.raises(ValueError, match="identity"):
        _evaluate_verified_history(
            run.model_copy(
                update={"config": run.config.model_copy(update={"dataset_id": "another"})}
            ),
            rows,
            cfg,
        )


def test_phase2d_irregular_exposure_and_observation_returns(performance_source):
    from quantedge.analytics import AnalyticsConfig, observation_returns
    from quantedge.analytics.engine import _evaluate_verified_history

    root, run = performance_source
    # This fixture intentionally edits history or metadata to exercise analytics branches.
    run = run.model_copy(
        update=dict.fromkeys(
            ("integrity_version", "accounting_evidence", "signals_sha256", "evidence_sha256")
        )
    )

    first = next(BacktestRunStore(root).load_equity_history(run.identity.run_id))
    t = first.snapshot_time_utc
    rows = []
    # 1 minute in cash, 3 fully invested, 2 back in cash. The final sample has no dwell time.
    for minute, cash, invested, reserved, unsettled in [
        (0, 100, 0, 20, 10),
        (1, 0, 100, 0, 0),
        (4, 100, 0, 0, 0),
        (6, 100, 0, 0, 0),
    ]:
        rows.append(
            first.model_copy(
                update={
                    "snapshot_time_utc": t + timedelta(minutes=minute),
                    "cash_balance": Decimal(cash),
                    "available_cash": Decimal(cash - reserved - unsettled),
                    "reserved_cash": Decimal(reserved),
                    "unsettled_cash": Decimal(unsettled),
                    "gross_exposure": Decimal(invested),
                    "positions_market_value": Decimal(invested),
                    "total_equity": Decimal(100),
                    "open_positions_count": int(invested > 0),
                }
            )
        )
    assert [p.value for p in observation_returns(rows)] == [0, 0, 0]
    acct = run.accounting_report
    ref = acct.equity_history_ref.model_copy(
        update={
            "row_count": 4,
            "first_snapshot_utc": t,
            "last_snapshot_utc": rows[-1].snapshot_time_utc,
        }
    )
    acct = acct.model_copy(
        update={
            **{k: Decimal(0) for k in type(acct).model_fields if k.startswith("cumulative_")},
            "initial_capital": Decimal(100),
            "final_equity_snapshot": rows[-1],
            "final_cash_balance": Decimal(100),
            "final_available_cash": Decimal(100),
            "final_reserved_cash": Decimal(0),
            "final_unsettled_cash": Decimal(0),
            "equity_history_ref": ref,
            "equity_history_total_count": 4,
            "cost_breakdowns_count": 0,
            "final_positions": (),
        }
    )
    diagnostic = run.model_copy(
        update={
            "execution_report": None,
            "accounting_report": acct,
            "execution_fingerprint_sha256": None,
            "manifest": run.manifest.model_copy(update={"execution_profile": None}),
        }
    )
    r = _evaluate_verified_history(
        diagnostic,
        rows,
        AnalyticsConfig(frequency="observation", annualization_factor=Decimal(252)),
    )
    assert r.returns.net_pnl.value == 0 and r.risk.volatility.value == 0
    assert r.exposure.average_invested.value == 50 and r.exposure.maximum_invested.value == 100
    assert (
        r.exposure.capital_utilization.value
        == r.exposure.invested_time_fraction.value
        == Decimal(".5")
    )
    assert r.exposure.average_available_cash.value == 45
    assert r.exposure.average_reserved_cash.value == Decimal(20) / 6
    assert r.exposure.average_unsettled_cash.value == Decimal(10) / 6
    assert r.exposure.average_positions.value == Decimal(".5")
    broken = rows[0].model_copy(update={"total_equity": None})
    with pytest.raises(ValueError, match="reliable"):
        list(observation_returns([broken]))
    missing = rows.copy()
    missing[1] = missing[1].model_copy(update={"gross_exposure": None})
    r2 = _evaluate_verified_history(
        diagnostic,
        missing,
        AnalyticsConfig(),
    )
    assert r2.exposure.average_gross.status == "missing"


@pytest.mark.parametrize(
    ("source", "observed_ms", "estimated_seconds"),
    [
        ("OBSERVED", 0, 0),
        ("OBSERVED", 250, 0),
        ("OBSERVED", 1000, 0),
        ("ESTIMATED_RULE", 0, 1),
    ],
)
def test_phase2e2a_replay_close_attribution(tmp_path, source, observed_ms, estimated_seconds):
    from quantedge.analytics import AnalyticsConfig, evaluate

    close = datetime(2025, 1, 2, 4, 20, tzinfo=UTC)
    opening = close - timedelta(minutes=35)
    wh, ds, reg, cal = _build_short_session_warehouse(
        tmp_path,
        tag="closing",
        opens=[close - timedelta(minutes=1)],
        volumes=[100],
        avail_times=[close + timedelta(milliseconds=observed_ms)],
        availability_source=source,
    )
    cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version=ds.dataset_version,
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        start_time_utc=opening,
        end_time_utc=close + timedelta(seconds=2),
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
        simulation_policy=BacktestSimulationPolicy(
            estimated_availability_delay_seconds=estimated_seconds
        ),
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(),
        fee_schedules=(build_synthetic_nse_equity_fee_schedule(),),
    )
    run = run_backtest_replay(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        config=cfg,
        strategy=BarCountProbeStrategy(target_instrument_id="NSE_EQ_TCS"),
        persist_run=True,
    )
    (item,) = run.closing_valuations
    assert item.session_close_utc == close
    assert item.valuation_time_utc == close + timedelta(
        milliseconds=observed_ms, seconds=estimated_seconds
    )
    report = evaluate(wh.config.warehouse_root, run.identity.run_id, AnalyticsConfig())
    assert report.sessions[0].kind == "open_to_close" and report.sessions[0].end == close
    assert report.diagnostics.incomplete_sessions == ()
    assert report.diagnostics.periodic_return_count == 0


def test_phase2e2a_session_samples_and_gap_recovery(performance_source):
    from quantedge.analytics import AnalyticsConfig, BenchmarkInput
    from quantedge.analytics.contracts import BenchmarkPoint, PerformanceReport, digest
    from quantedge.analytics.engine import _evaluate_verified_history
    from quantedge.backtesting.contracts import SessionClosingValuation

    root, run = performance_source
    # This fixture intentionally edits history or metadata to exercise analytics branches.
    run = run.model_copy(
        update=dict.fromkeys(
            ("integrity_version", "accounting_evidence", "signals_sha256", "evidence_sha256")
        )
    )

    first = next(BacktestRunStore(root).load_equity_history(run.identity.run_id))
    t = first.snapshot_time_utc
    days = [0, 1, 2, 3, 4, 35]
    bounds = [(t + timedelta(days=d), t + timedelta(days=d, hours=5)) for d in days]
    nominal = [end for _, end in bounds]
    available = [end + timedelta(milliseconds=250) for end in nominal]
    # The unrelated 130 mark on day 2 is not a closing valuation.
    rows = []
    for when, amount in zip([t, *available], [100, 110, 121, 130, 140, 154, 154], strict=True):
        v = Decimal(amount)
        rows.append(
            first.model_copy(
                update={
                    "snapshot_time_utc": when,
                    "cash_balance": v,
                    "available_cash": v,
                    "total_equity": v,
                    "gross_realized_pnl": v - 100,
                    "net_realized_pnl": v - 100,
                }
            )
        )
    acct = run.accounting_report
    ref = acct.equity_history_ref.model_copy(
        update={"row_count": len(rows), "first_snapshot_utc": t, "last_snapshot_utc": available[-1]}
    )
    acct = acct.model_copy(
        update={
            **{k: Decimal(0) for k in type(acct).model_fields if k.startswith("cumulative_")},
            "initial_capital": Decimal(100),
            "final_equity_snapshot": rows[-1],
            "final_cash_balance": Decimal(154),
            "equity_history_total_count": len(rows),
            "equity_history_ref": ref,
            "final_positions": (),
            "cost_breakdowns_count": 0,
        }
    )
    evidence = tuple(
        SessionClosingValuation(session_close_utc=n, valuation_time_utc=a)
        for i, (n, a) in enumerate(zip(nominal, available, strict=True))
        if i != 2
    )
    run = run.model_copy(
        update={
            "accounting_report": acct,
            "execution_report": None,
            "execution_fingerprint_sha256": None,
            "manifest": run.manifest.model_copy(update={"execution_profile": None}),
            "session_bounds": tuple(bounds),
            "closing_valuations": evidence,
        }
    )
    points = tuple(
        BenchmarkPoint(timestamp=n, available_at=a, session=n.date(), level=Decimal(100 + i))
        for i, (n, a) in enumerate(zip(nominal, available, strict=True))
    )
    index = BenchmarkInput(
        identifier="fixture",
        dataset_version="1",
        source="synthetic",
        convention="price_return",
        points=points,
        points_sha256=digest([p.model_dump(mode="json") for p in points]),
    )
    cfg = AnalyticsConfig(annualization_factor=200, benchmark_session_annualization_factor=300)
    report = _evaluate_verified_history(run, rows, cfg, index)
    assert [p.value for p in report.sessions] == [Decimal(".1"), Decimal(".1"), Decimal(".1"), 0]
    assert report.sessions[2].start == nominal[3]
    assert report.returns.total_return.value == Decimal(".54")
    assert report.monthly[0].value == Decimal(".54") and report.monthly[0].kind == "partial_period"
    assert report.yearly[0].value == Decimal(".54")
    diag = report.diagnostics
    assert (diag.performance_return_count, diag.periodic_return_count, diag.aligned_intervals) == (
        4,
        3,
        3,
    )
    assert (diag.risk_annualization_factor, diag.benchmark_annualization_factor) == (200, 300)
    assert diag.missing_benchmark_endpoints == ()
    assert {
        "limited_risk_sample",
        "limited_benchmark_sample",
        "cagr_extrapolated_under_one_year",
    } <= set(diag.warnings)
    assert report.risk.sharpe.value is not None and report.returns.cagr.value is not None
    assert (
        report.model_dump_json()
        == _evaluate_verified_history(run, rows, cfg, index).model_dump_json()
    )
    assert PerformanceReport.model_validate_json(report.model_dump_json()) == report
    limits = cfg.model_copy(update={"min_reliable_observations": 3})
    assert (
        "limited_risk_sample"
        not in _evaluate_verified_history(run, rows, limits, index).diagnostics.warnings
    )
    mid_session = ((t - timedelta(minutes=1), nominal[0]), *bounds[1:])
    mid = _evaluate_verified_history(
        run.model_copy(update={"session_bounds": mid_session}), rows, cfg, index
    )
    assert mid.sessions[0].kind == "initial_partial"
    assert mid.diagnostics.periodic_return_count == 3
    assert mid.monthly[0].value == Decimal(".54")
    legacy = _evaluate_verified_history(
        run.model_copy(update={"closing_valuations": None}), rows, cfg
    )
    assert (
        not legacy.sessions
        and "legacy_closing_attribution_unavailable" in legacy.diagnostics.warnings
    )
    contaminated = evidence[0].model_copy(update={"valuation_time_utc": available[1]})
    with pytest.raises(ValueError, match="attribution"):
        _evaluate_verified_history(
            run.model_copy(update={"closing_valuations": (contaminated,)}), rows, cfg
        )


@pytest.mark.parametrize("schema_version", ["1.0", "1.1"])
def test_phase2e2a_legacy_report_round_trip(performance_source, schema_version):
    from quantedge.analytics import AnalyticsConfig, ReportStore, evaluate
    from quantedge.analytics.contracts import digest

    root, run = performance_source
    store = ReportStore(root)
    data = evaluate(root, run.identity.run_id, AnalyticsConfig()).model_dump(mode="json")
    data["schema_version"] = schema_version
    for key in ("implementation", "replay_integrity"):
        del data["source"][key]
    for key in (
        "open_realized_net_pnl",
        "closed_realized_net_pnl",
        "open_transaction_charges",
        "closed_transaction_charges",
    ):
        del data["trades"][key]

    for key in ("benchmark_session_annualization_factor", "min_reliable_observations"):
        del data["config"][key]
    for key in (
        "performance_return_count",
        "risk_frequency",
        "risk_annualization_factor",
        "benchmark_frequency",
        "benchmark_annualization_factor",
    ):
        del data["diagnostics"][key]
    for rows in (data["sessions"], data["monthly"], data["yearly"]):
        for point in rows:
            del point["kind"]
    payload = {k: v for k, v in data.items() if k != "identity"}
    payload["source"] = {k: v for k, v in data["source"].items() if k != "run_id"}
    logical = digest(payload)
    data["identity"] = {"config_sha256": digest(data["config"]), "logical_sha256": logical}
    report_id = digest([run.identity.run_id, logical])
    path = store.path(report_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"report": data, "sha256": digest(data)}))
    report = store.load(report_id)
    assert report.schema_version == schema_version and store.save(report) == report_id
    assert report.source.implementation is None and report.source.replay_integrity is None
    assert json.loads(path.read_text())["report"] == data


@pytest.mark.parametrize(
    ("minutes_before_close", "delay"), [(2, timedelta(minutes=1)), (1, timedelta(days=1))]
)
def test_phase2e2a_unrelated_snapshots_cannot_close_session(tmp_path, minutes_before_close, delay):
    from quantedge.analytics import AnalyticsConfig, evaluate

    close = datetime(2025, 1, 2, 4, 20, tzinfo=UTC)
    bar_open = close - timedelta(minutes=minutes_before_close)
    availability = bar_open + timedelta(minutes=1) + delay
    wh, ds, reg, cal = _build_short_session_warehouse(
        tmp_path, tag="unrelated", opens=[bar_open], volumes=[100], avail_times=[availability]
    )
    cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version=ds.dataset_version,
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        start_time_utc=close - timedelta(minutes=35),
        end_time_utc=availability,
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(),
        fee_schedules=(build_synthetic_nse_equity_fee_schedule(),),
    )
    run = run_backtest_replay(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        config=cfg,
        strategy=BarCountProbeStrategy(target_instrument_id="NSE_EQ_TCS"),
        persist_run=True,
    )
    assert run.closing_valuations == ()
    report = evaluate(wh.config.warehouse_root, run.identity.run_id, AnalyticsConfig())
    assert not report.sessions and report.session_drawdown.maximum_fraction.status == "missing"


def test_phase2e2b_source_provenance_and_legacy_run(performance_source, monkeypatch):
    from quantedge.analytics import AnalyticsConfig, engine, evaluate

    root, run = performance_source
    cfg = AnalyticsConfig()
    report = evaluate(root, run.identity.run_id, cfg)
    assert report.source.replay_integrity == "verified"
    implementation = report.source.implementation
    assert implementation.source.git_commit_sha
    assert isinstance(implementation.source.working_tree_dirty, bool)
    assert len(implementation.source.source_code_sha256) == 64
    assert implementation.source.lockfile_sha256
    assert implementation.dependencies["pyarrow"] and implementation.methodology == cfg.methodology
    assert evaluate(root, run.identity.run_id, cfg) == report
    changed = implementation.model_copy(update={"python_version": "fixture-version"})
    monkeypatch.setattr(engine, "implementation_identity", lambda _: changed)
    assert evaluate(root, run.identity.run_id, cfg).identity != report.identity

    store = BacktestRunStore(root)
    legacy = run.model_copy(
        update=dict.fromkeys(
            ("integrity_version", "accounting_evidence", "signals_sha256", "evidence_sha256")
        )
    )
    store.save_run(legacy)
    report = evaluate(root, run.identity.run_id, cfg)
    assert report.source.replay_integrity == "legacy_unverified"


@pytest.mark.parametrize(
    ("field", "error"),
    [
        ("accounting_report", "Accounting report"),
        ("position_fill_entries", "replay evidence"),
        ("session_bounds", "replay evidence"),
        ("closing_valuations", "replay evidence"),
        ("diagnostics", "Replay result"),
    ],
)
def test_phase2e2b_detects_modified_artifacts(performance_source, field, error):
    from hashlib import sha256

    from quantedge.analytics import AnalyticsConfig, evaluate

    root, run = performance_source
    store = BacktestRunStore(root)
    path = store._run_path(run.identity.run_id)
    data = json.loads(path.read_bytes())
    if field == "accounting_report":
        data[field]["cash_ledger_entries_count"] += 1
    elif field == "diagnostics":
        data[field]["observations_dispatched"] += 1
    elif field == "closing_valuations":
        valuation = data["session_bounds"][0][1]
        data[field] = [{"session_close_utc": valuation, "valuation_time_utc": valuation}]
    else:
        assert data[field]
        data[field].pop()
    raw = json.dumps(data).encode()
    path.write_bytes(raw)
    store._sha_path(run.identity.run_id).write_text(sha256(raw).hexdigest())
    with pytest.raises(BacktestDataError, match=error):
        evaluate(root, run.identity.run_id, AnalyticsConfig())


def test_phase1c5b1_provider_adjusted_cannot_drive_execution_or_accounting(performance_source):
    from quantedge.backtesting import validate_authoritative_accounting_policy

    _, run = performance_source
    config = run.config.model_copy(update={"adjustment_status": AdjustmentStatus.PROVIDER_ADJUSTED})
    assert "RAW" in validate_authoritative_accounting_policy(
        accounting_policy=config.accounting_policy,
        fee_schedules=config.fee_schedules,
        adjustment_status=config.adjustment_status,
        start_time_utc=config.start_time_utc,
        end_time_utc=config.end_time_utc,
    )
    with pytest.raises(BacktestGovernanceError, match="Provider-adjusted history"):
        run_backtest_replay(
            warehouse=None,
            config=config,
            strategy=BarCountProbeStrategy(target_instrument_id="NSE_EQ_TCS"),
        )


def test_phase3a_strategy_feature_view_in_delayed_warehouse_replay(tmp_path):
    from quantedge.backtesting.fingerprints import verify_run_fingerprints
    from quantedge.features import FeatureConfig, FeatureKind, FeatureSpec, FeatureStatus
    from quantedge.strategies import FeatureStrategyContext

    opening = datetime(2025, 1, 2, 4, 15, tzinfo=UTC)
    opens = [opening + timedelta(minutes=i) for i in range(3)]
    avail = [
        opens[0] + timedelta(minutes=1, milliseconds=250),
        opens[1] + timedelta(minutes=1),
        opens[2] + timedelta(minutes=1),
    ]
    wh, ds, registry, calendar = _build_short_session_warehouse(
        tmp_path,
        tag="features",
        opens=opens,
        volumes=[1000] * 3,
        avail_times=avail,
    )
    spec = FeatureSpec(kind=FeatureKind.PERCENT_RETURN, timeframe=Timeframe.M1)

    class FeatureProbe(BarCountProbeStrategy):
        def __init__(self):
            super().__init__(target_instrument_id="NSE_EQ_TCS")
            self.values = []

        def _record(self, batch, context):
            assert isinstance(context, FeatureStrategyContext)
            assert context.feature_view.decision_time_utc == batch.decision_time_utc
            value = context.feature_view.get("NSE_EQ_TCS", Timeframe.M1, spec.feature_id)
            assert (
                value is not None
                and value.effective_availability_time_utc <= context.current_time_utc
            )
            self.values.append(value)

        def on_warmup_observation(self, batch, context):
            self._record(batch, context)
            return super().on_warmup_observation(batch, context)

        def on_market_observation(self, batch, context):
            self._record(batch, context)
            return super().on_market_observation(batch, context)

    config = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version=ds.dataset_version,
        adjustment_status=AdjustmentStatus.RAW,
        start_time_utc=opening,
        end_time_utc=avail[-1],
        instrument_ids=("NSE_EQ_TCS",),
        timeframes=(Timeframe.M1,),
        allow_synthetic_data=True,
        warmup_bars=1,
        features=FeatureConfig(specs=(spec,)),
    )
    strategy = FeatureProbe()
    run = run_backtest_replay(
        warehouse=wh,
        config=config,
        strategy=strategy,
        registry=registry,
        calendar=calendar,
        persist_run=True,
    )
    assert not run.signals
    assert [value.decision_time_utc for value in strategy.values] == avail
    assert strategy.values[0].status == FeatureStatus.WARMUP
    assert [value.value for value in strategy.values[1:]] == [0, 0]
    assert all(
        value.manifest_id == run.manifest.feature_manifest.manifest_id for value in strategy.values
    )
    store = BacktestRunStore(wh.config.warehouse_root)
    assert verify_run_fingerprints(store.load_run(run.identity.run_id))
    repeat = run_backtest_replay(
        warehouse=wh,
        config=config,
        strategy=FeatureProbe(),
        registry=registry,
        calendar=calendar,
    )
    assert repeat.identity.result_fingerprint_sha256 == run.identity.result_fingerprint_sha256
    from quantedge.features import RegimeSpec, TrendDirection, regime_id

    fast, slow, adx, vol = (
        FeatureSpec(kind=kind, timeframe=Timeframe.M1, periods=n)
        for kind, n in (
            (FeatureKind.EMA, 1),
            (FeatureKind.EMA, 2),
            (FeatureKind.ADX, 1),
            (FeatureKind.NORMALIZED_ATR, 1),
        )
    )
    regime = RegimeSpec(
        timeframe=Timeframe.M1,
        fast_ema_id=fast.feature_id,
        slow_ema_id=slow.feature_id,
        adx_id=adx.feature_id,
        volatility_id=vol.feature_id,
        max_age_seconds=1,
        reference_window=2,
    )

    class RegimeProbe(FeatureProbe):
        def __init__(self):
            super().__init__()
            self.regimes = []

        def _record(self, batch, context):
            super()._record(batch, context)
            self.regimes.append(
                context.feature_view.get_regime("NSE_EQ_TCS", Timeframe.M1, regime_id(regime))
            )

    regime_probe = RegimeProbe()
    configured = config.model_copy(
        update={"features": FeatureConfig(specs=(spec, fast, slow, adx, vol), regimes=(regime,))}
    )
    regime_run = run_backtest_replay(
        warehouse=wh,
        config=configured,
        strategy=regime_probe,
        registry=registry,
        calendar=calendar,
        persist_run=True,
    )
    assert [row.direction for row in regime_probe.regimes] == [
        TrendDirection.UNKNOWN,
        TrendDirection.NEUTRAL,
        TrendDirection.NEUTRAL,
    ]
    assert regime_probe.regimes[0].effective_availability_time_utc == avail[0]
    assert store.load_run(regime_run.identity.run_id).manifest.feature_manifest.config.regimes == (
        regime,
    )
    original = calendar.get_entry(opening.date())
    future_closure = TradingDayEntry(
        trading_date=original.trading_date,
        is_trading_day=False,
        revision=2,
        availability_source="OBSERVED",
        availability_time_utc=avail[-1] + timedelta(hours=1),
    )
    revised = ExchangeCalendar.from_revision_log([original, future_closure])
    revised_probe = FeatureProbe()
    future_mutation = run_backtest_replay(
        warehouse=wh,
        config=config,
        strategy=revised_probe,
        registry=registry,
        calendar=revised,
    )
    assert revised_probe.values == strategy.values
    assert (
        future_mutation.identity.result_fingerprint_sha256 == run.identity.result_fingerprint_sha256
    )
    legacy = run_backtest_replay(
        warehouse=wh,
        config=config.model_copy(update={"features": None}),
        strategy=BarCountProbeStrategy(target_instrument_id="NSE_EQ_TCS"),
        registry=registry,
        calendar=calendar,
    )
    assert legacy.manifest.feature_manifest is None
