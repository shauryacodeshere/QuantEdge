"""Integration tests for Phase 2A deterministic market replay, causality, & CLI."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from quantedge.backtesting import (
    AvailabilityPolicy,
    BacktestConfig,
    BacktestDataError,
    BacktestGovernanceError,
    BacktestLookaheadError,
    BacktestReplayResult,
    BacktestRunStore,
    BacktestSimulationPolicy,
    ExecutionTimingPolicy,
    ResearchRunMode,
    SessionFilterPolicy,
    assert_signal_not_executable_before,
    run_backtest_replay,
)
from quantedge.cli import main as cli_main
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    CalendarDayStatus,
    CandleRecord,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SessionType,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    candles_to_polars,
)
from quantedge.quality import QualityReportStore, reconcile_dataset_coverage
from quantedge.reference_data import (
    ReferenceDataRepository,
    build_synthetic_reference_fixture_bundle,
)
from quantedge.storage import (
    DatasetIdentity,
    GovernanceStatus,
    HistoricalWarehouse,
    WarehouseConfig,
    WarehouseLayer,
)
from quantedge.strategies import (
    BarCountProbeStrategy,
    MultiTimeframeProbeStrategy,
    SignalDirection,
)


def _candle(
    inst_id: str,
    open_utc: datetime,
    *,
    tf: Timeframe = Timeframe.M1,
    avail_utc: datetime | None = None,
    avail_src: AvailabilitySource = AvailabilitySource.ESTIMATED_RULE,
    vol: int | None = 500,
    flags: tuple[DataQualityFlag, ...] = (),
) -> CandleRecord:
    delta = timedelta(minutes=5) if tf == Timeframe.M5 else timedelta(minutes=1)
    close_utc = open_utc + delta
    return CandleRecord(
        instrument_id=inst_id,
        timeframe=tf,
        bar_open_time=open_utc,
        bar_close_time=close_utc,
        event_time=close_utc,
        availability_time=avail_utc if avail_src != AvailabilitySource.UNKNOWN else None,
        availability_source=avail_src,
        ingestion_time=datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
        timestamp_provenance="synthetic:phase2a",
        open=Decimal("100.00"),
        high=Decimal("101.00"),
        low=Decimal("99.50"),
        close=Decimal("100.50"),
        volume=vol,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        quality_flags=flags,
    )


def _setup_fixture_env(
    tmp_path: Path,
    *,
    seal: bool = True,
    special_day: date | None = date(2025, 10, 21),
    include_mtf_5m: bool = False,
    include_post_close: bool = True,
    skip_minute_index: int | None = None,
) -> tuple[
    HistoricalWarehouse,
    InstrumentRegistry,
    ExchangeCalendar,
    Path,
    date,
    date,
]:
    wh_root = tmp_path / "wh"
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=wh_root,
            catalog_path=wh_root / "catalog.sqlite",
            instrument_buckets=4,
        )
    )
    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"synthetic": "SYNTH_A"},
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:EQ:SYNTH_B",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_B",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"synthetic": "SYNTH_B"},
                    ),
                ),
            ),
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
                        provider_symbols={"synthetic": "NIFTY50"},
                    ),
                ),
            ),
        ]
    )

    d1 = date(2025, 10, 20)
    d2 = special_day or date(2025, 10, 21)
    sched_reg = SessionSchedule()
    sched_special = SessionSchedule(
        session_type=SessionType.SPECIAL,
        local_open=time(18, 0),
        local_close=time(18, 10),
    )
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=d1,
                is_trading_day=True,
                day_status=CalendarDayStatus.VERIFIED_TRADING,
                session=sched_reg,
            ),
            TradingDayEntry(
                trading_date=d2,
                is_trading_day=True,
                day_status=CalendarDayStatus.VERIFIED_TRADING,
                session=sched_special if special_day is not None else sched_reg,
                note="Special synthetic session" if special_day else "",
            ),
        ]
    )

    ref_db = tmp_path / "reference_data.sqlite"
    ref_repo = ReferenceDataRepository(ref_db)
    bundle = build_synthetic_reference_fixture_bundle()
    ref_repo.import_bundle(bundle)
    ref_snap = ref_repo.create_snapshot()

    ds = DatasetIdentity(
        dataset_id="bt_synth_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        governance=GovernanceStatus(
            reference_snapshot_id=ref_snap.snapshot_id,
            contains_synthetic_reference_data=True,
        ),
    )

    d1_open = datetime.combine(d1, time(9, 15), tzinfo=IST).astimezone(UTC)
    bars: list[CandleRecord] = []
    # 10 regular 1m bars on d1 (optional gap at skip_minute_index)
    for m in range(10):
        if skip_minute_index is not None and m == skip_minute_index:
            continue
        t_open = d1_open + timedelta(minutes=m)
        t_close = t_open + timedelta(minutes=1)
        bars.append(_candle("NSE:EQ:SYNTH_B", t_open, avail_utc=t_close))
        bars.append(_candle("NSE:EQ:SYNTH_A", t_open, avail_utc=t_close))
        bars.append(_candle("NSE:IDX:NIFTY50", t_open, avail_utc=t_close, vol=None))

    if include_post_close:
        pc_open = datetime.combine(d1, time(15, 30), tzinfo=IST).astimezone(UTC)
        pc_close = pc_open + timedelta(minutes=1)
        bars.append(
            _candle(
                "NSE:EQ:SYNTH_A",
                pc_open,
                avail_utc=pc_close,
                flags=(DataQualityFlag.POST_CLOSE_SESSION,),
            )
        )

    if special_day is not None:
        sp_open = datetime.combine(d2, time(18, 0), tzinfo=IST).astimezone(UTC)
        for m in range(3):
            t_o = sp_open + timedelta(minutes=m)
            bars.append(
                _candle(
                    "NSE:EQ:SYNTH_A",
                    t_o,
                    avail_utc=t_o + timedelta(minutes=1),
                    flags=(DataQualityFlag.SPECIAL_SESSION_BAR,),
                )
            )

    if include_mtf_5m:
        for b in range(2):
            m5_open = d1_open + timedelta(minutes=b * 5)
            m5_close = m5_open + timedelta(minutes=5)
            bars.append(_candle("NSE:EQ:SYNTH_A", m5_open, tf=Timeframe.M5, avail_utc=m5_close))

    # Write into warehouse (quarantining post-close/special only if disallowed, so keep raw valid)
    wh.write_silver_candles(candles_to_polars(bars), dataset=ds, quarantine_dirty_rows=True)
    if seal:
        wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    cfg_toml = tmp_path / "bt_test.toml"
    cfg_toml.write_text(
        f'warehouse_root = "{wh_root.as_posix()}"\n'
        f"warehouse_instrument_buckets = 4\n"
        f'reference_db_path = "{ref_db.as_posix()}"\n',
        encoding="utf-8",
    )
    return wh, reg, cal, cfg_toml, d1, d2


@pytest.mark.integration
def test_chronological_replay_ordering_batching_warmup_sessions_and_reproducibility(
    tmp_path: Path,
) -> None:
    wh, reg, cal, _, d1, d2 = _setup_fixture_env(
        tmp_path,
        seal=True,
        special_day=date(2025, 10, 21),
        include_mtf_5m=False,
        include_post_close=True,
        skip_minute_index=5,  # deliberate missing bar gap on minute 5
    )

    # Persist QualityReportStore revision so ReproducibilityManifest captures it cleanly
    ref_repo = ReferenceDataRepository(tmp_path / "reference_data.sqlite")
    ref_snap = ref_repo.create_snapshot()
    q_report = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id="bt_synth_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A", "NSE:EQ:SYNTH_B", "NSE:IDX:NIFTY50"),
        timeframe=Timeframe.M1,
        start_date=d1,
        end_date=d2,
        reference_snapshot=ref_snap,
        contains_synthetic_data=True,
    )
    QualityReportStore(wh.config.warehouse_root).save_report(q_report)

    start_utc = datetime.combine(d1, time(9, 15), tzinfo=IST).astimezone(UTC)
    end_utc = datetime.combine(d2, time(18, 30), tzinfo=IST).astimezone(UTC)

    # Deliberately set replay_batch_size=4 (< simultaneous instruments or mid-batch chunk split!)
    # Warmup = 3 ticks -> 9 ticks total active (d1 has 9 valid bars because minute 5 is missing;
    # special day bars are excluded under VERIFIED_REGULAR_ONLY!)
    cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id="bt_synth_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_B", "NSE:EQ:SYNTH_A", "NSE:IDX:NIFTY50"),
        timeframes=(Timeframe.M1,),
        start_time_utc=start_utc,
        end_time_utc=end_utc,
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
        warmup_bars=3,
        replay_batch_size=4,
        max_history_window=5,
        simulation_policy=BacktestSimulationPolicy(
            availability_policy=AvailabilityPolicy.ESTIMATED_POLICY_ALLOWED,
            session_filter_policy=SessionFilterPolicy.VERIFIED_REGULAR_ONLY,
            exclude_post_close=True,
            require_verified_calendar=True,
            execution_timing=ExecutionTimingPolicy(execution_delay_seconds=1),
        ),
    )

    strat1 = BarCountProbeStrategy(
        target_instrument_id="NSE:EQ:SYNTH_A",
        timeframe=Timeframe.M1,
        emit_every_n_bars=2,
        lookback_window_check=5,
    )
    res1 = run_backtest_replay(
        warehouse=wh, config=cfg, strategy=strat1, registry=reg, calendar=cal
    )

    # Chronological & deterministic sorted instrument ordering inside simultaneous batches
    # (even though SYNTH_B was written before SYNTH_A!)
    first_tick_insts = [x[0] for x in strat1.observed_sequence[:3]]
    assert first_tick_insts == ["NSE:EQ:SYNTH_A", "NSE:EQ:SYNTH_B", "NSE:IDX:NIFTY50"]
    avail_times = [x[2] for x in strat1.observed_sequence]
    assert avail_times == sorted(avail_times)

    # Warm-up (3 ticks) + active (6 ticks across 9 valid bars, missing minute 5 preserved cleanly)
    assert res1.diagnostics.warmup_batches == 3
    assert res1.diagnostics.active_batches == 6
    assert res1.diagnostics.total_decision_ticks == 9
    assert res1.diagnostics.observations_dispatched == 27  # 9 ticks * 3 instruments
    assert res1.diagnostics.gaps_detected_count == 3  # 1 gap per instrument on missing minute 5
    assert res1.diagnostics.observations_filtered_session == 3  # 3 special-session bars excluded
    assert res1.diagnostics.peak_history_buffer_items <= 15  # 3 instruments * max_history_window(5)
    assert res1.diagnostics.synthetic_disclaimer is not None
    assert res1.manifest.quality_report_ref is not None
    assert res1.manifest.quality_report_ref.report_id == q_report.report_id

    # Signals generated only AFTER warmup ticks, never on INDEX, never executable at bar_open
    assert len(res1.signals) == 3  # active bars 2, 4, 6
    assert res1.signals[0].legs[0].direction == SignalDirection.LONG
    first_trig_open = datetime.fromisoformat(str(res1.signals[0].metadata["trigger_bar_open_utc"]))
    assert res1.signals[0].earliest_executable_time_utc > first_trig_open
    with pytest.raises(BacktestLookaheadError, match="Premature execution rejected"):
        assert_signal_not_executable_before(
            res1.signals[0],
            proposed_execution_time_utc=first_trig_open,
        )
    assert res1.signals[0].decision_time_utc > first_trig_open

    # Reproducibility: independent 2nd run yields different run_id, IDENTICAL result fingerprint!
    strat2 = BarCountProbeStrategy(
        target_instrument_id="NSE:EQ:SYNTH_A",
        timeframe=Timeframe.M1,
        emit_every_n_bars=2,
        lookback_window_check=5,
    )
    res2 = run_backtest_replay(
        warehouse=wh, config=cfg, strategy=strat2, registry=reg, calendar=cal
    )
    assert res1.identity.run_id != res2.identity.run_id
    assert res1.identity.result_fingerprint_sha256 == res2.identity.result_fingerprint_sha256

    # Special session INCLUDED when policy selects INCLUDE_SPECIAL_SESSIONS
    cfg_special = cfg.model_copy(
        update={
            "simulation_policy": cfg.simulation_policy.model_copy(
                update={"session_filter_policy": SessionFilterPolicy.INCLUDE_SPECIAL_SESSIONS}
            )
        }
    )
    res_sp = run_backtest_replay(
        warehouse=wh,
        config=cfg_special,
        strategy=BarCountProbeStrategy(target_instrument_id="NSE:EQ:SYNTH_A", emit_every_n_bars=2),
        registry=reg,
        calendar=cal,
    )
    assert res_sp.diagnostics.special_session_observations == 3
    assert res_sp.diagnostics.observations_filtered_session == 0


@pytest.mark.integration
def test_multi_timeframe_replay_prevents_future_htf_leakage(tmp_path: Path) -> None:
    wh, reg, cal, _, d1, _ = _setup_fixture_env(
        tmp_path,
        seal=True,
        special_day=None,
        include_mtf_5m=True,
        include_post_close=False,
    )
    start_utc = datetime.combine(d1, time(9, 15), tzinfo=IST).astimezone(UTC)
    end_utc = start_utc + timedelta(minutes=12)

    cfg = BacktestConfig(
        strategy_id="test_mtf_probe_v1",
        dataset_id="bt_synth_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframes=(Timeframe.M1, Timeframe.M5),
        start_time_utc=start_utc,
        end_time_utc=end_utc,
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
        simulation_policy=BacktestSimulationPolicy(
            session_filter_policy=SessionFilterPolicy.VERIFIED_REGULAR_ONLY,
            require_verified_calendar=True,
        ),
    )
    mtf_strat = MultiTimeframeProbeStrategy(
        target_instrument_id="NSE:EQ:SYNTH_A",
        primary_timeframe=Timeframe.M1,
        higher_timeframe=Timeframe.M5,
    )
    res = run_backtest_replay(
        warehouse=wh, config=cfg, strategy=mtf_strat, registry=reg, calendar=cal
    )

    # First 4 minutes (09:16..09:19 IST) CANNOT see 09:15-09:20 5m candle!
    m5_first_close = start_utc + timedelta(minutes=5)
    for dec_dt, latest_htf_close in mtf_strat.higher_tf_snapshots:
        if dec_dt < m5_first_close:
            assert latest_htf_close is None
        elif dec_dt < start_utc + timedelta(minutes=10):
            assert latest_htf_close == m5_first_close
        else:
            assert latest_htf_close == start_utc + timedelta(minutes=10)
    assert res.diagnostics.signals_emitted == 2  # emitted cleanly at 09:20 and 09:25 closes


@pytest.mark.integration
def test_replay_blocks_unsealed_corrupted_synthetic_and_unavailable_data(
    tmp_path: Path,
) -> None:
    wh, reg, cal, _, d1, d2 = _setup_fixture_env(
        tmp_path, seal=False, special_day=None, include_post_close=False
    )
    start_utc = datetime.combine(d1, time(9, 15), tzinfo=IST).astimezone(UTC)
    end_utc = datetime.combine(d2, time(15, 30), tzinfo=IST).astimezone(UTC)

    cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id="bt_synth_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframes=(Timeframe.M1,),
        start_time_utc=start_utc,
        end_time_utc=end_utc,
        run_mode=ResearchRunMode.SYNTHETIC_EXPLORATORY,
        allow_synthetic_data=True,
    )
    strat = BarCountProbeStrategy(target_instrument_id="NSE:EQ:SYNTH_A")

    # 1. Unsealed BUILDING dataset MUST be rejected
    with pytest.raises(BacktestDataError, match="SEALED"):
        run_backtest_replay(warehouse=wh, config=cfg, strategy=strat, registry=reg, calendar=cal)

    wh.seal_dataset(dataset_id="bt_synth_ds", dataset_version="v1")

    # 2. Synthetic dataset without allow_synthetic_data MUST be rejected
    cfg_no_synth = cfg.model_copy(update={"allow_synthetic_data": False})
    with pytest.raises(BacktestGovernanceError, match="allow_synthetic_data=True"):
        run_backtest_replay(
            warehouse=wh, config=cfg_no_synth, strategy=strat, registry=reg, calendar=cal
        )

    # 3. Synthetic dataset in AUTHORITATIVE_BACKTEST mode MUST be rejected
    cfg_auth = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id="bt_synth_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframes=(Timeframe.M1,),
        start_time_utc=start_utc,
        end_time_utc=end_utc,
        run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
        allow_synthetic_data=False,
    )
    with pytest.raises(BacktestGovernanceError, match="AUTHORITATIVE_BACKTEST"):
        run_backtest_replay(
            warehouse=wh, config=cfg_auth, strategy=strat, registry=reg, calendar=cal
        )

    # 4. Availability checks: OBSERVED_ONLY rejects ESTIMATED_RULE; UNKNOWN fails closed
    cfg_obs_only = cfg.model_copy(
        update={
            "simulation_policy": BacktestSimulationPolicy(
                availability_policy=AvailabilityPolicy.OBSERVED_ONLY
            )
        }
    )
    with pytest.raises(BacktestLookaheadError, match="OBSERVED_ONLY"):
        run_backtest_replay(
            warehouse=wh, config=cfg_obs_only, strategy=strat, registry=reg, calendar=cal
        )

    # Unknown availability fails closed when written directly into another dataset version
    ds_unk = DatasetIdentity(
        dataset_id="bt_unk_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )
    unk_bar = _candle("NSE:EQ:SYNTH_A", start_utc, avail_src=AvailabilitySource.UNKNOWN)
    wh.write_silver_candles(candles_to_polars([unk_bar]), dataset=ds_unk)
    wh.seal_dataset(dataset_id="bt_unk_ds", dataset_version="v1")
    with pytest.raises(BacktestLookaheadError, match="Unknown availability_time"):
        run_backtest_replay(
            warehouse=wh,
            config=cfg.model_copy(update={"dataset_id": "bt_unk_ds"}),
            strategy=strat,
            registry=reg,
            calendar=cal,
        )

    # 5. SHA-256 corrupted Parquet rejected on target instrument manifest
    m0 = wh.catalog.list_committed_for_query(
        dataset_id="bt_synth_ds",
        dataset_version="v1",
        timeframe=Timeframe.M1,
        instrument_ids=("NSE:EQ:SYNTH_A",),
    )[0]
    p0 = wh.config.warehouse_root / m0.relative_path
    orig = p0.read_bytes()
    p0.write_bytes(b"\x00" + orig[1:])
    with pytest.raises(BacktestDataError, match="checksum mismatch"):
        run_backtest_replay(warehouse=wh, config=cfg, strategy=strat, registry=reg, calendar=cal)


@pytest.mark.integration
def test_backtest_offline_cli_workflow_and_safety_blocks(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wh, _, _, cfg_toml, _, _ = _setup_fixture_env(
        tmp_path, seal=True, special_day=None, include_post_close=False
    )
    # Use a distinct date (2025-11-03) not present in build_synthetic_reference_fixture_bundle
    d_cli = date(2025, 11, 3)
    d_cli_open = datetime.combine(d_cli, time(9, 15), tzinfo=IST).astimezone(UTC)
    cli_bars = [
        _candle(
            "NSE:EQ:SYNTH_A",
            d_cli_open + timedelta(minutes=m),
            avail_utc=d_cli_open + timedelta(minutes=m + 1),
        )
        for m in range(10)
    ] + [
        _candle(
            "NSE:EQ:SYNTH_B",
            d_cli_open + timedelta(minutes=m),
            avail_utc=d_cli_open + timedelta(minutes=m + 1),
        )
        for m in range(10)
    ]
    ds_cli = DatasetIdentity(
        dataset_id="bt_cli_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )
    wh.write_silver_candles(candles_to_polars(cli_bars), dataset=ds_cli)
    wh.seal_dataset(dataset_id="bt_cli_ds", dataset_version="v1")

    ref_repo = ReferenceDataRepository(tmp_path / "reference_data.sqlite")
    from quantedge.reference_data import LocalFixtureBundle, SourceProvenance

    sched = SessionSchedule()
    ref_repo.import_bundle(
        LocalFixtureBundle(
            is_synthetic=True,
            provenance=SourceProvenance(
                source_id="synthetic_cli_cal", source_name="Synth", is_synthetic=True
            ),
            calendar_entries=(
                TradingDayEntry(
                    trading_date=d_cli,
                    is_trading_day=True,
                    day_status=CalendarDayStatus.VERIFIED_TRADING,
                    session=sched,
                ),
            ),
        )
    )

    start_iso = datetime.combine(d_cli, time(9, 15), tzinfo=IST).astimezone(UTC).isoformat()
    end_iso = datetime.combine(d_cli, time(15, 30), tzinfo=IST).astimezone(UTC).isoformat()

    rc_val = cli_main(
        [
            "backtest-validate-config",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--dataset-id",
            "bt_cli_ds",
            "--dataset-version",
            "v1",
            "--instruments",
            "NSE:EQ:SYNTH_A,NSE:EQ:SYNTH_B",
            "--start-utc",
            start_iso,
            "--end-utc",
            end_iso,
            "--allow-synthetic",
            "--check-warehouse",
        ]
    )
    assert rc_val == 0
    val_out = json.loads(capsys.readouterr().out)
    assert val_out["config_valid"] is True
    assert val_out["validation_scope"] == "signal_only"
    assert val_out["network_contacted"] is False

    rc_rep = cli_main(
        [
            "backtest-replay-synthetic",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--dataset-id",
            "bt_cli_ds",
            "--dataset-version",
            "v1",
            "--instruments",
            "NSE:EQ:SYNTH_A,NSE:EQ:SYNTH_B",
            "--target-instrument",
            "NSE:EQ:SYNTH_A",
            "--start-utc",
            start_iso,
            "--end-utc",
            end_iso,
            "--warmup-bars",
            "2",
            "--emit-every",
            "4",
            "--persist",
        ]
    )
    assert rc_rep == 0
    rep_out = json.loads(capsys.readouterr().out)
    run_id = rep_out["run_id"]
    assert rep_out["persisted"] is True
    assert rep_out["execution_scope"] == "signal_only"
    assert rep_out["signals_emitted"] == 2
    assert rep_out["network_contacted"] is False

    rc_insp = cli_main(
        [
            "backtest-inspect-run",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--run-id",
            run_id,
        ]
    )
    assert rc_insp == 0
    insp_out = json.loads(capsys.readouterr().out)
    assert insp_out["execution_scope"] == "signal_only"
    assert insp_out["identity"]["result_fingerprint_sha256"] == rep_out["result_fingerprint_sha256"]

    rc_diag = cli_main(
        [
            "backtest-diagnostics",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--run-id",
            run_id,
        ]
    )
    assert rc_diag == 0
    diag_out = json.loads(capsys.readouterr().out)
    assert diag_out["diagnostics"]["active_batches"] == 8
    assert BacktestReplayResult is not None
    assert BacktestRunStore is not None
    assert pl.DataFrame is not None
    assert wh.config.warehouse_root.exists()


@pytest.mark.integration
def test_audit_authoritative_gates_source_identity_and_subsecond_availability(
    tmp_path: Path,
) -> None:
    import shutil
    import subprocess

    from quantedge.backtesting import BacktestConfigError, resolve_source_identity
    from quantedge.reference_data import (
        IndexConstituentRecord,
        IndexCoverageWindow,
        LocalFixtureBundle,
        SourceGovernanceRecord,
        SourceProvenance,
        VerificationStatus,
    )

    git_exe = shutil.which("git")
    assert git_exe is not None

    # 1. Source identity excludes .env / secrets / datasets and reports dirty vs clean Git state
    mock_repo = tmp_path / "clean_repo"
    (mock_repo / "src" / "quantedge").mkdir(parents=True)
    (mock_repo / "src" / "quantedge" / "__init__.py").write_text('__version__ = "0.3.0"\n')
    (mock_repo / "pyproject.toml").write_text('[project]\nname = "quantedge"\n')
    (mock_repo / "uv.lock").write_text("version = 1\n")
    (mock_repo / ".gitignore").write_text(".env\nsecrets/\ndata/\n")
    subprocess.run([git_exe, "-C", str(mock_repo), "init", "-q"], check=True)  # noqa: S603
    subprocess.run(  # noqa: S603
        [git_exe, "-C", str(mock_repo), "config", "user.email", "test@example.com"], check=True
    )
    subprocess.run(  # noqa: S603
        [git_exe, "-C", str(mock_repo), "config", "user.name", "Test"], check=True
    )
    subprocess.run([git_exe, "-C", str(mock_repo), "add", "."], check=True)  # noqa: S603
    subprocess.run([git_exe, "-C", str(mock_repo), "commit", "-q", "-m", "init"], check=True)  # noqa: S603

    # Adding .env and data/ files MUST NOT affect working_tree_dirty or source digest!
    (mock_repo / ".env").write_text("FYERS_SECRET_KEY=top_secret_value\n")
    (mock_repo / "data").mkdir()
    (mock_repo / "data" / "dump.parquet").write_bytes(b"parquet")
    id_clean = resolve_source_identity(repo_root=mock_repo)
    assert id_clean.working_tree_dirty is False
    assert id_clean.dirty_paths_count == 0
    assert id_clean.git_commit_sha is not None
    assert id_clean.lockfile_sha256 is not None

    # Editing tracked source marks dirty cleanly
    (mock_repo / "src" / "quantedge" / "__init__.py").write_text('__version__ = "0.3.0-edit"\n')
    id_dirty = resolve_source_identity(repo_root=mock_repo)
    assert id_dirty.working_tree_dirty is True
    assert id_dirty.dirty_paths_count == 1
    assert id_dirty.combined_source_digest != id_clean.combined_source_digest
    subprocess.run(  # noqa: S603
        [git_exe, "-C", str(mock_repo), "checkout", "--", "src/quantedge/__init__.py"], check=True
    )

    # 2. Build an authoritative non-synthetic sealed dataset + verified quality report
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=tmp_path / "wh",
            catalog_path=tmp_path / "wh" / "catalog.sqlite",
            instrument_buckets=4,
        )
    )
    d1 = date(2025, 10, 20)
    sched = SessionSchedule(local_open=time(9, 15), local_close=time(9, 20))
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=d1,
                is_trading_day=True,
                day_status=CalendarDayStatus.VERIFIED_TRADING,
                session=sched,
                source_id="auth_nse",
                availability_time_utc=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
                availability_source="OBSERVED",
            )
        ]
    )
    reg = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                settlement_type=SettlementType.PHYSICAL,
                listing_date=date(2020, 1, 1),
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                    ),
                ),
            )
        ]
    )
    ref_repo = ReferenceDataRepository(tmp_path / "auth_ref.sqlite")
    now_ref = datetime(2025, 10, 20, 11, 0, tzinfo=UTC)
    auth_gov_policy = SourceGovernanceRecord(
        source_id="verified_feed",
        source_name="Authoritative Verified Test Feed",
        verification_status=VerificationStatus.VERIFIED,
        historical_retrieval_approved=True,
        local_storage_approved=True,
        derived_research_approved=True,
        permission_evidence=("written_license_001",),
        verified_at_utc=now_ref,
    )
    ref_repo.import_bundle(
        LocalFixtureBundle(
            is_synthetic=False,
            provenance=SourceProvenance(
                source_id="verified_feed", source_name="AuthFeed", is_synthetic=False
            ),
            calendar_entries=tuple(cal._entries.values()) if hasattr(cal, "_entries") else (),
            index_constituents=(
                IndexConstituentRecord(
                    record_id="CONST-001",
                    index_id="NSE:IDX:NIFTY50",
                    instrument_id="NSE:EQ:SYNTH_A",
                    effective_from=date(2024, 1, 1),
                    availability_time_utc=datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
                    availability_source=AvailabilitySource.OBSERVED,
                    ingestion_time_utc=now_ref,
                    source_id="verified_feed",
                ),
            ),
            index_coverage=(
                IndexCoverageWindow(
                    coverage_id="COV-001",
                    index_id="NSE:IDX:NIFTY50",
                    coverage_from=d1,
                    coverage_to=d1,
                    is_complete=True,
                    source_id="verified_feed",
                    ingestion_time_utc=now_ref - timedelta(days=1),
                ),
            ),
            governance_records=(auth_gov_policy,),
        )
    )
    ref_snap = ref_repo.create_snapshot()
    auth_ds_gov = GovernanceStatus(
        fyers_licensing_verified=True,
        cash_dividend_adjustment_verified=False,
        raw_execution_prices_available=False,
        historical_constituents_verified=True,
        official_nse_calendar_verified=True,
        reference_snapshot_id=ref_snap.snapshot_id,
        contains_synthetic_reference_data=False,
    )
    ds = DatasetIdentity(
        dataset_id="auth_split_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="verified_feed",
        adjustment_status=AdjustmentStatus.SPLIT_ADJUSTED,
        governance=auth_ds_gov,
    )

    d1_open = datetime.combine(d1, time(9, 15), tzinfo=IST).astimezone(UTC)
    bars: list[CandleRecord] = []
    for m in range(5):
        o = d1_open + timedelta(minutes=m)
        c = o + timedelta(minutes=1)
        # Candle 0 available at 09:16:00.250 IST (250ms post-close)
        avail = c + timedelta(milliseconds=250) if m == 0 else c
        bars.append(
            CandleRecord(
                instrument_id="NSE:EQ:SYNTH_A",
                timeframe=Timeframe.M1,
                bar_open_time=o,
                bar_close_time=c,
                event_time=c,
                availability_time=avail,
                availability_source=AvailabilitySource.OBSERVED,
                ingestion_time=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
                timestamp_provenance="auth:1m",
                open=Decimal("100.00"),
                high=Decimal("101.00"),
                low=Decimal("99.50"),
                close=Decimal("100.50"),
                volume=500,
                source="verified_feed",
                adjustment_status=AdjustmentStatus.SPLIT_ADJUSTED,
            )
        )
    wh.write_silver_candles(candles_to_polars(bars), dataset=ds, registry=reg, calendar=cal)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    start_utc = d1_open
    end_utc = d1_open + timedelta(minutes=6)
    auth_cfg = BacktestConfig(
        strategy_id="test_bar_count_probe_v1",
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        adjustment_status=AdjustmentStatus.SPLIT_ADJUSTED,
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframes=(Timeframe.M1,),
        start_time_utc=start_utc,
        end_time_utc=end_utc,
        run_mode=ResearchRunMode.AUTHORITATIVE_BACKTEST,
        allow_synthetic_data=False,
        simulation_policy=BacktestSimulationPolicy(
            availability_policy=AvailabilityPolicy.OBSERVED_ONLY,
            execution_timing=ExecutionTimingPolicy(execution_delay_seconds=0),
        ),
    )
    strat = BarCountProbeStrategy(target_instrument_id="NSE:EQ:SYNTH_A", emit_every_n_bars=1)

    # Bypass via dirty source_root blocked
    (mock_repo / "src" / "quantedge" / "__init__.py").write_text('__version__ = "dirty"\n')
    with pytest.raises(BacktestGovernanceError, match="clean committed Git"):
        run_backtest_replay(
            warehouse=wh,
            config=auth_cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            source_root=mock_repo,
        )
    subprocess.run(  # noqa: S603
        [git_exe, "-C", str(mock_repo), "checkout", "--", "src/quantedge/__init__.py"], check=True
    )

    # Blocked without QualityReportStore report
    with pytest.raises(BacktestGovernanceError, match="requires a persisted QualityReportStore"):
        run_backtest_replay(
            warehouse=wh,
            config=auth_cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            source_root=mock_repo,
        )

    # model_construct bypass of allow_unknown_availability rejected cleanly at runtime
    bypass_cfg = BacktestConfig.model_construct(
        **{
            **auth_cfg.model_dump(),
            "simulation_policy": BacktestSimulationPolicy.model_construct(
                **{
                    **auth_cfg.simulation_policy.model_dump(),
                    "allow_unknown_availability": True,
                }
            ),
        }
    )
    with pytest.raises(BacktestGovernanceError, match="allow_unknown_availability=True"):
        run_backtest_replay(
            warehouse=wh,
            config=bypass_cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            source_root=mock_repo,
        )

    # Persist matching verified QualityReport -> AUTHORITATIVE_BACKTEST passes & checks 09:16:00.000
    q_rep = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframe=Timeframe.M1,
        start_date=d1,
        end_date=d1,
        reference_snapshot=ref_snap,
        governance_policies=(auth_gov_policy,),
        contains_synthetic_data=False,
    )
    QualityReportStore(wh.config.warehouse_root).save_report(q_rep)

    with pytest.raises(BacktestGovernanceError, match="requires as-of universe evidence"):
        run_backtest_replay(
            warehouse=wh,
            config=auth_cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            source_root=mock_repo,
        )

    from quantedge.backtesting.contracts import IndexUniverseSelection

    selection = IndexUniverseSelection(
        index_id="NSE:IDX:NIFTY50",
        reference_snapshot_id=ref_snap.snapshot_id,
        known_as_of_utc=start_utc,
    )
    auth_cfg = auth_cfg.model_copy(update={"universe_selection": selection})
    res = run_backtest_replay(
        warehouse=wh,
        config=auth_cfg,
        strategy=strat,
        registry=reg,
        calendar=cal,
        source_root=mock_repo,
        reference_repository=ref_repo,
    )
    from quantedge.backtesting import BacktestRunStore, FixedLotSyntheticIntentProposer

    class CustomProposer(FixedLotSyntheticIntentProposer):
        called = False

        def propose_intents(self, **kwargs):
            self.called = True
            return super().propose_intents(**kwargs)

    proposer = CustomProposer(quantity_per_signal=1)
    store = BacktestRunStore(wh.config.warehouse_root)
    before = store.list_run_ids()
    with pytest.raises(BacktestGovernanceError, match="governed warehouse"):
        run_backtest_replay(
            warehouse=wh,
            config=auth_cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            source_root=mock_repo,
            reference_repository=ref_repo,
            order_proposer=proposer,
            persist_run=True,
        )
    assert not proposer.called
    assert store.list_run_ids() == before
    assert res.manifest.universe_provenance.kind == "reference_as_of"
    assert (
        res.manifest.universe_provenance.reference_content_sha256
        == ref_snap.content_fingerprint_sha256
    )
    assert res.manifest.source_identity == id_clean
    assert res.manifest.quality_report_ref is not None
    # Signal 0 triggered by candle 0 available at 09:16:00.250 IST cannot fill at 09:16:00.000 IST
    t_0916_close = d1_open + timedelta(minutes=1)
    assert res.signals[0].decision_time_utc == t_0916_close + timedelta(milliseconds=250)
    with pytest.raises(BacktestLookaheadError, match="Premature execution rejected"):
        assert_signal_not_executable_before(
            res.signals[0], proposed_execution_time_utc=t_0916_close
        )
    assert BacktestConfigError is not None
