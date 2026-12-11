"""Integration tests for Phase 1C.4 end-to-end reconciliation, NO_DATA diagnostics & CLI."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from quantedge.cli import main as cli_main
from quantedge.core.config import load_settings
from quantedge.ingestion import (
    IngestionOpsDatabase,
    IngestionPlanner,
    IngestionPlanSpec,
    JobStatus,
    ProviderCapabilities,
    RegistrySymbolResolver,
    SQLiteJobStore,
)
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    CalendarDayStatus,
    CandleRecord,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    candles_to_polars,
)
from quantedge.quality import (
    IntervalClassification,
    MissingCauseCategory,
    QualityReportStore,
    reconcile_dataset_coverage,
)
from quantedge.reference_data import (
    ReferenceDataRepository,
    build_synthetic_reference_fixture_bundle,
)
from quantedge.storage import (
    DatasetIdentity,
    HistoricalWarehouse,
    IntegrityCheckMode,
    WarehouseConfig,
    WarehouseLayer,
)


def _bar(inst_id: str, open_utc: datetime, flags: tuple[DataQualityFlag, ...] = ()) -> CandleRecord:
    close_utc = open_utc + timedelta(minutes=1)
    return CandleRecord(
        instrument_id=inst_id,
        timeframe=Timeframe.M1,
        bar_open_time=open_utc,
        bar_close_time=close_utc,
        event_time=close_utc,
        availability_time=close_utc,
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        ingestion_time=datetime(2026, 3, 1, 10, 0, tzinfo=UTC),
        timestamp_provenance="test:1m",
        open=Decimal("100.00"),
        high=Decimal("101.00"),
        low=Decimal("99.00"),
        close=Decimal("100.50"),
        volume=100,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        quality_flags=flags,
    )


@pytest.mark.integration
def test_reconciler_no_double_counting_missing_diagnostics_and_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg_file = tmp_path / "test.toml"
    wh_root = tmp_path / "warehouse"
    cfg_file.write_text(f'warehouse_root = "{wh_root.as_posix()}"\n', encoding="utf-8")
    settings = load_settings(config_file=cfg_file, env_file=Path("/dev/null"))

    wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
    ops_db = IngestionOpsDatabase(settings.resolved_ingestion_ops_db_path)
    job_store = SQLiteJobStore(ops_db)
    ref_repo = ReferenceDataRepository(settings.resolved_reference_db_path)
    ref_repo.import_bundle(build_synthetic_reference_fixture_bundle())
    ref_snap = ref_repo.create_snapshot()

    # Build 4 calendar days: 2025-10-20 (regular trading), 2025-10-21 (temporary suspension),
    # 2025-10-22 (known holiday), 2025-10-23 (regular trading -> NO_DATA job).
    d1 = date(2025, 10, 20)
    d2 = date(2025, 10, 21)
    d3 = date(2025, 10, 22)
    d4 = date(2025, 10, 23)
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(trading_date=d1, is_trading_day=True, session=SessionSchedule()),
            TradingDayEntry(trading_date=d2, is_trading_day=True, session=SessionSchedule()),
            TradingDayEntry(
                trading_date=d3,
                is_trading_day=False,
                day_status=CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
            ),
            TradingDayEntry(trading_date=d4, is_trading_day=True, session=SessionSchedule()),
        ]
    )
    inst = Instrument(
        schema_version="1.1.0",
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
                provider_symbols={"fyers": "NSE:SYNTH_A-EQ"},
            ),
        ),
        lifecycle_events=(
            InstrumentLifecycleEvent(
                event_id="EV-SUSP-1",
                instrument_id="NSE:EQ:SYNTH_A",
                event_type=InstrumentLifecycleEventType.TEMPORARY_SUSPENSION,
                effective_date=d2,
                end_date=d2,
                ingestion_time_utc=datetime(2026, 3, 1, 10, 0, tzinfo=UTC),
            ),
        ),
    )
    reg = InstrumentRegistry.from_instruments([inst])

    # Create 10 valid regular bars on d1 + 1 invalid in-session bar (high < low -> quarantined)
    # + 1 post-close bar (15:30 IST -> quarantined OOS), leaving 364 bars missing on d1 without job.
    start_d1_utc = datetime.combine(d1, time(9, 15), tzinfo=IST).astimezone(UTC)
    bars = [_bar("NSE:EQ:SYNTH_A", start_d1_utc + timedelta(minutes=i)) for i in range(10)]
    bad_ts = start_d1_utc + timedelta(minutes=10)
    bad_df = candles_to_polars([_bar("NSE:EQ:SYNTH_A", bad_ts)]).with_columns(
        (pl.col("low") - 10_000).alias("high")
    )
    post_close = _bar(
        "NSE:EQ:SYNTH_A",
        datetime.combine(d1, time(15, 30), tzinfo=IST).astimezone(UTC),
        flags=(DataQualityFlag.POST_CLOSE_SESSION,),
    )
    raw_df = pl.concat([candles_to_polars([*bars, post_close]), bad_df])
    wh.write_silver_candles(
        raw_df,
        dataset=DatasetIdentity(
            dataset_id="recon_ds",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
            adjustment_status=AdjustmentStatus.UNVERIFIED,
        ),
        registry=reg,
        calendar=cal,
        quarantine_dirty_rows=True,
    )

    # Record a NO_DATA job covering d4
    plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="recon_ds",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime.combine(d4, time(0, 0), tzinfo=IST).astimezone(UTC),
            end_time_utc=datetime.combine(date(2025, 10, 24), time(0, 0), tzinfo=IST).astimezone(
                UTC
            ),
            as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        ),
        capabilities=ProviderCapabilities(
            provider_name="fyers",
            supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
            supported_instrument_types=frozenset({InstrumentType.EQUITY}),
            max_intraday_days_per_request=100,
            max_daily_days_per_request=366,
        ),
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    job_store.persist_plan(plan)
    job = job_store.claim_next_job(worker_id="w1", lease_seconds=60)
    assert job is not None
    job_store.transition_job(
        job_id=job.job_id,
        target_status=JobStatus.NO_DATA,
        worker_id="w1",
        expected_lease_token=job.lease_token,
        failure_category=None,
    )

    report = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id="recon_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframe=Timeframe.M1,
        start_date=d1,
        end_date=d4,
        as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        job_store=job_store,
        reference_snapshot=ref_snap,
        governance_policies=ref_repo.load_governance_policies(),
        integrity_mode=IntegrityCheckMode.CHECKSUM,
        contains_synthetic_data=True,
    )

    m = report.dataset_metrics
    assert m.expected_candles == 750  # 2 active regular days (d1 + d4) * 375
    assert m.valid_observed_candles == 10
    bd = m.interval_breakdown
    assert bd[IntervalClassification.EXPECTED_AND_PRESENT] == 10
    assert (
        bd[IntervalClassification.REJECTED_OR_QUARANTINED] == 1
    )  # post-close bar quarantined on d1
    assert bd[IntervalClassification.EXPECTED_BUT_MISSING] == 364  # remaining d1 bars without job
    assert bd[IntervalClassification.PROVIDER_REPORTED_NO_DATA] == 375  # d4 covered by NO_DATA job
    assert bd[IntervalClassification.KNOWN_MARKET_CLOSURE] == 1  # d3 holiday
    assert bd[IntervalClassification.KNOWN_INSTRUMENT_SUSPENSION] == 1  # d2 suspension
    # Exact partition of expected bars without double counting:
    assert (
        bd[IntervalClassification.EXPECTED_AND_PRESENT]
        + bd[IntervalClassification.REJECTED_OR_QUARANTINED]
        + bd[IntervalClassification.EXPECTED_BUT_MISSING]
        + bd[IntervalClassification.PROVIDER_REPORTED_NO_DATA]
    ) == m.expected_candles

    causes = {d.cause for d in report.missing_diagnostics}
    assert MissingCauseCategory.QUARANTINED_OR_REJECTED in causes
    assert MissingCauseCategory.INGESTION_NOT_ATTEMPTED in causes
    assert MissingCauseCategory.PROVIDER_NO_DATA_AMBIGUOUS in causes

    # Persist via QualityReportStore & exercise CLI commands offline
    QualityReportStore(wh_root).save_report(report)
    reg_file = tmp_path / "reg.json"
    reg_file.write_text(reg.to_canonical_json(), encoding="utf-8")

    capsys.readouterr()
    assert (
        cli_main(
            [
                "quality-expected-coverage",
                "--config",
                str(cfg_file),
                "--env-file",
                "/dev/null",
                "--synthetic-fixture",
                "--start-date",
                "2025-10-20",
                "--end-date",
                "2025-10-22",
            ]
        )
        == 0
    )
    exp_out = json.loads(capsys.readouterr().out)
    assert exp_out["network_contacted"] is False

    assert (
        cli_main(
            [
                "quality-report",
                "--config",
                str(cfg_file),
                "--env-file",
                "/dev/null",
                "--dataset-id",
                "recon_ds",
                "--dataset-version",
                "v1",
                "--list",
            ]
        )
        == 0
    )
    list_out = json.loads(capsys.readouterr().out)
    assert len(list_out["revisions"]) == 1

    assert (
        cli_main(
            [
                "quality-missing",
                "--config",
                str(cfg_file),
                "--env-file",
                "/dev/null",
                "--dataset-id",
                "recon_ds",
                "--dataset-version",
                "v1",
            ]
        )
        == 0
    )
    miss_out = json.loads(capsys.readouterr().out)
    assert miss_out["total_missing_diagnostics"] == len(report.missing_diagnostics)

    assert (
        cli_main(
            [
                "quality-readiness",
                "--config",
                str(cfg_file),
                "--env-file",
                "/dev/null",
                "--dataset-id",
                "recon_ds",
                "--dataset-version",
                "v1",
            ]
        )
        == 0
    )
    ready_out = json.loads(capsys.readouterr().out)
    assert any(
        a["purpose"] == "REPRODUCIBLE_BACKTESTING" and not a["is_ready"]
        for a in ready_out["assessments"]
    )

    # Avoid unused import warnings for CANDLE_POLARS_SCHEMA / pl
    assert isinstance(pl.DataFrame(schema=CANDLE_POLARS_SCHEMA), pl.DataFrame)


@pytest.mark.integration
def test_reconciler_equal_counts_different_timestamps_and_quarantine_alignment(
    tmp_path: Path,
) -> None:
    """Verify exact interval matching rejects compensating OOS, misaligned, or duplicate bars."""
    d = date(2025, 10, 20)
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=d,
                is_trading_day=True,
                session=SessionSchedule(local_open=time(9, 15), local_close=time(9, 20)),
            )
        ]
    )
    inst = Instrument(
        schema_version="1.0.0",
        instrument_id="NSE:EQ:SYNTH_A",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="SYNTH_A",
        settlement_type=SettlementType.PHYSICAL,
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2020, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"fyers": "NSE:SYNTH_A-EQ"},
            ),
        ),
    )
    reg = InstrumentRegistry.from_instruments([inst])
    t0 = datetime.combine(d, time(9, 15), tzinfo=IST).astimezone(UTC)

    cfg = WarehouseConfig(
        warehouse_root=tmp_path / "wh", catalog_path=tmp_path / "wh" / "cat.sqlite"
    )
    wh = HistoricalWarehouse(cfg)

    # Case A: 5 expected bars (09:15..09:19) AND 5 Silver rows where 09:16 is MISSING
    # and an unexpected 09:25 bar (outside 09:15..09:20) was ingested without calendar checking.
    equal_count_df = candles_to_polars(
        [
            _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=0)),
            _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=2)),
            _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=3)),
            _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=4)),
            _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=10)),  # unexpected out-of-session
        ]
    )
    wh.write_silver_candles(
        equal_count_df,
        dataset=DatasetIdentity(
            dataset_id="ts_mismatch_ds",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
        ),
        registry=reg,
        calendar=None,
        require_full_validation=False,
    )

    rep_a = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id="ts_mismatch_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframe=Timeframe.M1,
        start_date=d,
        end_date=d,
        as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
    )
    assert rep_a.dataset_metrics.expected_candles == 5
    assert rep_a.dataset_metrics.valid_observed_candles == 4
    assert rep_a.dataset_metrics.missing_intervals == 1
    assert rep_a.dataset_metrics.out_of_session_records == 1
    assert rep_a.dataset_metrics.coverage_pct == 80.0
    assert len(rep_a.missing_diagnostics) == 1
    assert rep_a.missing_diagnostics[0].start_time_utc == t0 + timedelta(minutes=1)
    assert rep_a.missing_diagnostics[0].end_time_utc == t0 + timedelta(minutes=2)

    # Case B: Exact quarantine interval matching:
    # 09:15, 09:17, 09:19 valid in Silver; 09:18 (invalid high<low) quarantined;
    # 09:16 missing; PLUS quarantined 09:17 (identical duplicate) and 09:25 (out-of-session)
    # MUST NOT be credited toward missing 09:16!
    bad_0918 = candles_to_polars([_bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=3))]).with_columns(
        (pl.col("low") - 10_000).alias("high")
    )
    dup_0917 = candles_to_polars([_bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=2))])
    oos_0925 = candles_to_polars(
        [
            _bar(
                "NSE:EQ:SYNTH_A",
                t0 + timedelta(minutes=10),
                flags=(DataQualityFlag.POST_CLOSE_SESSION,),
            )
        ]
    )
    batch_b = pl.concat(
        [
            candles_to_polars(
                [
                    _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=0)),
                    _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=2)),
                    _bar("NSE:EQ:SYNTH_A", t0 + timedelta(minutes=4)),
                ]
            ),
            bad_0918,
            dup_0917,
            oos_0925,
        ]
    )
    wh.write_silver_candles(
        batch_b,
        dataset=DatasetIdentity(
            dataset_id="ts_mismatch_ds",
            dataset_version="v2",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
        ),
        registry=reg,
        calendar=cal,
        quarantine_dirty_rows=True,
    )
    rep_b = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id="ts_mismatch_ds",
        dataset_version="v2",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframe=Timeframe.M1,
        start_date=d,
        end_date=d,
        as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
    )
    bd_b = rep_b.dataset_metrics.interval_breakdown
    assert bd_b[IntervalClassification.EXPECTED_AND_PRESENT] == 3
    assert bd_b[IntervalClassification.REJECTED_OR_QUARANTINED] == 1  # only 09:18
    assert bd_b[IntervalClassification.EXPECTED_BUT_MISSING] == 1  # 09:16 remains unexplained
    q_diag = next(
        x
        for x in rep_b.missing_diagnostics
        if x.cause == MissingCauseCategory.QUARANTINED_OR_REJECTED
    )
    m_diag = next(
        x
        for x in rep_b.missing_diagnostics
        if x.cause == MissingCauseCategory.INGESTION_NOT_ATTEMPTED
    )
    assert q_diag.start_time_utc == t0 + timedelta(minutes=3)
    assert m_diag.start_time_utc == t0 + timedelta(minutes=1)


@pytest.mark.integration
def test_persisted_report_frozen_against_later_job_mutations(tmp_path: Path) -> None:
    """Later ingestion job state updates must never alter interpretation of a persisted report."""
    d = date(2025, 10, 20)
    cal = ExchangeCalendar.from_entries(
        [TradingDayEntry(trading_date=d, is_trading_day=True, session=SessionSchedule())]
    )
    inst = Instrument(
        schema_version="1.0.0",
        instrument_id="NSE:EQ:SYNTH_A",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="SYNTH_A",
        settlement_type=SettlementType.PHYSICAL,
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2020, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"fyers": "NSE:SYNTH_A-EQ"},
            ),
        ),
    )
    reg = InstrumentRegistry.from_instruments([inst])
    wh_root = tmp_path / "wh"
    wh = HistoricalWarehouse(
        WarehouseConfig(warehouse_root=wh_root, catalog_path=wh_root / "cat.sqlite")
    )
    t0 = datetime.combine(d, time(9, 15), tzinfo=IST).astimezone(UTC)
    wh.write_silver_candles(
        candles_to_polars([_bar("NSE:EQ:SYNTH_A", t0)]),
        dataset=DatasetIdentity(
            dataset_id="frozen_ev_ds",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
        ),
        registry=reg,
        calendar=cal,
    )

    ops_db = IngestionOpsDatabase(wh_root / "ops.sqlite")
    job_store = SQLiteJobStore(ops_db)
    plan = IngestionPlanner().build_plan(
        spec=IngestionPlanSpec(
            dataset_id="frozen_ev_ds",
            dataset_version="v1",
            provider="fyers",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            start_time_utc=datetime.combine(d, time(0, 0), tzinfo=IST).astimezone(UTC),
            end_time_utc=datetime.combine(d + timedelta(days=1), time(0, 0), tzinfo=IST).astimezone(
                UTC
            ),
            as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        ),
        capabilities=ProviderCapabilities(
            provider_name="fyers",
            supported_timeframes=frozenset({Timeframe.M1}),
            supported_instrument_types=frozenset({InstrumentType.EQUITY}),
            max_intraday_days_per_request=100,
            max_daily_days_per_request=366,
        ),
        registry=reg,
        symbol_resolver=RegistrySymbolResolver(reg, provider_name="fyers"),
    )
    job_store.persist_plan(plan)
    now1 = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    claimed = job_store.claim_next_job(worker_id="w1", lease_seconds=60, now_utc=now1)
    assert claimed is not None
    job_store.transition_job(
        job_id=claimed.job_id,
        target_status=JobStatus.RETRY_SCHEDULED,
        worker_id="w1",
        expected_lease_token=claimed.lease_token,
        now_utc=now1,
        attempt_increment=1,
        next_retry_at_utc=now1 + timedelta(seconds=5),
    )

    rep1 = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id="frozen_ev_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframe=Timeframe.M1,
        start_date=d,
        end_date=d,
        as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        job_store=job_store,
    )
    store = QualityReportStore(wh_root)
    store.save_report(rep1)

    # Later mutate job store to NO_DATA / attempt 2
    now2 = now1 + timedelta(seconds=30)
    claimed2 = job_store.claim_next_job(worker_id="w1", lease_seconds=60, now_utc=now2)
    assert claimed2 is not None
    job_store.transition_job(
        job_id=claimed2.job_id,
        target_status=JobStatus.NO_DATA,
        worker_id="w1",
        expected_lease_token=claimed2.lease_token,
        now_utc=now2,
        attempt_increment=1,
    )

    loaded1, loaded_rev = store.load_report(
        dataset_id="frozen_ev_ds", dataset_version="v1", revision=1
    )
    assert loaded_rev.ingestion_evidence_sha256 == rep1.ingestion_evidence_sha256
    assert loaded1.ingestion_evidence[0].status == JobStatus.RETRY_SCHEDULED.value
    assert loaded1.ingestion_evidence[0].attempt_count == 1
    assert loaded1.missing_diagnostics[0].cause == MissingCauseCategory.INGESTION_JOB_FAILED

    rep2 = reconcile_dataset_coverage(
        warehouse=wh,
        registry=reg,
        calendar=cal,
        dataset_id="frozen_ev_ds",
        dataset_version="v1",
        instrument_ids=("NSE:EQ:SYNTH_A",),
        timeframe=Timeframe.M1,
        start_date=d,
        end_date=d,
        as_of_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        job_store=job_store,
    )
    assert rep2.report_id != rep1.report_id
    assert rep2.ingestion_evidence_sha256 != rep1.ingestion_evidence_sha256
    assert rep2.ingestion_evidence[0].status == JobStatus.NO_DATA.value
