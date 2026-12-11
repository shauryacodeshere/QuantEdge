"""Integration and fault-injection tests for Phase 1C.1 HistoricalWarehouse."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketDataValidationError,
    MarketSegment,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    candles_to_polars,
    scaled_int64_to_decimal,
)
from quantedge.storage import (
    CandleQuery,
    DatasetIdentity,
    DatasetLifecycleState,
    HistoricalWarehouse,
    IntegrityCheckMode,
    IntegrityIssueType,
    PublicationState,
    WarehouseConfig,
    WarehouseConflictError,
    WarehouseCorruptionError,
    WarehouseLayer,
    WarehouseQueryError,
    WriteOutcome,
)


def _build_fixture_registry() -> InstrumentRegistry:
    return InstrumentRegistry.from_instruments(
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
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:IDX:SYNTH_50",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="SYNTH_50",
                settlement_type=SettlementType.NONE,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=False,
                    ),
                ),
            ),
        ]
    )


def _build_fixture_calendar() -> ExchangeCalendar:
    return ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2026, 12, 7), is_trading_day=True, session=SessionSchedule()
            ),
            TradingDayEntry(
                trading_date=date(2026, 12, 8), is_trading_day=True, session=SessionSchedule()
            ),
        ]
    )


def _make_candles(
    *,
    trading_date: date,
    count: int = 5,
    start_minute_offset: int = 0,
    price_bump: Decimal = Decimal("0"),
    ingestion_time: datetime = datetime(2026, 12, 9, 10, 0, tzinfo=UTC),
    adjustment_status: AdjustmentStatus = AdjustmentStatus.UNVERIFIED,
    source: str = "synthetic_feed",
) -> pl.DataFrame:
    open_utc, _ = _build_fixture_calendar().session_bounds_utc(trading_date)
    rows: list[CandleRecord] = []
    for inst_id, is_idx, base_px in (
        ("NSE:EQ:SYNTH_A", False, Decimal("1329.1234")),
        ("NSE:IDX:SYNTH_50", True, Decimal("25000.5000")),
    ):
        for i in range(start_minute_offset, start_minute_offset + count):
            b_open = open_utc + timedelta(minutes=i)
            b_close = b_open + timedelta(minutes=1)
            px = base_px + price_bump + Decimal(i) * Decimal("0.1000")
            rows.append(
                CandleRecord(
                    instrument_id=inst_id,
                    timeframe=Timeframe.M1,
                    bar_open_time=b_open,
                    bar_close_time=b_close,
                    event_time=b_close,
                    availability_time=None if is_idx else b_close,
                    availability_source=(
                        AvailabilitySource.UNKNOWN if is_idx else AvailabilitySource.ESTIMATED_RULE
                    ),
                    ingestion_time=ingestion_time,
                    timestamp_provenance="synthetic_bar_open_utc",
                    open=px,
                    high=px + Decimal("1.0000"),
                    low=px - Decimal("0.5000"),
                    close=px + Decimal("0.2500"),
                    volume=None if is_idx else 1_000 + i,
                    source=source,
                    adjustment_status=adjustment_status,
                    is_complete=True,
                )
            )
    return candles_to_polars(rows)


def _make_warehouse(tmp_path: Path) -> HistoricalWarehouse:
    root = tmp_path / "warehouse"
    cfg = WarehouseConfig(warehouse_root=root, catalog_path=root / "catalog.sqlite")
    return HistoricalWarehouse(cfg)


@pytest.mark.integration
def test_warehouse_silver_publish_idempotency_version_isolation_and_queries(
    tmp_path: Path,
) -> None:
    wh = _make_warehouse(tmp_path)
    reg = _build_fixture_registry()
    cal = _build_fixture_calendar()
    ds_v1 = DatasetIdentity(
        dataset_id="nse_candles_1m",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )

    day1_df = _make_candles(trading_date=date(2026, 12, 7), count=5)
    res1 = wh.write_silver_candles(
        day1_df,
        dataset=ds_v1,
        registry=reg,
        calendar=cal,
        require_full_validation=True,
        write_idempotency_key="ingest_2026_12_07",
    )
    assert res1.outcome == WriteOutcome.PUBLISHED
    assert res1.clean_rows_written == 10
    assert len(res1.files_published) == 2  # EQUITY + INDEX hash to distinct buckets (or same)
    assert wh.verify_integrity().is_healthy

    # Repeated write with different ingestion_time and without idempotency key is IDEMPOTENT_NOOP
    day1_reingest = _make_candles(
        trading_date=date(2026, 12, 7),
        count=5,
        ingestion_time=datetime(2026, 12, 9, 12, 0, tzinfo=UTC),
    )
    res_repeat = wh.write_silver_candles(day1_reingest, dataset=ds_v1, registry=reg, calendar=cal)
    assert res_repeat.outcome == WriteOutcome.IDEMPOTENT_NOOP
    assert res_repeat.clean_rows_written == 0
    assert res_repeat.files_skipped_idempotent == len(res1.files_published)

    # Explicit idempotency key reuse with DIFFERENT data fails cleanly
    day1_modified = _make_candles(trading_date=date(2026, 12, 7), count=5, price_bump=Decimal("2"))
    with pytest.raises(WarehouseConflictError, match="Idempotency key"):
        wh.write_silver_candles(
            day1_modified,
            dataset=ds_v1,
            registry=reg,
            calendar=cal,
            write_idempotency_key="ingest_2026_12_07",
        )

    # Conflicting write WITHOUT idempotency key on overlapping logical keys is rejected
    with pytest.raises(WarehouseConflictError, match="Conflicting candles"):
        wh.write_silver_candles(day1_modified, dataset=ds_v1, registry=reg, calendar=cal)

    # Partial overlap with identical + net-new disjoint rows deduplicates seamlessly
    day1_partial = _make_candles(trading_date=date(2026, 12, 7), count=4, start_minute_offset=3)
    res_partial = wh.write_silver_candles(day1_partial, dataset=ds_v1, registry=reg, calendar=cal)
    assert res_partial.outcome == WriteOutcome.PUBLISHED
    assert res_partial.clean_rows_written == 4  # minutes 5 & 6 for both instruments

    # Revised data succeeds cleanly under a new dataset_version (v1 remains immutable!)
    ds_v2 = DatasetIdentity(
        dataset_id="nse_candles_1m",
        dataset_version="v2",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        parent_version="v1",
    )
    res_v2 = wh.write_silver_candles(day1_modified, dataset=ds_v2, registry=reg, calendar=cal)
    assert res_v2.outcome == WriteOutcome.PUBLISHED
    assert res_v2.clean_rows_written == 10

    # DuckDB query verification: fixed-point precision, UTC timestamps, null index volume, ordering
    q_eq = wh.query_candles(
        CandleQuery(
            dataset_id="nse_candles_1m",
            dataset_version="v1",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
            adjustment_status=AdjustmentStatus.UNVERIFIED,
        )
    )
    assert q_eq.candles.schema == CANDLE_POLARS_SCHEMA
    assert q_eq.metadata.row_count == 7
    assert scaled_int64_to_decimal(q_eq.candles["open"][0]) == Decimal("1329.1234")
    assert q_eq.candles["bar_open_time"].is_sorted()

    # Streaming batch retrieval respects bounds cleanly
    streamed = list(
        wh.iter_candle_batches(
            CandleQuery(
                dataset_id="nse_candles_1m",
                dataset_version="v1",
                timeframe=Timeframe.M1,
            ),
            batch_size=4,
        )
    )
    assert sum(b.height for b in streamed) == 14  # 7 EQ + 7 IDX

    # Index volume stays strictly None across Parquet + DuckDB round-trip
    q_idx = wh.query_candles(
        CandleQuery(
            dataset_id="nse_candles_1m",
            dataset_version="v1",
            instrument_ids=("NSE:IDX:SYNTH_50",),
            timeframe=Timeframe.M1,
        )
    )
    assert q_idx.candles["volume"].null_count() == 7
    assert q_idx.candles["availability_source"][0] == AvailabilitySource.UNKNOWN.value

    # Dataset version v1 stays untouched after v2 revision
    q_v2 = wh.query_candles(
        CandleQuery(
            dataset_id="nse_candles_1m",
            dataset_version="v2",
            instrument_ids=("NSE:EQ:SYNTH_A",),
            timeframe=Timeframe.M1,
        )
    )
    assert scaled_int64_to_decimal(q_v2.candles["open"][0]) == Decimal("1331.1234")


@pytest.mark.integration
def test_warehouse_quarantine_and_ambiguous_query_guards(tmp_path: Path) -> None:
    wh = _make_warehouse(tmp_path)
    reg = _build_fixture_registry()
    cal = _build_fixture_calendar()
    ds = DatasetIdentity(
        dataset_id="nse_eq_quarantine",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )

    clean_df = _make_candles(trading_date=date(2026, 12, 7), count=2)
    # Create an out-of-session candle (15:30 IST -> 10:00 UTC) mirroring FYERS post-close bar
    bad_df = clean_df.slice(0, 1).with_columns(
        pl.lit(datetime(2026, 12, 7, 10, 0, tzinfo=UTC))
        .cast(pl.Datetime("us", "UTC"))
        .alias("bar_open_time"),
        pl.lit(datetime(2026, 12, 7, 10, 1, tzinfo=UTC))
        .cast(pl.Datetime("us", "UTC"))
        .alias("bar_close_time"),
        pl.lit(datetime(2026, 12, 7, 10, 1, tzinfo=UTC))
        .cast(pl.Datetime("us", "UTC"))
        .alias("event_time"),
        pl.lit(datetime(2026, 12, 7, 10, 1, tzinfo=UTC))
        .cast(pl.Datetime("us", "UTC"))
        .alias("availability_time"),
    )
    mixed_df = pl.concat([clean_df, bad_df])

    # Default fail-closed mode rejects Silver publish while preserving quarantined rows
    with pytest.raises(MarketDataValidationError, match="Refusing Silver publication"):
        wh.write_silver_candles(mixed_df, dataset=ds, registry=reg, calendar=cal)
    assert len(wh.catalog.list_quarantine_events(dataset_id="nse_eq_quarantine")) == 1
    assert (
        wh.query_candles(
            CandleQuery(
                dataset_id="nse_eq_quarantine", dataset_version="v1", timeframe=Timeframe.M1
            )
        ).metadata.row_count
        == 0
    )

    # Opt-in quarantine_dirty_rows=True splits clean rows to Silver & dirty rows to Quarantine
    res = wh.write_silver_candles(
        mixed_df,
        dataset=ds,
        registry=reg,
        calendar=cal,
        quarantine_dirty_rows=True,
    )
    assert res.outcome == WriteOutcome.PUBLISHED
    assert res.clean_rows_written == 4
    assert res.quarantined_rows_written == 1
    assert res.quarantine_record is not None
    assert res.quarantine_record.issue_counts == {"OUTSIDE_SESSION_BOUNDS": 1}

    # Ambiguous multi-adjustment dataset check (two manifests under same dataset version)
    ds_split = DatasetIdentity(
        dataset_id="mixed_adj_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.RAW,
    )
    wh.write_silver_candles(
        _make_candles(
            trading_date=date(2026, 12, 7), count=2, adjustment_status=AdjustmentStatus.RAW
        ),
        dataset=ds_split,
        registry=reg,
        calendar=cal,
    )
    # Manually verify adjustment mismatch against DatasetIdentity is rejected
    with pytest.raises(WarehouseConflictError, match="adjustment_status"):
        wh.write_silver_candles(
            _make_candles(
                trading_date=date(2026, 12, 8),
                count=2,
                adjustment_status=AdjustmentStatus.SPLIT_ADJUSTED,
            ),
            dataset=ds_split,
            registry=reg,
            calendar=cal,
        )

    # Confirm explicit query filters & time_bound_column boundary semantics
    res_empty = wh.query_candles(
        CandleQuery(
            dataset_id="mixed_adj_ds",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            adjustment_status=AdjustmentStatus.SPLIT_ADJUSTED,
        )
    )
    assert res_empty.metadata.row_count == 0

    # Verify ambiguous manifest guard (e.g. legacy mixed-adjustment manifest) raises fail-closed
    ds_raw = wh.query_candles(
        CandleQuery(
            dataset_id="mixed_adj_ds",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            adjustment_status=AdjustmentStatus.RAW,
        )
    )
    assert ds_raw.metadata.row_count == 4

    # Simulate an ambiguous catalog state containing two committed adjustment statuses
    with wh.catalog._write_tx() as conn:
        row = conn.execute(
            "SELECT * FROM file_manifests WHERE dataset_id = 'mixed_adj_ds' LIMIT 1"
        ).fetchone()
        assert row is not None
        conn.execute(
            """
            INSERT INTO partitions (
                partition_key, dataset_id, dataset_version, layer, timeframe,
                adjustment_status, period, bucket_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "silver/mixed_adj_ds/v1/1m/SPLIT_ADJUSTED/2026-12/b00",
                "mixed_adj_ds",
                "v1",
                "silver",
                "1m",
                "SPLIT_ADJUSTED",
                "2026-12",
                0,
            ),
        )
        conn.execute(
            """
            INSERT INTO file_manifests (
                file_id, dataset_id, dataset_version, partition_key, layer,
                relative_path, staging_relative_path, timeframe, source,
                adjustment_status, candle_schema_version, row_count,
                min_bar_open_utc, max_bar_open_utc, min_bar_close_utc, max_bar_close_utc,
                file_size_bytes, sha256_checksum, content_digest, write_idempotency_key,
                validation_provenance, transformation_provenance,
                publication_state, created_at_utc, published_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "splitfile1234",
                "mixed_adj_ds",
                "v1",
                "silver/mixed_adj_ds/v1/1m/SPLIT_ADJUSTED/2026-12/b00",
                "silver",
                row["relative_path"] + ".alt",
                None,
                "1m",
                "synthetic_feed",
                "SPLIT_ADJUSTED",
                "1.0.0",
                1,
                row["min_bar_open_utc"],
                row["max_bar_open_utc"],
                row["min_bar_close_utc"],
                row["max_bar_close_utc"],
                10,
                "a" * 64,
                "b" * 64,
                None,
                "test",
                "test",
                "COMMITTED",
                row["created_at_utc"],
                row["published_at_utc"],
            ),
        )
    with pytest.raises(WarehouseQueryError, match="multiple adjustment statuses"):
        wh.query_candles(
            CandleQuery(
                dataset_id="mixed_adj_ds",
                dataset_version="v1",
                timeframe=Timeframe.M1,
            )
        )


@pytest.mark.integration
def test_warehouse_fault_injection_corruption_and_recovery(tmp_path: Path) -> None:
    wh = _make_warehouse(tmp_path)
    reg = _build_fixture_registry()
    cal = _build_fixture_calendar()
    df = _make_candles(trading_date=date(2026, 12, 7), count=3).filter(
        pl.col("instrument_id") == "NSE:EQ:SYNTH_A"
    )
    ds = DatasetIdentity(
        dataset_id="fault_test",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )

    class _InjectedCrashError(RuntimeError):
        pass

    def _crash_at(stage: str):
        def _hook(current: str) -> None:
            if current == stage:
                raise _InjectedCrashError(f"crash at {stage}")

        return _hook

    # 1. Crash after staging file write (before SQLite STAGING row)
    with pytest.raises(_InjectedCrashError):
        wh.write_silver_candles(
            df, dataset=ds, registry=reg, calendar=cal, fault_hook=_crash_at("after_staging_write")
        )
    rep1 = wh.verify_integrity()
    assert any(i.issue_type == IntegrityIssueType.ORPHAN_STAGING_FILE for i in rep1.issues)
    assert any(i.issue_type == IntegrityIssueType.INTERRUPTED_BATCH_INCOMPLETE for i in rep1.issues)
    rec1 = wh.recover_interrupted_writes()
    assert any(a.action == "MARKED_ABANDONED_STAGING" for a in rec1.actions)
    assert any(a.action == "QUARANTINED_ORPHAN_STAGING_FILE" for a in rec1.actions)
    assert wh.verify_integrity().is_healthy

    # 2. Crash after SQLite STAGING manifest (before os.replace)
    with pytest.raises(_InjectedCrashError):
        wh.write_silver_candles(
            df,
            dataset=ds,
            registry=reg,
            calendar=cal,
            fault_hook=_crash_at("after_staging_manifest"),
        )
    rep2 = wh.verify_integrity()
    assert any(i.issue_type == IntegrityIssueType.INTERRUPTED_BATCH_INCOMPLETE for i in rep2.issues)
    # Queries must refuse unrecovered STAGING state loudly rather than exposing partial data
    with pytest.raises(WarehouseCorruptionError, match="Unrecovered STAGING"):
        wh.query_candles(
            CandleQuery(dataset_id="fault_test", dataset_version="v1", timeframe=Timeframe.M1)
        )
    rec2 = wh.recover_interrupted_writes()
    assert any(a.action == "MARKED_ABANDONED_STAGING" for a in rec2.actions)
    assert wh.verify_integrity().is_healthy

    # 3. Crash after os.replace (before final SQLite COMMITTED update)
    with pytest.raises(_InjectedCrashError):
        wh.write_silver_candles(
            df, dataset=ds, registry=reg, calendar=cal, fault_hook=_crash_at("after_file_publish")
        )
    rep3 = wh.verify_integrity()
    assert any(
        i.issue_type == IntegrityIssueType.INTERRUPTED_STAGING_PUBLISHED for i in rep3.issues
    )
    # Recovery verifies SHA-256 and promotes file to COMMITTED
    rec3 = wh.recover_interrupted_writes()
    assert any(a.action == "PROMOTED_VERIFIED_STAGING_PUBLISH" for a in rec3.actions)
    assert wh.verify_integrity().is_healthy
    assert (
        wh.query_candles(
            CandleQuery(dataset_id="fault_test", dataset_version="v1", timeframe=Timeframe.M1)
        ).metadata.row_count
        == 3
    )

    # 4. Orphan published file inside silver/ is preserved non-destructively in quarantine/recovery/
    orphan_pq = wh.config.warehouse_root / "silver" / "rogue_untracked.parquet"
    df.write_parquet(orphan_pq)
    rep4 = wh.verify_integrity()
    assert any(i.issue_type == IntegrityIssueType.ORPHAN_PUBLISHED_FILE for i in rep4.issues)
    rec4 = wh.recover_interrupted_writes()
    assert any(a.action == "QUARANTINED_ORPHAN_PUBLISHED_FILE" for a in rec4.actions)
    assert not orphan_pq.exists()
    assert list((wh.config.warehouse_root / "quarantine" / "recovery").glob("orphan_pub_*.parquet"))

    # 5. Tampered checksum & missing committed file blocked by integrity-aware query AND verify
    committed = wh.catalog.list_manifests(
        dataset_id="fault_test", publication_states=(PublicationState.COMMITTED,)
    )[0]
    target_file = wh.config.warehouse_root / committed.relative_path
    original_bytes = target_file.read_bytes()
    # Replace with same-length tampered content to exercise SHA-256 checksum path directly
    tampered_bytes = b"X" * len(original_bytes)
    target_file.write_bytes(tampered_bytes)
    with pytest.raises(WarehouseCorruptionError, match="SHA-256 checksum mismatch"):
        wh.query_candles(
            CandleQuery(
                dataset_id="fault_test",
                dataset_version="v1",
                timeframe=Timeframe.M1,
                integrity_mode=IntegrityCheckMode.CHECKSUM,
            )
        )
    rep5 = wh.verify_integrity()
    assert any(i.issue_type == IntegrityIssueType.CHECKSUM_MISMATCH for i in rep5.issues)
    # After verify_integrity marks dataset CORRUPTED, even FAST_STAT queries refuse it
    with pytest.raises(WarehouseCorruptionError, match="CORRUPTED"):
        wh.query_candles(
            CandleQuery(
                dataset_id="fault_test",
                dataset_version="v1",
                timeframe=Timeframe.M1,
                integrity_mode=IntegrityCheckMode.FAST_STAT,
            )
        )
    target_file.unlink()
    rep6 = wh.verify_integrity()
    assert any(i.issue_type == IntegrityIssueType.MISSING_COMMITTED_FILE for i in rep6.issues)


@pytest.mark.integration
def test_dataset_lifecycle_sealing_config_drift_and_provenance_conflicts(tmp_path: Path) -> None:
    wh = _make_warehouse(tmp_path)
    reg = _build_fixture_registry()
    cal = _build_fixture_calendar()
    ds_v1 = DatasetIdentity(
        dataset_id="nse_sealing_test",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )

    df_day1 = _make_candles(trading_date=date(2026, 12, 7), count=3)
    res1 = wh.write_silver_candles(df_day1, dataset=ds_v1, registry=reg, calendar=cal)
    assert res1.lifecycle_state == DatasetLifecycleState.BUILDING

    # Working BUILDING dataset rejects require_sealed=True queries and reports BUILDING
    with pytest.raises(WarehouseQueryError, match="sealed snapshot required"):
        wh.query_candles(
            CandleQuery(
                dataset_id="nse_sealing_test",
                dataset_version="v1",
                timeframe=Timeframe.M1,
                require_sealed=True,
            )
        )
    q_building = wh.query_candles(
        CandleQuery(dataset_id="nse_sealing_test", dataset_version="v1", timeframe=Timeframe.M1)
    )
    assert q_building.metadata.lifecycle_state == DatasetLifecycleState.BUILDING
    assert q_building.metadata.snapshot_digest is None

    # Availability or provenance change on identical OHLCV conflicts cleanly
    df_diff_avail = df_day1.with_columns(pl.lit("altered_provenance").alias("timestamp_provenance"))
    with pytest.raises(WarehouseConflictError, match="Conflicting candles"):
        wh.write_silver_candles(df_diff_avail, dataset=ds_v1, registry=reg, calendar=cal)

    # Seal dataset -> deterministic snapshot digest & immutable enforcement
    snap = wh.seal_dataset(dataset_id="nse_sealing_test", dataset_version="v1")
    assert snap.lifecycle_state == DatasetLifecycleState.SEALED
    assert snap.snapshot_digest is not None
    assert snap.sealed_at_utc is not None
    snap_again = wh.seal_dataset(dataset_id="nse_sealing_test", dataset_version="v1")
    assert snap_again.snapshot_digest == snap.snapshot_digest

    q_sealed = wh.query_candles(
        CandleQuery(
            dataset_id="nse_sealing_test",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            require_sealed=True,
        )
    )
    assert q_sealed.metadata.lifecycle_state == DatasetLifecycleState.SEALED
    assert q_sealed.metadata.snapshot_digest == snap.snapshot_digest
    assert q_sealed.metadata.row_count == 6

    # Appending even disjoint new dates to a SEALED snapshot fails closed
    df_day2 = _make_candles(trading_date=date(2026, 12, 8), count=3)
    with pytest.raises(WarehouseConflictError, match="SEALED"):
        wh.write_silver_candles(df_day2, dataset=ds_v1, registry=reg, calendar=cal)

    # New child version does NOT auto-inherit v1 records
    ds_v2 = DatasetIdentity(
        dataset_id="nse_sealing_test",
        dataset_version="v2",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        parent_version="v1",
    )
    assert ds_v2.inherits_parent_records is False
    wh.write_silver_candles(df_day2, dataset=ds_v2, registry=reg, calendar=cal)
    q_v2 = wh.query_candles(
        CandleQuery(dataset_id="nse_sealing_test", dataset_version="v2", timeframe=Timeframe.M1)
    )
    assert q_v2.metadata.row_count == 6  # only day2 rows, zero implicit day1 inheritance

    # Bucket configuration drift inside same BUILDING dataset version fails loudly
    wh_reconfigured = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=wh.config.warehouse_root,
            catalog_path=wh.config.catalog_path,
            instrument_buckets=8,
        )
    )
    with pytest.raises(WarehouseConflictError, match="bucket configuration"):
        wh_reconfigured.write_silver_candles(df_day1, dataset=ds_v2, registry=reg, calendar=cal)
    # Querying previously sealed 16-bucket v1 through 8-bucket warehouse still succeeds cleanly
    assert (
        wh_reconfigured.query_candles(
            CandleQuery(
                dataset_id="nse_sealing_test",
                dataset_version="v1",
                timeframe=Timeframe.M1,
                require_sealed=True,
            )
        ).metadata.row_count
        == 6
    )


@pytest.mark.integration
def test_multi_partition_batch_atomicity_mid_batch_crashes(tmp_path: Path) -> None:
    wh = _make_warehouse(tmp_path)
    reg = _build_fixture_registry()
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2026, 11, 30), is_trading_day=True, session=SessionSchedule()
            ),
            TradingDayEntry(
                trading_date=date(2026, 12, 7), is_trading_day=True, session=SessionSchedule()
            ),
        ]
    )
    # Build two-month DataFrame spanning >= 2 distinct monthly partitions
    open_nov, _ = cal.session_bounds_utc(date(2026, 11, 30))
    open_dec, _ = cal.session_bounds_utc(date(2026, 12, 7))
    nov_df = _make_candles(trading_date=date(2026, 12, 7), count=2).with_columns(
        pl.col("bar_open_time") - timedelta(days=7),
        pl.col("bar_close_time") - timedelta(days=7),
        pl.col("event_time") - timedelta(days=7),
        pl.when(pl.col("availability_time").is_not_null())
        .then(pl.col("availability_time") - timedelta(days=7))
        .otherwise(None)
        .alias("availability_time"),
    )
    assert nov_df["bar_open_time"][0] == open_nov
    dec_df = _make_candles(trading_date=date(2026, 12, 7), count=2)
    assert dec_df["bar_open_time"][0] == open_dec
    multi_part_df = pl.concat([nov_df, dec_df])

    ds = DatasetIdentity(
        dataset_id="multi_part_batch",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic_feed",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )

    class _MidBatchCrashError(RuntimeError):
        pass

    def _crash_on(stage: str):
        def _hook(current: str) -> None:
            if current == stage:
                raise _MidBatchCrashError(stage)

        return _hook

    # 1. Crash between staging partition 0 and partition 1
    with pytest.raises(_MidBatchCrashError):
        wh.write_silver_candles(
            multi_part_df,
            dataset=ds,
            registry=reg,
            calendar=cal,
            fault_hook=_crash_on("after_partition_manifest:0"),
        )
    assert len(wh.catalog.list_manifests(publication_states=(PublicationState.COMMITTED,))) == 0
    rec_a = wh.recover_interrupted_writes()
    assert any(a.action == "MARKED_ABANDONED_STAGING" for a in rec_a.actions)
    assert wh.verify_integrity().is_healthy

    # 2. Crash halfway through os.replace file moves (partition 0 moved, partition 1 still staged)
    with pytest.raises(_MidBatchCrashError):
        wh.write_silver_candles(
            multi_part_df,
            dataset=ds,
            registry=reg,
            calendar=cal,
            fault_hook=_crash_on("after_partial_publish:0"),
        )
    # Zero rows committed; incomplete batch must ABANDON & move partial file out of silver/
    assert len(wh.catalog.list_manifests(publication_states=(PublicationState.COMMITTED,))) == 0
    rec_b = wh.recover_interrupted_writes()
    assert any(a.action == "MARKED_ABANDONED_STAGING" for a in rec_b.actions)
    assert len(wh.catalog.list_manifests(publication_states=(PublicationState.COMMITTED,))) == 0
    assert wh.verify_integrity().is_healthy

    # 3. Crash after ALL partitions moved before final SQLite batch commit -> promotes atomically!
    with pytest.raises(_MidBatchCrashError):
        wh.write_silver_candles(
            multi_part_df,
            dataset=ds,
            registry=reg,
            calendar=cal,
            fault_hook=_crash_on("after_file_publish"),
        )
    rec_c = wh.recover_interrupted_writes()
    assert all(a.action == "PROMOTED_VERIFIED_STAGING_PUBLISH" for a in rec_c.actions)
    assert wh.verify_integrity().is_healthy
    assert (
        wh.query_candles(
            CandleQuery(dataset_id="multi_part_batch", dataset_version="v1", timeframe=Timeframe.M1)
        ).metadata.row_count
        == multi_part_df.height
    )
