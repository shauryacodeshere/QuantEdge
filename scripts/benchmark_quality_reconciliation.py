"""Bounded-memory ~1M-row reconciliation & quality benchmark for QuantEdge (Phase 1C.4)."""

from __future__ import annotations

import platform
import resource
import sys
import tempfile
import time as pytime
import tracemalloc
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl

from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    IST,
    AdjustmentStatus,
    CalendarDayStatus,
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
    SessionType,
    SettlementType,
    Timeframe,
    TradingDayEntry,
)
from quantedge.quality import QualityReportStore, reconcile_dataset_coverage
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


def _peak_rss_mib() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / (1024.0 * 1024.0) if sys.platform == "darwin" else raw / 1024.0


def _build_synthetic_fixture(
    num_symbols: int = 50, num_regular_days: int = 52
) -> tuple[
    InstrumentRegistry,
    ExchangeCalendar,
    tuple[str, ...],
    date,
    date,
    pl.DataFrame,
]:
    """Generate ~1M 1m rows with holidays, shortened day, missing bars, dupes & conflicts."""
    ingested_utc = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    start_d = date(2025, 1, 2)
    cal_entries: list[TradingDayEntry] = []
    regular_dates: list[date] = []
    cur = start_d
    # Leave 1 unverified calendar date at index 3, 1 holiday at index 7, 1 shortened day at index 11
    day_idx = 0
    unverified_gap_date: date | None = None
    shortened_date: date | None = None
    while len(regular_dates) < num_regular_days:
        if cur.weekday() >= 5:
            cal_entries.append(
                TradingDayEntry(
                    trading_date=cur,
                    is_trading_day=False,
                    day_status=CalendarDayStatus.KNOWN_CLOSED_WEEKEND,
                    note="Weekend",
                )
            )
        elif day_idx == 6 and unverified_gap_date is None:
            unverified_gap_date = cur
        elif day_idx == 7:
            cal_entries.append(
                TradingDayEntry(
                    trading_date=cur,
                    is_trading_day=False,
                    day_status=CalendarDayStatus.KNOWN_CLOSED_HOLIDAY,
                    note="Synthetic holiday",
                )
            )
        elif day_idx == 11 and shortened_date is None:
            shortened_date = cur
            cal_entries.append(
                TradingDayEntry(
                    trading_date=cur,
                    is_trading_day=True,
                    session=SessionSchedule(
                        session_name="SYNTH_SHORTENED",
                        local_open=time(9, 15),
                        local_close=time(10, 15),
                        session_type=SessionType.SPECIAL,
                    ),
                )
            )
            regular_dates.append(cur)
        else:
            cal_entries.append(
                TradingDayEntry(trading_date=cur, is_trading_day=True, session=SessionSchedule())
            )
            regular_dates.append(cur)
        day_idx += 1
        cur += timedelta(days=1)

    end_d = regular_dates[-1]
    calendar = ExchangeCalendar.from_entries(cal_entries)

    instruments: list[Instrument] = []
    inst_ids: list[str] = []
    susp_date = regular_dates[20]
    for s_idx in range(num_symbols):
        inst_id = f"NSE:EQ:SYNTH{s_idx:03d}"
        inst_ids.append(inst_id)
        events: tuple[InstrumentLifecycleEvent, ...] = ()
        if s_idx == 0:
            events = (
                InstrumentLifecycleEvent(
                    event_id="EV-SYNTH-SUSP",
                    instrument_id=inst_id,
                    event_type=InstrumentLifecycleEventType.TEMPORARY_SUSPENSION,
                    effective_date=susp_date,
                    end_date=susp_date,
                    ingestion_time_utc=ingested_utc,
                ),
            )
        instruments.append(
            Instrument(
                schema_version="1.1.0",
                instrument_id=inst_id,
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol=f"SYNTH{s_idx:03d}",
                settlement_type=SettlementType.PHYSICAL,
                listing_date=date(2020, 1, 1),
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": f"NSE:SYNTH{s_idx:03d}-EQ"},
                    ),
                ),
                lifecycle_events=events,
            )
        )
    registry = InstrumentRegistry.from_instruments(instruments)

    # Build ~1M synthetic 1m rows vectorized across regular + shortened sessions.
    session_opens: list[datetime] = []
    for d in regular_dates:
        entry = calendar.get_entry(d)
        if entry.session is None:
            continue
        op_utc, cl_utc = entry.session.bounds_utc(d)
        mins = int((cl_utc - op_utc).total_seconds() // 60)
        for m in range(mins):
            session_opens.append(op_utc + timedelta(minutes=m))

    # Drop last 20 bars deliberately from symbol 1 on day 0 as missing interval;
    # keep all regular bars elsewhere cleanly (~50 * ~19,185 = ~959k + post-close/invalid extras).
    n_ts = len(session_opens)
    open_arr = np.tile(
        np.array([ts.replace(tzinfo=None) for ts in session_opens], dtype="datetime64[us]"),
        num_symbols,
    )
    close_arr = open_arr + np.timedelta64(1, "m")
    inst_arr = np.repeat(np.array(inst_ids), n_ts)
    total_n = len(inst_arr)

    rng = np.random.default_rng(42)
    base_px = rng.integers(1_000_000, 25_000_000, size=total_n, dtype=np.int64)
    df = pl.DataFrame(
        {
            "instrument_id": pl.Series(inst_arr, dtype=pl.String),
            "timeframe": pl.Series(["1m"] * total_n, dtype=pl.String),
            "bar_open_time": pl.Series(open_arr).cast(pl.Datetime("us", "UTC")),
            "bar_close_time": pl.Series(close_arr).cast(pl.Datetime("us", "UTC")),
            "event_time": pl.Series(close_arr).cast(pl.Datetime("us", "UTC")),
            "availability_time": pl.Series(close_arr).cast(pl.Datetime("us", "UTC")),
            "availability_source": pl.Series(["ESTIMATED_RULE"] * total_n, dtype=pl.String),
            "ingestion_time": pl.Series([ingested_utc] * total_n, dtype=pl.Datetime("us", "UTC")),
            "timestamp_provenance": pl.Series(["bench:1m"] * total_n, dtype=pl.String),
            "open": pl.Series(base_px, dtype=pl.Int64),
            "high": pl.Series(base_px + 20_000, dtype=pl.Int64),
            "low": pl.Series(base_px - 20_000, dtype=pl.Int64),
            "close": pl.Series(base_px + 5_000, dtype=pl.Int64),
            "volume": pl.Series(
                rng.integers(100, 50_000, size=total_n, dtype=np.int64), dtype=pl.Int64
            ),
            "source": pl.Series(["synthetic_bench"] * total_n, dtype=pl.String),
            "adjustment_status": pl.Series(
                [AdjustmentStatus.UNVERIFIED.value] * total_n, dtype=pl.String
            ),
            "is_complete": pl.Series([True] * total_n, dtype=pl.Boolean),
            "schema_version": pl.Series([CANDLE_SCHEMA_VERSION] * total_n, dtype=pl.String),
            "quality_flags": pl.Series([[] for _ in range(total_n)], dtype=pl.List(pl.String())),
        },
        schema=CANDLE_POLARS_SCHEMA,
    )

    # Deliberately introduce anomalies cleanly:
    # 1. Drop first 50 bars of SYNTH001 on day 0 -> missing intervals
    drop_cutoff = datetime.combine(start_d, time(10, 5), tzinfo=IST).astimezone(UTC)
    df = df.filter(
        ~((pl.col("instrument_id") == "NSE:EQ:SYNTH001") & (pl.col("bar_open_time") < drop_cutoff))
    )

    # 2. Inject duplicate, invalid OHLCV (high < low), and suspended-day bar into quarantine stream
    extra_rows = df.head(3).with_columns(
        pl.when(pl.int_range(0, 3) == 1)
        .then(pl.col("low") - 100_000)
        .otherwise(pl.col("high"))
        .alias("high")
    )
    # Also inject 1 post-close row inside regular day (flagged POST_CLOSE_SESSION)
    post_row = df.head(1).with_columns(
        pl.lit(datetime.combine(start_d, time(15, 30), tzinfo=IST).astimezone(UTC)).alias(
            "bar_open_time"
        ),
        pl.lit(datetime.combine(start_d, time(15, 31), tzinfo=IST).astimezone(UTC)).alias(
            "bar_close_time"
        ),
        pl.lit(datetime.combine(start_d, time(15, 31), tzinfo=IST).astimezone(UTC)).alias(
            "event_time"
        ),
        pl.lit(datetime.combine(start_d, time(15, 31), tzinfo=IST).astimezone(UTC)).alias(
            "availability_time"
        ),
        pl.lit(["POST_CLOSE_SESSION"]).alias("quality_flags"),
    )
    full_df = pl.concat([df, extra_rows, post_row])
    return registry, calendar, tuple(inst_ids), start_d, end_d, full_df


def run_benchmark() -> None:
    registry, calendar, inst_ids, start_d, end_d, raw_df = _build_synthetic_fixture(
        num_symbols=52, num_regular_days=52
    )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cfg = WarehouseConfig(
            warehouse_root=root / "wh", catalog_path=root / "wh" / "catalog.sqlite"
        )
        wh = HistoricalWarehouse(cfg)
        repo = ReferenceDataRepository(root / "wh" / "reference_data.sqlite")
        repo.import_bundle(build_synthetic_reference_fixture_bundle())
        ref_snap = repo.create_snapshot()

        t_write0 = pytime.perf_counter()
        wh.write_silver_candles(
            raw_df,
            dataset=DatasetIdentity(
                dataset_id="bench_1c4",
                dataset_version="v1",
                layer=WarehouseLayer.SILVER,
                source="synthetic_bench",
                adjustment_status=AdjustmentStatus.UNVERIFIED,
            ),
            registry=registry,
            calendar=calendar,
            quarantine_dirty_rows=True,
        )
        t_write1 = pytime.perf_counter()

        # Free writer input frame before measuring reconciliation memory
        total_input_rows = raw_df.height
        del raw_df

        tracemalloc.start()
        t_rec0 = pytime.perf_counter()
        report = reconcile_dataset_coverage(
            warehouse=wh,
            registry=registry,
            calendar=calendar,
            dataset_id="bench_1c4",
            dataset_version="v1",
            instrument_ids=inst_ids,
            timeframe=Timeframe.M1,
            start_date=start_d,
            end_date=end_d,
            as_of_utc=datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
            reference_snapshot=ref_snap,
            governance_policies=repo.load_governance_policies(),
            integrity_mode=IntegrityCheckMode.FAST_STAT,
            contains_synthetic_data=True,
        )
        t_rec1 = pytime.perf_counter()
        _, peak_rec_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        rep_store = QualityReportStore(cfg.warehouse_root)
        rev = rep_store.save_report(report)
        rep_path = cfg.warehouse_root / rev.relative_path

        print("=== Phase 1C.4 ~1M-Row Reconciliation Benchmark ===")
        print(f"Hardware: {platform.machine()} / {platform.platform()}")
        print(f"Input rows (incl. anomalies): {total_input_rows:,}")
        print(f"Silver publish + quarantine time: {t_write1 - t_write0:.4f}s")
        print(f"DuckDB bounded reconciliation runtime: {t_rec1 - t_rec0:.4f}s")
        print(f"Peak Python heap during reconciliation: {peak_rec_bytes / (1024 * 1024):.2f} MiB")
        print(f"Peak process RSS (OS maxrss): {_peak_rss_mib():.2f} MiB")
        print(f"Persisted report JSON size: {rep_path.stat().st_size / 1024:.2f} KiB")
        print(
            f"Metrics summary: valid={report.dataset_metrics.valid_observed_candles:,}, "
            f"expected={report.dataset_metrics.expected_candles}, "
            f"verified_expected={report.dataset_metrics.verified_expected_candles:,}, "
            f"missing={report.dataset_metrics.missing_intervals}, "
            f"duplicates={report.dataset_metrics.duplicate_records}, "
            f"invalid_ohlcv={report.dataset_metrics.invalid_ohlcv_records}, "
            f"oos={report.dataset_metrics.out_of_session_records}, "
            f"quarantined={report.dataset_metrics.quarantined_records}, "
            f"rejected={report.dataset_metrics.rejected_records}"
        )


if __name__ == "__main__":
    run_benchmark()
