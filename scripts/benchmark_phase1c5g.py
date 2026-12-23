"""Bounded synthetic Global Datafeeds pair benchmark, with no warehouse access."""

import csv
import json
import resource
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from quantedge.market_data import (
    Exchange,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    TradingDayEntry,
)
from quantedge.market_data.global_datafeeds import PROVIDER, GlobalDatafeedsSampleSpec
from quantedge.quality.global_datafeeds_samples import (
    compare_global_datafeeds,
    inspect_global_datafeeds,
)

START = date(2017, 9, 6)
COUNT = 100
SESSIONS = 3
MINUTES = 375


def run(root: Path) -> dict[str, object]:
    known = datetime(2017, 9, 5, tzinfo=UTC)
    names = tuple(f"SYNTH{n:03d}" for n in range(COUNT))
    days = tuple(START + timedelta(days=offset) for offset in range(SESSIONS))
    registry = InstrumentRegistry.from_instruments(
        Instrument(
            instrument_id=f"NSE:EQ:{name}",
            instrument_type=InstrumentType.EQUITY,
            exchange=Exchange.NSE,
            segment=MarketSegment.CM,
            symbol=name,
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=START,
                    lot_size=1,
                    tick_size="0.05",
                    is_tradable=True,
                    provider_symbols={PROVIDER: name},
                ),
            ),
        )
        for name in names
    )
    common = {
        "inspection_authorized": True,
        "provenance": "generated paired benchmark",
        "adjustment_evidence": "synthetic four then two factor",
        "timezone": "Asia/Kolkata",
        "date_format": "%d-%m-%Y",
        "timestamp_semantics": "last_second",
        "volume_basis": "shares",
        "session_policy": "verified_regular",
        "calendar": tuple(
            TradingDayEntry(
                trading_date=day,
                is_trading_day=True,
                session=SessionSchedule(),
                source_id="synthetic_gdf_benchmark",
                source_document="synthetic://gdf",
                availability_time_utc=known,
                availability_source="OBSERVED",
            )
            for day in days
        ),
        "start_date": days[0],
        "end_date": days[-1],
        "recorded_at": datetime(2017, 9, 15, tzinfo=UTC),
        "completeness": "declared_complete",
    }
    specs = tuple(
        GlobalDatafeedsSampleSpec.model_validate(common | {"price_basis": basis})
        for basis in ("vendor_unadjusted", "vendor_adjusted")
    )
    raw_path, adj_path = root / "unadjusted.csv", root / "adjusted.csv"
    with raw_path.open("w", newline="") as raw, adj_path.open("w", newline="") as adj:
        raw_writer, adj_writer = csv.writer(raw), csv.writer(adj)
        columns = (
            "Ticker",
            "Date",
            "Time",
            "Open",
            "High",
            "Low",
            "Close",
            "Volume",
            "Open Interest",
        )
        raw_writer.writerow(columns)
        adj_writer.writerow(columns)
        for day in days:
            start = datetime.combine(day, time(9, 15, 59))
            factor = 4 if day == days[0] else 2
            for minute in range(MINUTES):
                stamp = (start + timedelta(minutes=minute)).strftime("%H:%M:%S")
                for number, symbol in enumerate(names):
                    value = 100 + number + minute % 10
                    prices = (value, value + 4, value - 2, value + 1)
                    base = (symbol, day.strftime("%d-%m-%Y"), stamp)
                    volume = number + minute + 100
                    raw_writer.writerow((*base, *(p * factor for p in prices), volume, 0))
                    adj_writer.writerow((*base, *prices, volume, 0))
    started = perf_counter()
    with (
        inspect_global_datafeeds(raw_path, specs[0], registry) as raw_sample,
        inspect_global_datafeeds(adj_path, specs[1], registry) as adj_sample,
    ):
        ingested = perf_counter()
        result = compare_global_datafeeds(raw_sample, adj_sample)
        compared = perf_counter()
    rows = COUNT * SESSIONS * MINUTES
    counts = result["counts"]
    if (
        counts["matched"] != rows
        or counts["volume_unchanged"] != rows
        or counts["factor_changes"] != COUNT
        or counts["inconsistent_ratios"] != 0
        or raw_sample.report["coverage"]["missing_regular_minutes"] != 0
        or adj_sample.report["coverage"]["missing_regular_minutes"] != 0
    ):
        raise ValueError("Synthetic paired benchmark evidence did not reconcile.")
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "benchmark_schema": "1C.5G.1",
        "rows_per_side": rows,
        "instruments": COUNT,
        "sessions": SESSIONS,
        "source_bytes": raw_path.stat().st_size + adj_path.stat().st_size,
        "normalization_seconds": ingested - started,
        "comparison_seconds": compared - ingested,
        "total_seconds": compared - started,
        "source_rows_per_second": 2 * rows / (compared - started),
        "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
        "comparison": result,
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="qe-phase1c5g-benchmark-") as temporary:
        print(json.dumps(run(Path(temporary)), indent=2, sort_keys=True, default=str))
