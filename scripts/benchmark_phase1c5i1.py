"""Bounded synthetic independent sample reconciliation benchmark."""

import csv
import hashlib
import json
import resource
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from quantedge.market_data import SessionSchedule, TradingDayEntry
from quantedge.quality.historical_reconciliation import (
    ComparisonSource,
    ReconciliationSpec,
    reconcile,
)
from quantedge.quality.provider_samples import SampleSpec, inspect_sample
from quantedge.reference_data import SourceProvenance

START = date(2025, 1, 6)
KNOWN = datetime(2025, 1, 1, tzinfo=UTC)
RECORDED = datetime(2025, 2, 1, tzinfo=UTC)
SESSION_COUNT = 5
INSTRUMENT_COUNT = 8


def run(root: Path) -> dict[str, object]:
    days = [START + timedelta(days=offset) for offset in range(SESSION_COUNT)]
    calendar = tuple(
        TradingDayEntry(
            trading_date=day,
            is_trading_day=True,
            session=SessionSchedule(),
            availability_time_utc=KNOWN,
            availability_source="OBSERVED",
            source_document="synthetic:calendar",
        )
        for day in days
    )
    instruments = [
        {"source": f"SYN{index}", "instrument_id": f"NSE:EQ:SYN{index}"}
        for index in range(INSTRUMENT_COUNT)
    ]

    samples = []
    sources = []
    started = perf_counter()
    for side in ("left", "right"):
        path = root / f"{side}.csv"
        with path.open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(("symbol", "timestamp", "open", "high", "low", "close", "volume"))
            for day in days:
                start = datetime.combine(day, time(9, 15))
                for minute in range(375):
                    stamp = (start + timedelta(minutes=minute)).isoformat()
                    for instrument in instruments:
                        high = 103 if side == "right" and minute == 100 else 102
                        writer.writerow((instrument["source"], stamp, 100, high, 98, 101, 1000))

        spec = SampleSpec.model_validate(
            {
                "provider": side,
                "provenance": f"synthetic independent input {side}",
                "inspection_authorized": True,
                "recorded_at": RECORDED,
                "format": "csv",
                "columns": {
                    "instrument": "symbol",
                    "timestamp": "timestamp",
                    "open": "open",
                    "high": "high",
                    "low": "low",
                    "close": "close",
                    "volume": "volume",
                },
                "instruments": instruments,
                "timezone": "Asia/Kolkata",
                "timestamp_format": "iso8601",
                "timestamp_semantics": "bar_open",
                "timeframe": "1m",
                "price_unit": "raw_inr",
                "volume_unit": "shares",
                "volume_basis": "observed_shares",
                "adjustment": "RAW",
                "price_basis": "synthetic_raw_inr",
                "completeness": "declared_complete",
                "start_date": days[0],
                "end_date": days[-1],
                "max_rows": 20_000,
                "calendar": calendar,
            }
        )
        samples.append(inspect_sample(path, spec))
        sources.append(
            ComparisonSource(
                upstream_origin=f"synthetic_{side}",
                content_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                provenance=SourceProvenance(
                    source_id=side,
                    source_name=side,
                    is_synthetic=True,
                    source_document=f"synthetic:{side}",
                ),
            )
        )

    inspected = perf_counter()
    config = ReconciliationSpec(
        recorded_at=RECORDED, left=sources[0], right=sources[1], calendar=calendar
    )
    report = reconcile(samples[0], samples[1], config)
    encoded = json.dumps(report, default=str, sort_keys=True, separators=(",", ":")).encode()
    finished = perf_counter()
    if report != reconcile(samples[0], samples[1], config):
        raise RuntimeError("Reconciliation report was not deterministic.")
    count = sum(len(sample.candles) for sample in samples)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "instruments": INSTRUMENT_COUNT,
        "sessions": SESSION_COUNT,
        "total_source_candles": count,
        "matched_minute_intervals": count // 2,
        "matched_daily_intervals": INSTRUMENT_COUNT * SESSION_COUNT,
        "fixture_and_inspection_seconds": inspected - started,
        "reconciliation_and_serialization_seconds": finished - inspected,
        "end_to_end_seconds": finished - started,
        "reconciliation_source_candles_per_second": count / (finished - inspected),
        "peak_process_rss_mib": (rss if sys.platform == "darwin" else rss * 1024) / 1024**2,
        "peak_rss_includes_repeat": True,
        "report_bytes": len(encoded),
        "report_sha256": hashlib.sha256(encoded).hexdigest(),
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="quantedge-reconciliation-benchmark-") as directory:
        print(json.dumps(run(Path(directory)), indent=2))
