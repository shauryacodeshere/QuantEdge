"""Bounded synthetic benchmark for one decision-scoped split and bonus view."""

import json
import resource
import sys
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from quantedge.market_data import AdjustmentStatus, AvailabilitySource, CandleRecord, Timeframe
from quantedge.reference_data import (
    ActionRevisionEvidence,
    AdjustmentCoverage,
    CorporateActionLedger,
    CorporateActionRecord,
    CorporateActionType,
    RawObservationEvidence,
    SourceProvenance,
    VerificationStatus,
    VerifiedAdjustmentSource,
    build_adjustment_view,
    corporate_action_revision_sha256,
    load_adjustment_manifest,
    write_adjustment_manifest,
)

START = date(2025, 1, 6)
SESSIONS = 100
MINUTES_PER_SESSION = 375
INSTRUMENT_ID = "NSE:EQ:SYNTH_ADJUSTMENT"


def run(root: Path) -> dict[str, object]:
    started = perf_counter()
    sessions = [
        day
        for offset in range(SESSIONS * 2)
        if (day := START + timedelta(days=offset)).weekday() < 5
    ][:SESSIONS]
    cutoff = datetime.combine(sessions[-1], time(11), tzinfo=UTC)

    def verified_source(source_id: str, checksum_digit: str) -> VerifiedAdjustmentSource:
        return VerifiedAdjustmentSource(
            provenance=SourceProvenance(
                source_id=source_id,
                source_name="Synthetic adjustment benchmark",
                source_document=f"synthetic:{source_id}",
                source_checksum_sha256=checksum_digit * 64,
                is_synthetic=True,
            ),
            verified_at_utc=cutoff,
            verification=VerificationStatus.VERIFIED,
        )

    actions = []
    proofs = []
    for index, day in enumerate((sessions[30], sessions[70]), start=1):
        known = datetime.combine(day - timedelta(days=1), time(10), tzinfo=UTC)
        action = CorporateActionRecord(
            action_id=f"bonus-{index}",
            instrument_id=INSTRUMENT_ID,
            action_type=CorporateActionType.BONUS,
            ex_date=day,
            effective_date=day,
            availability_time_utc=known,
            availability_source=AvailabilitySource.OBSERVED,
            ingestion_time_utc=known,
            source_id="synthetic_actions",
            source_document=f"synthetic:bonus:{index}",
            ratio_numerator=1,
            ratio_denominator=1,
        )
        actions.append(action)
        proofs.append(
            ActionRevisionEvidence(
                action_id=action.action_id,
                revision=action.revision,
                record_sha256=corporate_action_revision_sha256(action),
                published_at_utc=known,
                verification=VerificationStatus.VERIFIED,
            )
        )
    coverage = AdjustmentCoverage(
        instrument_id=INSTRUMENT_ID,
        covered_from_date=START,
        covered_to_date=sessions[-1],
        source=verified_source("synthetic_actions", "a"),
        revisions=tuple(proofs),
    )
    raw_evidence = RawObservationEvidence(
        source=verified_source("synthetic_raw", "b"),
        adjustment_status=AdjustmentStatus.RAW,
    )
    ledger = CorporateActionLedger(actions)

    raw = []
    for index, day in enumerate(sessions):
        session_open = datetime.combine(day, time(3, 45), tzinfo=UTC)
        factor = 4 if index < 30 else 2 if index < 70 else 1
        for minute in range(MINUTES_PER_SESSION):
            opened = session_open + timedelta(minutes=minute)
            closed = opened + timedelta(minutes=1)
            price = Decimal((250 + minute % 10) * factor)
            raw.append(
                CandleRecord(
                    instrument_id=INSTRUMENT_ID,
                    timeframe=Timeframe.M1,
                    bar_open_time=opened,
                    bar_close_time=closed,
                    event_time=closed,
                    availability_time=closed,
                    availability_source=AvailabilitySource.OBSERVED,
                    ingestion_time=closed,
                    timestamp_provenance="synthetic:observed-minute-close",
                    open=price,
                    high=price + factor,
                    low=price - factor,
                    close=price,
                    volume=100 + minute,
                    source="synthetic_raw",
                )
            )
    transform_start = perf_counter()
    view = build_adjustment_view(
        raw, ledger=ledger, raw_evidence=raw_evidence, coverage=coverage, decision_at_utc=cutoff
    )
    finished = perf_counter()
    path = write_adjustment_manifest(view.manifest, root)
    if load_adjustment_manifest(path) != view.manifest:
        raise RuntimeError("Synthetic manifest did not round-trip.")
    if (
        view.candles[0].ohlc[3] != 250
        or view.candles[-MINUTES_PER_SESSION].ohlc[3] != 250
        or view.candles[0].adjusted_volume != 400
    ):
        raise RuntimeError("Synthetic benchmark values did not match the expected adjustments.")
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_bytes = rss if sys.platform == "darwin" else rss * 1024
    elapsed = finished - transform_start
    return {
        "candles": len(raw),
        "sessions": len(sessions),
        "instruments": 1,
        "corporate_actions": len(actions),
        "fixture_seconds": transform_start - started,
        "adjustment_and_fingerprinting_seconds": elapsed,
        "end_to_end_seconds": perf_counter() - started,
        "candles_per_second": len(raw) / elapsed,
        "peak_process_rss_mib": rss_bytes / (1024**2),
        "manifest_bytes": path.stat().st_size,
        "manifest_fingerprint_sha256": view.manifest.fingerprint_sha256,
    }


if __name__ == "__main__":
    with TemporaryDirectory(prefix="quantedge-adjustment-benchmark-") as directory:
        print(json.dumps(run(Path(directory)), indent=2))
