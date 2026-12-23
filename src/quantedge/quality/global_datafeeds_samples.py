"""Bounded local normalization planning and paired Global Datafeeds evidence."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from fractions import Fraction
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from quantedge.market_data import (
    IST,
    CandleRecord,
    Exchange,
    InstrumentRegistry,
    InstrumentType,
    SessionClassification,
    SessionType,
    candles_to_polars,
    validate_candles,
)
from quantedge.market_data.candles import decimal_to_scaled_int64, scaled_int64_to_decimal
from quantedge.market_data.exceptions import InstrumentNotFoundError
from quantedge.market_data.global_datafeeds import (
    PROVIDER,
    GlobalDatafeedsSampleSpec,
    iter_local_sample,
    normalized_candle,
    open_fingerprinted_source,
)
from quantedge.quality.provider_samples import observed_calendar

BATCH_ROWS = 4096
EXAMPLE_LIMIT = 12
REGULAR = SessionClassification.REGULAR_SESSION.value
CREATE = """
CREATE TABLE candles (
    instrument TEXT NOT NULL, opened TEXT NOT NULL, day TEXT NOT NULL, session TEXT NOT NULL,
    o INTEGER, h INTEGER, l INTEGER, c INTEGER, volume INTEGER,
    repeats INTEGER NOT NULL DEFAULT 0, conflict INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (instrument, opened)
) WITHOUT ROWID
"""
UPSERT = """
INSERT INTO candles (instrument, opened, day, session, o, h, l, c, volume)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(instrument, opened) DO UPDATE SET
    repeats = candles.repeats + 1,
    conflict = candles.conflict OR candles.o IS NOT excluded.o
        OR candles.h IS NOT excluded.h OR candles.l IS NOT excluded.l
        OR candles.c IS NOT excluded.c OR candles.volume IS NOT excluded.volume
        OR candles.session IS NOT excluded.session
"""
UNIQUE = """
SELECT instrument, opened, day, session, o, h, l, c, volume
FROM candles WHERE repeats = 0 AND o IS NOT NULL ORDER BY instrument, opened
"""


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


@dataclass(frozen=True, slots=True)
class LocalNormalization:
    """Read-only candidate stream valid inside the temporary inspection context."""

    spec: GlobalDatafeedsSampleSpec
    report: dict[str, object]
    _db: sqlite3.Connection

    def candle_batches(self) -> Iterator[tuple[CandleRecord, ...]]:
        """Yield bounded canonical batches after whole-source duplicate exclusion."""
        for batch in _iter_rows(self._db):
            yield _records(batch, self.spec)


def _iter_rows(db: sqlite3.Connection) -> Iterator[list[tuple[Any, ...]]]:
    cursor = db.execute(UNIQUE)
    while batch := cursor.fetchmany(BATCH_ROWS):
        yield batch


def _records(
    rows: list[tuple[Any, ...]], spec: GlobalDatafeedsSampleSpec
) -> tuple[CandleRecord, ...]:
    return tuple(
        normalized_candle(
            instrument,
            datetime.fromisoformat(opened),
            (
                scaled_int64_to_decimal(open_scaled),
                scaled_int64_to_decimal(high_scaled),
                scaled_int64_to_decimal(low_scaled),
                scaled_int64_to_decimal(close_scaled),
            ),
            volume,
            spec,
            session,
        )
        for (
            instrument,
            opened,
            _,
            session,
            open_scaled,
            high_scaled,
            low_scaled,
            close_scaled,
            volume,
        ) in rows
    )


def _coverage(
    db: sqlite3.Connection,
    spec: GlobalDatafeedsSampleSpec,
    registry: InstrumentRegistry,
) -> dict[str, int | None]:
    if spec.session_policy == "unclassified":
        return {"expected_regular_minutes": None, "missing_regular_minutes": None}
    calendar = observed_calendar(spec.calendar, spec.recorded_at)
    active = [
        instrument
        for instrument in registry.list_instruments(instrument_type=InstrumentType.EQUITY)
        if instrument.exchange == Exchange.NSE
    ]
    expected = verified = unresolved = 0
    matched = db.execute(
        """SELECT day, instrument, COUNT(*) FROM candles
           WHERE repeats = 0 AND o IS NOT NULL AND session = ? GROUP BY day, instrument
           ORDER BY day, instrument""",
        [REGULAR],
    )
    next_row = next(matched, None)
    for offset in range((spec.end_date - spec.start_date).days + 1):
        day = spec.start_date + timedelta(days=offset)
        day_key = day.isoformat()
        status = calendar.describe_date(day)
        if not status.is_verified:
            unresolved += 1
            continue
        entry = status.entry
        if (
            entry is None
            or entry.session is None
            or entry.session.session_type != SessionType.REGULAR
        ):
            continue
        minutes = sum(
            max(0, int((min(hi, spec.recorded_at) - lo) // timedelta(minutes=1)))
            for lo, hi in entry.session.segment_bounds_utc(day)
        )
        if not minutes:
            continue
        names = set()
        for instrument in active:
            if not instrument.is_tradable_on(day):
                continue
            try:
                mapping = instrument.specification_on(day).provider_symbols.get(PROVIDER)
            except InstrumentNotFoundError:
                continue
            if mapping:
                names.add(instrument.instrument_id)
        expected += len(names) * minutes
        while next_row is not None and next_row[0] < day_key:
            next_row = next(matched, None)
        while next_row is not None and next_row[0] == day_key:
            if next_row[1] in names:
                verified += next_row[2]
            next_row = next(matched, None)
    return {
        "expected_regular_minutes": expected,
        "observed_expected_regular_minutes": verified,
        "missing_regular_minutes": expected - verified,
        "unverified_calendar_dates": unresolved,
    }


@contextmanager
def inspect_global_datafeeds(
    path: Path,
    spec: GlobalDatafeedsSampleSpec,
    registry: InstrumentRegistry,
) -> Iterator[LocalNormalization]:
    """Produce offline evidence and a candidate stream without touching the warehouse."""
    spec = GlobalDatafeedsSampleSpec.model_validate(spec.model_dump())
    calendar = observed_calendar(spec.calendar, spec.recorded_at)
    with (
        TemporaryDirectory(prefix="qe-gdf-sample-") as temporary,
        closing(sqlite3.connect(Path(temporary) / "candidate.sqlite")) as db,
    ):
        db.execute("PRAGMA temp_store = FILE")
        db.execute("PRAGMA cache_size = -16384")
        # Disposable scratch evidence, rebuilt on any failure.
        db.execute("PRAGMA journal_mode = OFF")
        db.execute("PRAGMA synchronous = OFF")
        db.execute(CREATE)
        defects: Counter[str] = Counter()
        rows = 0
        with open_fingerprinted_source(path) as (handle, source):
            pending = []
            for parsed in iter_local_sample(handle, path.suffix, spec, registry, calendar):
                rows += 1
                if parsed.issue:
                    defects[parsed.issue] += 1
                if parsed.key is None:
                    continue
                instrument, opened = parsed.key
                candle = parsed.candle
                values = (
                    (None, None, None, None, None)
                    if candle is None
                    else (
                        decimal_to_scaled_int64(candle.open),
                        decimal_to_scaled_int64(candle.high),
                        decimal_to_scaled_int64(candle.low),
                        decimal_to_scaled_int64(candle.close),
                        candle.volume,
                    )
                )
                pending.append(
                    (
                        instrument,
                        opened.isoformat(),
                        opened.astimezone(IST).date().isoformat(),
                        parsed.session,
                        *values,
                    )
                )
                if len(pending) == BATCH_ROWS:
                    db.executemany(UPSERT, pending)
                    pending.clear()
            db.executemany(UPSERT, pending)
            db.commit()
        if not rows:
            raise ValueError("Sample contains no data rows.")
        repeats, duplicates, conflicts = db.execute(
            "SELECT COALESCE(SUM(repeats),0), COUNT(*) FILTER (WHERE repeats > 0), "
            "COALESCE(SUM(conflict),0) FROM candles"
        ).fetchone()
        defects.update(
            {
                "duplicate_rows": repeats,
                "duplicate_keys": duplicates,
                "conflicting_keys": conflicts,
            }
        )

        declared = spec.model_dump(mode="json", exclude={"calendar"})
        calendar_digest = hashlib.sha256(
            _canonical(
                sorted(
                    (entry.model_dump(mode="json") for entry in spec.calendar),
                    key=lambda row: (row["trading_date"], row["revision"]),
                )
            )
        ).hexdigest()
        registry_digest = hashlib.sha256(registry.to_canonical_json().encode()).hexdigest()
        setup = {
            "methodology": "gdf-minute-normalization-1",
            "spec": declared,
            "calendar_sha256": calendar_digest,
            "registry_sha256": registry_digest,
        }
        logical = hashlib.sha256(_canonical(setup) + b"\n")
        canonical_quality: Counter[str] = Counter()
        sessions: Counter[str] = Counter()
        unique = 0
        quarantined = 0
        initial_examples: list[dict[str, object]] = []
        for batch in _iter_rows(db):
            records = _records(batch, spec)
            report = validate_candles(candles_to_polars(records))
            if report.rejected_rows:
                raise ValueError("Normalized candidates failed canonical contract validation.")
            quarantined += report.quarantined_rows
            canonical_quality.update(report.issue_counts)
            unique += len(batch)
            for row in batch:
                logical.update(_canonical(row) + b"\n")
                sessions[row[3]] += 1
            initial_examples.extend(
                record.model_dump(mode="json")
                for record in islice(records, max(0, 3 - len(initial_examples)))
            )
        return_report: dict[str, object] = {
            "schema_version": "1.0",
            "classification": "offline_diagnostic_only",
            "provider": PROVIDER,
            "adjustment_status": spec.adjustment.value,
            "source_sha256": source.sha256,
            "source_bytes": source.size_bytes,
            "normalized_sha256": logical.hexdigest(),
            "normalization_spec_sha256": hashlib.sha256(_canonical(setup)).hexdigest(),
            "calendar_sha256": calendar_digest,
            "registry_sha256": registry_digest,
            "normalization_spec": declared,
            "rows": rows,
            "unique_normalized_candidates": unique,
            "instrument_count": db.execute(
                "SELECT COUNT(DISTINCT instrument) FROM candles WHERE repeats=0 AND o IS NOT NULL"
            ).fetchone()[0],
            "duplicate_policy": "exclude_all_rows_for_a_duplicate_key",
            "defects": dict(+defects),
            "session_counts": dict(sessions),
            "canonical_quality_counts": dict(canonical_quality),
            "canonical_quarantined_rows": quarantined,
            "coverage": _coverage(db, spec, registry),
            "normalized_examples": initial_examples,
            "availability_source": "UNKNOWN",
            "authoritative_warehouse_publication": False,
        }
        yield LocalNormalization(spec, return_report, db)


def normalization_plan(sample: LocalNormalization) -> dict[str, object]:
    """Describe the candidate stream and unresolved release prerequisites."""
    return sample.report | {
        "action": "normalize_local_candidates_only",
        "dataset_partition": f"{PROVIDER}.nse-equity.m1.{sample.spec.price_basis}",
        "blockers": [
            "independent_exchange_authenticity_unverified",
            "historical_availability_unknown",
            "authoritative_licensing_and_publication_require_separate_approval",
        ],
    }


def _interval(row: tuple[Any, ...]) -> dict[str, object]:
    return {"instrument_id": row[0], "bar_open_time_utc": row[1]}


def compare_global_datafeeds(
    unadjusted: LocalNormalization,
    adjusted: LocalNormalization,
    *,
    ratio_tolerance: Decimal = Decimal("0"),
) -> dict[str, object]:
    """Merge ordered streams, with exact raw/adjusted ratios and bounded examples."""
    if (
        unadjusted.spec.price_basis != "vendor_unadjusted"
        or adjusted.spec.price_basis != "vendor_adjusted"
        or unadjusted.spec.volume_basis != adjusted.spec.volume_basis
        or unadjusted.report["registry_sha256"] != adjusted.report["registry_sha256"]
        or unadjusted.spec.timestamp_semantics != adjusted.spec.timestamp_semantics
        or unadjusted.spec.timezone != adjusted.spec.timezone
        or unadjusted.spec.session_policy != adjusted.spec.session_policy
        or unadjusted.report["calendar_sha256"] != adjusted.report["calendar_sha256"]
    ):
        raise ValueError("Paired comparison requires compatible declared raw and adjusted inputs.")
    if (
        not ratio_tolerance.is_finite()
        or not 0 <= ratio_tolerance <= 1
        or (ratio_tolerance != 0 and ratio_tolerance < Decimal("1e-18"))
    ):
        raise ValueError("Invalid absolute factor tolerance.")
    tol = Fraction(ratio_tolerance)
    a, b = iter(unadjusted._db.execute(UNIQUE)), iter(adjusted._db.execute(UNIQUE))
    left, right = next(a, None), next(b, None)
    counts: Counter[str] = Counter()
    examples: dict[str, list[dict[str, object]]] = {
        key: []
        for key in (
            "unadjusted_only",
            "adjusted_only",
            "price_changed",
            "volume_changed",
            "inconsistent_ratios",
            "factor_changes",
        )
    }
    # Merge order is by instrument, so per-symbol state does not grow with dataset size.
    prior_name = None
    prior_factor: Fraction | None = None
    symbol_changed = False
    min_factor: Fraction | None = None
    max_factor: Fraction | None = None
    while left is not None or right is not None:
        if left is not None and (right is None or left[:2] < right[:2]):
            _example(counts, examples, "unadjusted_only", _interval(left))
            left = next(a, None)
            continue
        if right is not None and (left is None or right[:2] < left[:2]):
            _example(counts, examples, "adjusted_only", _interval(right))
            right = next(b, None)
            continue
        if left is None or right is None:
            break
        counts["matched"] += 1
        if left[0] != prior_name:
            prior_name, prior_factor, symbol_changed = left[0], None, False
        factors = tuple(Fraction(x, y) for x, y in zip(left[4:8], right[4:8], strict=True))
        factor = factors[-1]
        lo, hi = min(factors), max(factors)
        min_factor = lo if min_factor is None else min(min_factor, lo)
        max_factor = hi if max_factor is None else max(max_factor, hi)
        if any(value != 1 for value in factors):
            if not symbol_changed:
                counts["symbols_with_price_changes"] += 1
                symbol_changed = True
            _example(
                counts, examples, "price_changed", _interval(left) | {"close_factor": str(factor)}
            )
        else:
            counts["price_unchanged"] += 1
        if hi - lo > tol:
            _example(
                counts,
                examples,
                "inconsistent_ratios",
                _interval(left)
                | {
                    "ohlc_factors": tuple(map(str, factors)),
                },
            )
            prior_factor = None
        else:
            if prior_factor is not None and abs(factor - prior_factor) > tol:
                _example(
                    counts,
                    examples,
                    "factor_changes",
                    _interval(left)
                    | {
                        "previous_close_factor": str(prior_factor),
                        "close_factor": str(factor),
                    },
                )
            prior_factor = factor
        if left[8] != right[8]:
            _example(
                counts,
                examples,
                "volume_changed",
                _interval(left)
                | {
                    "unadjusted_volume": left[8],
                    "adjusted_volume": right[8],
                },
            )
        else:
            counts["volume_unchanged"] += 1
        left, right = next(a, None), next(b, None)
    return {
        "schema_version": "1.0",
        "classification": "offline_paired_diagnostic_only",
        "factor_convention": "vendor_unadjusted_divided_by_vendor_adjusted",
        "absolute_factor_tolerance": str(ratio_tolerance),
        "counts": {
            key: counts[key]
            for key in sorted(
                set(counts)
                | examples.keys()
                | {
                    "matched",
                    "price_unchanged",
                    "volume_unchanged",
                    "symbols_with_price_changes",
                }
            )
        },
        "minimum_factor": None if min_factor is None else str(min_factor),
        "maximum_factor": None if max_factor is None else str(max_factor),
        "examples": examples,
        "unadjusted_report": unadjusted.report,
        "adjusted_report": adjusted.report,
        "authoritative_warehouse_publication": False,
    }


def _example(
    counts: Counter[str],
    examples: dict[str, list[dict[str, object]]],
    key: str,
    value: dict[str, object],
) -> None:
    counts[key] += 1
    if len(examples[key]) < EXAMPLE_LIMIT:
        examples[key].append(value)
