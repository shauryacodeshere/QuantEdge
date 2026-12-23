"""Bounded, read-only diagnostics for owner-authorized local samples."""

import csv
import hashlib
import io
import json
import stat
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, model_validator

from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    ExchangeCalendar,
    Timeframe,
    TradingDayEntry,
    candles_to_polars,
    validate_candles,
)
from quantedge.market_data.candles import PriceInputUnit, decimal_to_scaled_int64
from quantedge.market_data.exceptions import PriceOverflowError, PricePrecisionError
from quantedge.reference_data.contracts import CorporateActionRecord, VerificationStatus
from quantedge.reference_data.corporate_actions import (
    CorporateActionLedger,
    compute_price_adjustment_ratio,
)

MAX_BYTES = 8 * 1024 * 1024
MAX_EXPECTED = 150_000
type Key = tuple[str, Timeframe, datetime, datetime]


class Contract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)


class Columns(Contract):
    instrument: str
    timestamp: str
    open: str
    high: str
    low: str
    close: str
    volume: str | None = None
    complete: str | None = None


class Symbol(Contract):
    source: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)


class ActionEvidence(Contract):
    event: CorporateActionRecord
    verification: VerificationStatus


class SampleSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    provider: str = Field(min_length=1)
    provenance: str = Field(min_length=1)
    inspection_authorized: Literal[True]
    recorded_at: AwareDatetime
    format: Literal["csv", "json", "parquet"]
    columns: Columns
    instruments: tuple[Symbol, ...] = Field(min_length=1, max_length=50)
    timezone: str
    timestamp_format: Literal["iso8601", "epoch_seconds", "epoch_milliseconds"]
    timestamp_semantics: Literal["bar_open", "bar_close", "session_date"]
    timeframe: Timeframe
    price_unit: PriceInputUnit
    volume_unit: Literal["shares", "thousand_shares", "units", "unavailable"]
    volume_basis: str | None = None
    adjustment: AdjustmentStatus
    price_basis: str | None = None
    completeness: Literal["column", "declared_complete", "unknown"]
    start_date: date
    end_date: date
    max_rows: int = Field(default=10_000, ge=1, le=50_000)
    jump_threshold: Decimal = Field(default=Decimal("0.20"), gt=0)
    action_tolerance: Decimal = Field(default=Decimal("0.05"), ge=0, lt=1)
    calendar: tuple[TradingDayEntry, ...] = Field(default=(), max_length=366)
    actions: tuple[ActionEvidence, ...] = Field(default=(), max_length=100)

    @model_validator(mode="after")
    def _check(self) -> "SampleSpec":
        fields = [value for value in self.columns.model_dump().values() if value is not None]
        if any(not field for field in fields) or len(set(fields)) != len(fields):
            raise ValueError("Columns must have distinct, nonempty names.")
        if len({symbol.source for symbol in self.instruments}) != len(self.instruments):
            raise ValueError("Duplicate source symbol.")
        if not timedelta(0) <= self.end_date - self.start_date <= timedelta(days=90):
            raise ValueError("Sample must span at most 91 calendar days.")
        if (self.volume_unit == "unavailable") != (self.columns.volume is None):
            raise ValueError("Volume mapping and declared unit disagree.")
        if (self.completeness == "column") != (self.columns.complete is not None):
            raise ValueError("Completeness mapping and policy disagree.")
        if self.timestamp_semantics == "session_date" and (
            self.timeframe != Timeframe.D1 or self.timestamp_format != "iso8601"
        ):
            raise ValueError("Session date labels require daily timeframe and ISO date format.")
        if (
            self.provider.casefold() in ("fyers", "fyers-standard", "fyers-prime")
            and self.adjustment == AdjustmentStatus.RAW
        ):
            raise ValueError("FYERS historical samples cannot be declared raw execution prices.")
        ZoneInfo(self.timezone)
        return self


def read_local(path: Path, limit: int = MAX_BYTES) -> bytes:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
        raise ValueError("Expected a bounded regular local file.")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("File exceeds the byte limit.")
    return data


def _unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key.")
        result[key] = value
    return result


def _source(raw: bytes, spec: SampleSpec) -> tuple[dict[str, str], Iterator[dict[str, object]]]:
    required = {value for value in spec.columns.model_dump().values() if value is not None}
    schema: dict[str, str]
    rows: Iterator[dict[str, object]]
    if spec.format == "csv":
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), strict=True)
        fields = reader.fieldnames or []
        if len(set(fields)) != len(fields):
            raise ValueError("Duplicate CSV column.")
        schema = dict.fromkeys(fields, "csv_text")
        rows = (dict(row) for row in reader)
    elif spec.format == "json":
        records = json.loads(raw, parse_float=Decimal, object_pairs_hook=_unique_pairs)
        if not isinstance(records, list) or len(records) > spec.max_rows:
            raise ValueError("JSON must be a bounded array of row objects.")
        types: dict[str, set[str]] = {}
        for row in records:
            if not isinstance(row, dict):
                raise ValueError("JSON must contain row objects.")
            for field, value in row.items():
                types.setdefault(field, set()).add(type(value).__name__)
        schema = {field: "|".join(sorted(kinds)) for field, kinds in types.items()}
        rows = iter(records)
    else:
        reader = pq.ParquetFile(pa.BufferReader(raw))
        metadata = reader.metadata
        if (
            metadata.num_rows > spec.max_rows
            or sum(metadata.row_group(i).total_byte_size for i in range(metadata.num_row_groups))
            > 4 * MAX_BYTES
        ):
            raise ValueError("Parquet sample exceeds row or decoded byte limits.")
        if len(set(reader.schema_arrow.names)) != len(reader.schema_arrow.names):
            raise ValueError("Duplicate Parquet column.")
        schema = {field.name: str(field.type) for field in reader.schema_arrow}
        rows = (
            row
            for batch in reader.iter_batches(
                batch_size=512, columns=sorted(required), use_threads=False
            )
            for row in batch.to_pylist()
        )
    if not required <= schema.keys():
        raise ValueError("Sample schema lacks a mapped column.")
    return schema, rows


def _decimal(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal, float)):
        raise ValueError("Invalid numeric value.")
    number = Decimal(str(value))
    if not number.is_finite() or abs(number.adjusted()) > 30:
        raise ValueError("Numeric value exceeds diagnostic range.")
    return number


def _timestamp(value: object, spec: SampleSpec) -> datetime:
    zone = ZoneInfo(spec.timezone)
    if spec.timestamp_format != "iso8601":
        scale = 1000 if spec.timestamp_format == "epoch_milliseconds" else 1
        micros = _decimal(value) * 1_000_000 / scale
        if micros != micros.to_integral_value():
            raise ValueError("Sub-microsecond timestamp.")
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=int(micros))
    if not isinstance(value, (str, datetime)):
        raise ValueError("Invalid ISO timestamp.")
    stamp = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        first, second = stamp.replace(tzinfo=zone, fold=0), stamp.replace(tzinfo=zone, fold=1)
        if first.utcoffset() != second.utcoffset():
            raise ValueError("Ambiguous or nonexistent local time.")
        stamp = first
    elif stamp.utcoffset() != stamp.astimezone(zone).utcoffset():
        raise ValueError("Timestamp offset contradicts declared timezone.")
    return stamp.astimezone(UTC)


def observed_calendar(entries: tuple[TradingDayEntry, ...], at: datetime) -> ExchangeCalendar:
    return ExchangeCalendar.from_revision_log(
        tuple(
            entry
            for entry in entries
            if entry.source_document and entry.availability_source == "OBSERVED"
        )
    ).calendar_as_of(at)


def _days(start: date, end: date) -> Iterator[date]:
    for offset in range((end - start).days + 1):
        yield start + timedelta(days=offset)


@dataclass(frozen=True)
class Inspected:
    spec: SampleSpec
    report: dict[str, object]
    candles: dict[Key, CandleRecord]
    conflicts: frozenset[Key]


class _Scan:
    def __init__(self, spec: SampleSpec):
        self.spec = spec
        self.calendar = observed_calendar(spec.calendar, spec.recorded_at)
        self.defects: Counter[str] = Counter()
        self.unresolved: Counter[str] = Counter()
        self.diagnostics: Counter[str] = Counter()
        self.counts: Counter[str] = Counter()
        self.first: dict[str, date] = {}
        self.last: dict[str, date] = {}
        self.symbols = {symbol.source: symbol.instrument_id for symbol in spec.instruments}
        self.buckets: dict[tuple[date, datetime], tuple[datetime, datetime]] = {}
        self.expected: set[Key] = set()
        self.unknown_dates: list[str] = []
        self.seen: dict[
            Key, tuple[Decimal, Decimal, Decimal, Decimal, int | None, bool] | None
        ] = {}
        self.conflicts: set[Key] = set()
        self.candles: dict[Key, CandleRecord] = {}
        self._prepare()

    def _prepare(self) -> None:
        for day in _days(self.spec.start_date, self.spec.end_date):
            state = self.calendar.describe_date(day)
            if not state.is_verified:
                self.unknown_dates.append(day.isoformat())
                continue
            if not state.is_trading_day:
                continue
            for bucket in self.calendar.expected_buckets(day, self.spec.timeframe):
                start, end = bucket.bar_open_utc, bucket.bar_close_utc
                endpoint = end if self.spec.timestamp_semantics == "bar_close" else start
                self.buckets[(day, endpoint)] = start, end
                for instrument in sorted(set(self.symbols.values())):
                    self.expected.add((instrument, self.spec.timeframe, start, end))
                    if len(self.expected) > MAX_EXPECTED:
                        raise ValueError("Expected candle grid exceeds the diagnostic limit.")

    def _interval(self, value: object) -> tuple[date, tuple[datetime, datetime] | None]:
        spec = self.spec
        if spec.timestamp_semantics == "session_date":
            if not isinstance(value, (str, date)) or isinstance(value, datetime):
                raise ValueError("Expected explicit date label.")
            day = date.fromisoformat(value) if isinstance(value, str) else value
            state = self.calendar.describe_date(day)
            return day, self.calendar.session_bounds_utc(day) if state.is_trading_day else None
        timestamp = _timestamp(value, spec)
        # A close stamped at local midnight belongs to the preceding interval.
        day = (
            (
                timestamp - timedelta(microseconds=1)
                if spec.timestamp_semantics == "bar_close"
                else timestamp
            )
            .astimezone(IST)
            .date()
        )
        return day, self.buckets.get((day, timestamp))

    def row(self, row: dict[str, object]) -> None:
        spec, col = self.spec, self.spec.columns
        if None in row or any(
            key not in row for key in col.model_dump().values() if key is not None
        ):
            self.defects["malformed_row"] += 1
            return
        symbol = row[col.instrument]
        instrument = self.symbols.get(symbol) if isinstance(symbol, str) else None
        if instrument is None:
            self.defects["unmapped_instrument"] += 1
            return
        self.counts[instrument] += 1
        try:
            day, interval = self._interval(row[col.timestamp])
        except (ValueError, OverflowError, InvalidOperation):
            self.defects["invalid_timestamp"] += 1
            return
        self.first[instrument] = min(day, self.first.get(instrument, day))
        self.last[instrument] = max(day, self.last.get(instrument, day))
        if not spec.start_date <= day <= spec.end_date:
            self.defects["outside_declared_period"] += 1
            return

        # Diagnose price/volume even when the calendar cannot establish an interval.
        parsed = self._values(row)
        if interval is None:
            self._unaligned(day, row[col.timestamp], instrument)
        if interval is None:
            return
        start, end = interval
        key = (instrument, spec.timeframe, start, end)
        if key in self.seen:
            self.defects["duplicate_observation"] += 1
            if self.seen[key] != parsed:
                self.defects["conflicting_observation"] += 1
                self.conflicts.add(key)
                self.candles.pop(key, None)
            return
        self.seen[key] = parsed
        if parsed is None:
            return
        opened, high, low, closed, volume, complete = parsed
        try:
            candle = CandleRecord(
                instrument_id=instrument,
                timeframe=spec.timeframe,
                bar_open_time=start,
                bar_close_time=end,
                event_time=end,
                availability_source=AvailabilitySource.UNKNOWN,
                ingestion_time=spec.recorded_at,
                timestamp_provenance=spec.timestamp_semantics,
                open=opened,
                high=high,
                low=low,
                close=closed,
                volume=volume,
                source=spec.provider,
                adjustment_status=spec.adjustment,
                is_complete=complete,
            )
        except ValidationError:
            self.defects["invalid_candle"] += 1
            return
        if not complete:
            if spec.completeness == "unknown":
                self.unresolved["completeness_unverified"] += 1
            else:
                self.defects["incomplete_candle"] += 1
        else:
            self.candles[key] = candle

    def _unaligned(self, day: date, value: object, instrument: str) -> None:
        coverage = self.calendar.describe_date(day)
        if not coverage.is_verified:
            self.unresolved["calendar_evidence_missing"] += 1
        elif not coverage.is_trading_day:
            self.defects["out_of_session"] += 1
        elif self.spec.timestamp_semantics == "session_date":
            self.defects["misaligned_timestamp"] += 1
        else:
            stamp = _timestamp(value, self.spec)
            at_close = self.spec.timestamp_semantics == "bar_close"
            point = stamp - timedelta(microseconds=1) if at_close else stamp
            schedule = self.calendar.get_session(day)
            _, closing = schedule.bounds_utc(day)
            entry = coverage.entry
            if any(start <= point < stop for start, stop in schedule.segment_bounds_utc(day)):
                self.defects["misaligned_timestamp"] += 1
            elif (
                entry is not None
                and entry.closing_auction is not None
                and (
                    instrument in entry.closing_auction_eligible_instruments
                    and (bounds := entry.closing_auction.bounds_utc(day, schedule.timezone))[0]
                    <= point
                    < bounds[1]
                )
            ):
                self.diagnostics["verified_closing_auction_observation"] += 1
            elif closing <= point < closing + timedelta(minutes=15):
                self.unresolved["post_close_session_eligibility"] += 1
            else:
                self.defects["out_of_session"] += 1

    def _values(
        self, row: dict[str, object]
    ) -> tuple[Decimal, Decimal, Decimal, Decimal, int | None, bool] | None:
        spec, col = self.spec, self.spec.columns
        volume = None
        invalid = False
        if col.volume is not None:
            try:
                number = _decimal(row[col.volume])
                if spec.volume_unit == "thousand_shares":
                    number *= 1000
                if number < 0 or number != number.to_integral_value() or number >= 2**63:
                    raise ValueError("Invalid volume.")
                volume = int(number)
                if not volume:
                    self.diagnostics["zero_volume"] += 1
            except (ValueError, InvalidOperation):
                self.defects["invalid_volume"] += 1
                invalid = True
        complete = spec.completeness == "declared_complete"
        if col.complete is not None:
            value = row[col.complete]
            if value is True or value == "true":
                complete = True
            elif value is not False and value != "false":
                self.defects["invalid_completeness_flag"] += 1
                invalid = True
        try:
            prices = tuple(_decimal(row[name]) for name in (col.open, col.high, col.low, col.close))
            opened, high, low, closed = prices
            if spec.price_unit == PriceInputUnit.SCALED_1E4:
                if any(price != price.to_integral_value() for price in prices):
                    raise PricePrecisionError("Scaled price input requires integers.")
                opened, high, low, closed = (price / 10_000 for price in prices)
            for price in (opened, high, low, closed):
                decimal_to_scaled_int64(price)
            if not 0 < low <= min(opened, closed) <= max(opened, closed) <= high:
                self.defects["invalid_ohlc"] += 1
                return None
        except (PricePrecisionError, PriceOverflowError):
            self.defects["invalid_price_precision_or_range"] += 1
            return None
        except (ValueError, InvalidOperation):
            self.defects["invalid_price"] += 1
            return None
        return None if invalid else (opened, high, low, closed, volume, complete)


def _observation(candle: CandleRecord | None) -> dict[str, object] | None:
    if candle is None:
        return None
    return {
        "open_utc": candle.bar_open_time.isoformat(),
        "close_utc": candle.bar_close_time.isoformat(),
        "open": candle.open,
        "high": candle.high,
        "low": candle.low,
        "close": candle.close,
        "volume": candle.volume,
    }


def _action_report(spec: SampleSpec, candles: dict[Key, CandleRecord]) -> list[dict[str, object]]:
    ledger = CorporateActionLedger(evidence.event for evidence in spec.actions)
    evidence_by_revision = {
        (item.event.action_id, item.event.revision): item.verification for item in spec.actions
    }
    if len(evidence_by_revision) != len(spec.actions):
        raise ValueError("Duplicate corporate-action evidence revision.")
    known = {
        (event.action_id, event.revision) for event in ledger.records_known_as_of(spec.recorded_at)
    }
    latest = {event.action_id: event for event in ledger.latest_records()}
    latest.update(
        {event.action_id: event for event in ledger.records_known_as_of(spec.recorded_at)}
    )
    results: list[dict[str, object]] = []
    ordered = sorted(candles)
    for event in sorted(latest.values(), key=lambda item: (item.ex_date, item.action_id)):
        before, after = None, None
        for key in ordered:
            candle = candles[key]
            if candle.instrument_id != event.instrument_id:
                continue
            day = candle.bar_open_time.astimezone(IST).date()
            if not -7 <= (day - event.ex_date).days <= 7:
                continue
            if day < event.ex_date:
                before = candle
            elif after is None:
                after = candle
        verified = (
            evidence_by_revision[event.action_id, event.revision] == VerificationStatus.VERIFIED
            and (event.action_id, event.revision) in known
            and event.source_document is not None
            and event.availability_source == AvailabilitySource.OBSERVED
        )
        factor: str | None = None
        expected: Decimal | None = None
        if (
            verified
            and event.formula_supported
            and event.action_type.value in {"SPLIT", "REVERSE_SPLIT", "BONUS"}
        ):
            rational = compute_price_adjustment_ratio(event)
            factor = str(rational)
            if spec.adjustment == AdjustmentStatus.RAW:
                expected = Decimal(rational.numerator) / Decimal(rational.denominator)
            elif spec.adjustment == AdjustmentStatus.SPLIT_ADJUSTED:
                expected = Decimal(1)
        observed = after.close / before.close if before and after else None
        volume_ratio = (
            Decimal(after.volume) / Decimal(before.volume)
            if before and after and before.volume and after.volume is not None
            else None
        )
        verdict = "unresolved_methodology_or_reference"
        if observed is None:
            verdict = "unresolved_missing_pre_or_post_observation"
        elif expected is not None:
            verdict = (
                "consistent_within_tolerance"
                if abs(observed / expected - 1) <= (spec.action_tolerance)
                else "unresolved_price_discrepancy"
            )
        results.append(
            {
                "action_id": event.action_id,
                "instrument_id": event.instrument_id,
                "action_type": event.action_type.value,
                "ex_date": event.ex_date.isoformat(),
                "reference_verified": verified,
                "source_document": event.source_document,
                "pre": _observation(before),
                "post": _observation(after),
                "observed_price_ratio": observed,
                "observed_volume_ratio": volume_ratio,
                "expected_backward_factor": factor,
                "expected_post_pre_ratio": expected,
                "cash_amount_inr": event.cash_amount_inr if verified else None,
                "verdict": verdict,
            }
        )
    return results


def _jumps(
    spec: SampleSpec, candles: dict[Key, CandleRecord]
) -> tuple[int, list[dict[str, object]]]:
    previous: dict[str, CandleRecord] = {}
    jumps: list[tuple[Decimal, dict[str, object]]] = []
    for key in sorted(candles):
        current = candles[key]
        prior = previous.get(current.instrument_id)
        previous[current.instrument_id] = current
        if prior is None:
            continue
        change = current.close / prior.close - 1
        if abs(change) >= spec.jump_threshold:
            before = prior.bar_open_time.astimezone(IST).date()
            after = current.bar_open_time.astimezone(IST).date()
            jumps.append(
                (
                    abs(change),
                    {
                        "instrument_id": current.instrument_id,
                        "prior": prior.bar_close_time.isoformat(),
                        "current": current.bar_close_time.isoformat(),
                        "close_return": change,
                        "near_declared_action": any(
                            item.event.instrument_id == current.instrument_id
                            and before < item.event.ex_date <= after
                            for item in spec.actions
                        ),
                    },
                )
            )
    return len(jumps), [row for _, row in sorted(jumps, key=lambda item: -item[0])[:10]]


def inspect_sample(path: Path, spec: SampleSpec) -> Inspected:
    spec = SampleSpec.model_validate(spec.model_dump())
    raw = read_local(path)
    schema, rows = _source(raw, spec)
    scan = _Scan(spec)
    row_count = 0
    for row_count, row in enumerate(rows, 1):
        if row_count > spec.max_rows:
            raise ValueError("Sample exceeds the configured row limit.")
        scan.row(row)
    if not row_count:
        raise ValueError("Sample has no observations.")
    missing = sorted(scan.expected - scan.candles.keys())
    jumps, largest = _jumps(spec, scan.candles)
    normalized = validate_candles(candles_to_polars(tuple(scan.candles.values())))
    if spec.adjustment == AdjustmentStatus.UNVERIFIED:
        scan.unresolved["price_adjustment_unverified"] += 1
    if spec.volume_unit == "unavailable" or not spec.volume_basis:
        scan.unresolved["volume_basis_unverified"] += 1
    if scan.unknown_dates:
        scan.unresolved["unverified_calendar_days"] = len(scan.unknown_dates)
    report = {
        "schema_version": "1.0",
        "classification": "offline_diagnostic_only",
        "provider": spec.provider,
        "provenance": spec.provenance,
        "inspection_spec": spec.model_dump(mode="json", exclude={"actions", "calendar"}),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "inspection_spec_sha256": hashlib.sha256(
            json.dumps(spec.model_dump(mode="json"), sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest(),
        "bytes": len(raw),
        "schema": schema,
        "rows": row_count,
        "usable_intervals": len(scan.candles),
        "adjustment": spec.adjustment.value,
        "instrument_coverage": {
            key: {
                "rows": scan.counts[key],
                "first_date": scan.first[key].isoformat() if key in scan.first else None,
                "last_date": scan.last[key].isoformat() if key in scan.last else None,
            }
            for key in sorted(set(scan.symbols.values()))
        },
        "defects": dict(scan.defects),
        "unresolved": dict(scan.unresolved),
        "diagnostics": dict(scan.diagnostics),
        "unverified_dates": scan.unknown_dates,
        "expected_buckets": len(scan.expected),
        "missing_usable_buckets": len(missing),
        "missing_observed_buckets": len(scan.expected - scan.seen.keys()),
        "unusable_observed_buckets": sum(key in scan.seen for key in missing),
        "missing_by_instrument": dict(Counter(key[0] for key in missing)),
        "missing_examples": [
            (key[0], key[2].isoformat(), key[3].isoformat()) for key in missing[:10]
        ],
        "canonical_quality_counts": dict(normalized.issue_counts),
        "discontinuities": jumps,
        "largest_discontinuities": largest,
        "corporate_actions": _action_report(spec, scan.candles),
        "authoritative_warehouse_publication": False,
    }
    return Inspected(spec, report, scan.candles, frozenset(scan.conflicts))


class Tolerances(Contract):
    price_abs: Decimal = Field(default=Decimal("0.01"), ge=0)
    price_relative: Decimal = Field(default=Decimal("0.001"), ge=0)
    volume_abs: int = Field(default=0, ge=0)
    top: int = Field(default=10, ge=1, le=50)


def compare(
    left: Inspected, right: Inspected, tolerances: Tolerances, *, include_values: bool = False
) -> dict[str, object]:
    a, b = left.spec, right.spec

    def volume_units(spec: SampleSpec) -> str:
        return "shares" if spec.volume_unit in ("shares", "thousand_shares") else spec.volume_unit

    compare_volume = a.volume_unit != "unavailable" and b.volume_unit != "unavailable"
    if (
        a.timeframe != b.timeframe
        or a.adjustment != b.adjustment
        or a.adjustment == AdjustmentStatus.UNVERIFIED
        or not a.price_basis
        or a.price_basis != b.price_basis
        or (
            compare_volume
            and (
                volume_units(a) != volume_units(b)
                or not a.volume_basis
                or a.volume_basis != b.volume_basis
            )
        )
    ):
        raise ValueError(
            "Sample timeframes, price adjustment or declared volume bases are incompatible."
        )
    instruments = {item.instrument_id for item in a.instruments} & {
        item.instrument_id for item in b.instruments
    }
    start, end = max(a.start_date, b.start_date), min(a.end_date, b.end_date)
    if start > end or not instruments:
        raise ValueError("Samples have no common declared dates and instruments.")

    def in_scope(key: Key) -> bool:
        return key[0] in instruments and start <= key[2].astimezone(IST).date() <= end

    keys_a = {key for key in left.candles if in_scope(key)}
    keys_b = {key for key in right.candles if in_scope(key)}
    matched = sorted(keys_a & keys_b)
    fields = ("open", "high", "low", "close")
    sums: dict[str, Decimal] = {}
    extrema: dict[str, Decimal] = {}
    exceeded: Counter[str] = Counter()
    missing_volume = 0
    discrepancies = []
    for key in matched:
        first, second = left.candles[key], right.candles[key]
        detail: dict[str, object] = {
            "instrument_id": key[0],
            "open_utc": key[2].isoformat(),
            "close_utc": key[3].isoformat(),
        }
        peak = Decimal(0)
        for field in fields:
            prior, other = getattr(first, field), getattr(second, field)
            absolute = abs(prior - other)
            relative = absolute / prior
            detail[field] = {"absolute": absolute, "relative_to_left": relative}
            if include_values:
                detail[f"{field}_values"] = {"left": prior, "right": other}
            for kind, amount in (("abs", absolute), ("relative", relative)):
                metric = f"{field}_{kind}"
                extrema[metric] = max(extrema.get(metric, Decimal(0)), amount)
                sums[metric] = sums.get(metric, Decimal(0)) + amount
            exceeded[field] += int(
                absolute > tolerances.price_abs and relative > tolerances.price_relative
            )
            peak = max(peak, relative)
        volume = (
            None if first.volume is None or second.volume is None else second.volume - first.volume
        )
        detail["volume_right_minus_left"] = volume
        if volume is not None:
            exceeded["volume"] += int(abs(volume) > tolerances.volume_abs)
        else:
            missing_volume += 1
        if include_values:
            detail["volume_values"] = {"left": first.volume, "right": second.volume}
        discrepancies.append((peak, abs(volume) if volume is not None else 0, detail))
    return {
        **({"matched_with_unavailable_volume": missing_volume} if include_values else {}),
        "schema_version": "1.0",
        "classification": "offline_diagnostic_only",
        "left_sha256": left.report["sha256"],
        "right_sha256": right.report["sha256"],
        "left_provider": a.provider,
        "right_provider": b.provider,
        "adjustment": a.adjustment.value,
        "matched": len(matched),
        "left_only": len(keys_a - keys_b),
        "right_only": len(keys_b - keys_a),
        "left_conflicting_intervals": sum(in_scope(key) for key in left.conflicts),
        "right_conflicting_intervals": sum(in_scope(key) for key in right.conflicts),
        "left_sample_defects": left.report["defects"],
        "right_sample_defects": right.report["defects"],
        "left_missing_usable_buckets": left.report["missing_usable_buckets"],
        "right_missing_usable_buckets": right.report["missing_usable_buckets"],
        "left_only_examples": [
            (key[0], key[2].isoformat()) for key in sorted(keys_a - keys_b)[: tolerances.top]
        ],
        "right_only_examples": [
            (key[0], key[2].isoformat()) for key in sorted(keys_b - keys_a)[: tolerances.top]
        ],
        "largest_price_differences": [
            row
            for peak, _, row in sorted(discrepancies, key=lambda item: -item[0])[: tolerances.top]
            if peak
        ],
        "largest_volume_differences": [
            row
            for _, diff, row in sorted(discrepancies, key=lambda item: -item[1])[: tolerances.top]
            if diff
        ],
        "maximum_price_differences": extrema,
        "mean_price_differences": {key: value / len(matched) for key, value in sums.items()}
        if matched
        else {},
        "tolerance_exceedances": dict(exceeded),
        "possible_adjustment_related_discontinuities": {
            "left": left.report["largest_discontinuities"],
            "right": right.report["largest_discontinuities"],
        },
        "tolerances": tolerances.model_dump(mode="json"),
        "volume_comparable": compare_volume,
    }
