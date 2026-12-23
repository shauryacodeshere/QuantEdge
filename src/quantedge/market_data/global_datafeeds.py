"""Streaming local Global Datafeeds cash-equity minute candle adapter."""

from __future__ import annotations

import csv
import hashlib
import io
import os
import stat
import struct
import zipfile
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path, PurePosixPath
from typing import IO, BinaryIO, Literal
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, model_validator

from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    InstrumentRegistry,
    InstrumentType,
    SessionClassification,
    Timeframe,
    TradingDayEntry,
)
from quantedge.market_data.candles import INT64_MAX, PROVIDER_ADJUSTED_CANDLE_SCHEMA_VERSION
from quantedge.market_data.exceptions import (
    AmbiguousInstrumentMappingError,
    InstrumentNotFoundError,
    PriceOverflowError,
    PricePrecisionError,
)

PROVIDER = "global_datafeeds"
MINUTE = timedelta(minutes=1)
MAX_LINE = 64 * 1024
MAX_MEMBERS = 20_000
MAX_DIRECTORY_BYTES = 16 * 1024 * 1024
MAX_SOURCE_BYTES = 64 * 1024**3
MAX_EXPANDED_BYTES = 128 * 1024**3
MAX_RATIO = 1000


class GlobalDatafeedsSampleSpec(BaseModel):
    """Explicit local diagnostic authorization and normalization assumptions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    inspection_authorized: Literal[True]
    provenance: str = Field(min_length=1, max_length=500)
    price_basis: Literal["vendor_unadjusted", "vendor_adjusted"]
    adjustment_evidence: str = Field(min_length=1, max_length=500)
    volume_basis: Literal["shares"]
    timezone: str = Field(min_length=1)
    date_format: Literal["%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d", "%Y%m%d"]
    timestamp_semantics: Literal["bar_open", "bar_close", "last_second"]
    session_policy: Literal["unclassified", "verified_regular"]
    calendar: tuple[TradingDayEntry, ...] = ()
    start_date: date
    end_date: date
    recorded_at: AwareDatetime
    completeness: Literal["declared_complete", "unknown"]

    @model_validator(mode="after")
    def check_scope(self) -> GlobalDatafeedsSampleSpec:
        if (
            self.start_date > self.end_date
            or self.end_date > self.recorded_at.astimezone(IST).date()
        ):
            raise ValueError("Invalid historical inspection window.")
        if not self.provenance.strip() or not self.adjustment_evidence.strip():
            raise ValueError("Explicit sample and adjustment provenance are required.")
        if bool(self.calendar) != (self.session_policy == "verified_regular"):
            raise ValueError("Supply calendar evidence only with verified_regular.")
        ZoneInfo(self.timezone)
        return self

    @property
    def adjustment(self) -> AdjustmentStatus:
        if self.price_basis == "vendor_adjusted":
            return AdjustmentStatus.PROVIDER_ADJUSTED
        return AdjustmentStatus.UNVERIFIED


@dataclass(frozen=True, slots=True)
class SourceFingerprint:
    sha256: str
    size_bytes: int


@contextmanager
def open_fingerprinted_source(path: Path) -> Iterator[tuple[BinaryIO, SourceFingerprint]]:
    """Pin one local regular file and fingerprint the exact supplied bytes in chunks."""
    if not path.is_file():
        raise ValueError("Expected an authorized local regular file.")
    with path.open("rb") as handle:
        before = os.fstat(handle.fileno())
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= MAX_SOURCE_BYTES:
            raise ValueError("Source file type or size is unsupported.")
        digest = hashlib.sha256()
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
        handle.seek(0)
        yield handle, SourceFingerprint(digest.hexdigest(), before.st_size)
        after = os.fstat(handle.fileno())
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_size,
            after.st_mtime_ns,
            after.st_ctime_ns,
        ):
            raise ValueError("Local source changed during inspection.")


def _bound_zip_directory(handle: BinaryIO) -> None:
    """Bound ZIP metadata before zipfile allocates the central directory."""
    end = handle.seek(0, io.SEEK_END)
    origin = max(0, end - 65_557)
    handle.seek(origin)
    tail = handle.read()
    offset = tail.rfind(b"PK\x05\x06")
    if offset < 0 or len(tail) - offset < 22:
        raise ValueError("Missing ZIP end record.")
    _, disk, start_disk, disk_entries, entries, size, position, comment = struct.unpack_from(
        "<4s4H2LH", tail, offset
    )
    if disk or start_disk or disk_entries != entries or len(tail) != offset + 22 + comment:
        raise ValueError("Invalid or split ZIP archive.")
    directory_end = origin + offset
    if directory_end >= 20:
        handle.seek(directory_end - 20)
        signature, disk_number, record_pos, disks = struct.unpack("<4sLQL", handle.read(20))
        if signature == b"PK\x06\x07":
            if disk_number or disks != 1 or record_pos + 56 > directory_end - 20:
                raise ValueError("Invalid ZIP64 locator.")
            handle.seek(record_pos)
            signature, _, _, _, disk, start_disk, disk_entries, entries, size, position = (
                struct.unpack("<4sQ2H2L4Q", handle.read(56))
            )
            if signature != b"PK\x06\x06" or disk or start_disk or disk_entries != entries:
                raise ValueError("Invalid ZIP64 end record.")
            directory_end = record_pos
    if entries > MAX_MEMBERS or size > MAX_DIRECTORY_BYTES or position + size > directory_end:
        raise ValueError("ZIP directory exceeds supported metadata bounds.")
    handle.seek(0)


def _zip_members(archive: zipfile.ZipFile) -> tuple[zipfile.ZipInfo, ...]:
    if len(archive.infolist()) > MAX_MEMBERS:
        raise ValueError("ZIP contains too many members.")
    files = []
    seen = set()
    expanded = 0
    for item in archive.infolist():
        path = PurePosixPath(item.filename)
        mode = stat.S_IFMT(item.external_attr >> 16)
        name = path.as_posix().casefold()
        if (
            path.is_absolute()
            or ".." in path.parts
            or "\\" in item.orig_filename
            or "\x00" in item.orig_filename
            or not path.parts
            or ":" in item.filename
            or name in seen
            or item.flag_bits & 1
            or mode not in (0, stat.S_IFREG, stat.S_IFDIR)
            or (mode == stat.S_IFDIR and not item.is_dir())
            or (mode == stat.S_IFREG and item.is_dir())
        ):
            raise ValueError("Unsafe ZIP member.")
        seen.add(name)
        if item.is_dir():
            continue
        if path.suffix.lower() != ".csv" or item.compress_type not in (
            zipfile.ZIP_STORED,
            zipfile.ZIP_DEFLATED,
        ):
            raise ValueError("ZIP supports only stored or deflated CSV members.")
        expanded += item.file_size
        if expanded > MAX_EXPANDED_BYTES or item.file_size > MAX_RATIO * max(item.compress_size, 1):
            raise ValueError("ZIP exceeds supported expansion bounds.")
        files.append(item)
    if not files:
        raise ValueError("ZIP contains no CSV members.")
    return tuple(sorted(files, key=lambda item: item.filename))


def _text_rows(handle: IO[bytes]) -> Generator[str, None, None]:
    text = io.TextIOWrapper(handle, encoding="utf-8-sig", newline="")
    try:
        while line := text.readline(MAX_LINE + 1):
            if len(line) > MAX_LINE:
                raise ValueError("CSV line exceeds the supported size.")
            if line.strip():
                yield line
    finally:
        text.detach()


ALIASES = {
    "ticker": "symbol",
    "symbol": "symbol",
    "tradingsymbol": "symbol",
    "date": "date",
    "time": "time",
    "datetime": "timestamp",
    "timestamp": "timestamp",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
    "vol": "volume",
    "openinterest": "oi",
    "oi": "oi",
}
REQUIRED = {"symbol", "open", "high", "low", "close", "volume"}


def _columns(header: str) -> tuple[str, ...]:
    raw = next(csv.reader([header], strict=True))
    columns = tuple(ALIASES.get("".join(c for c in key.lower() if c.isalnum()), "") for key in raw)
    fields = set(columns)
    clock = fields - REQUIRED - {"oi"}
    if (
        len(fields) != len(columns)
        or not fields >= REQUIRED
        or clock
        not in (
            {"date", "time"},
            {"timestamp"},
        )
    ):
        raise ValueError("Unsupported or ambiguous Global Datafeeds CSV header.")
    return columns


@dataclass(frozen=True, slots=True)
class ParsedRow:
    candle: CandleRecord | None
    session: str | None = None
    issue: str | None = None
    key: tuple[str, datetime] | None = None


def _local_timestamp(
    line: dict[str, str], spec: GlobalDatafeedsSampleSpec, zone: ZoneInfo
) -> datetime:
    raw = (
        line["timestamp"].strip().replace("T", " ")
        if "timestamp" in line
        else f"{line['date'].strip()} {line['time'].strip()}"
    )
    stamp = datetime.strptime(raw, f"{spec.date_format} %H:%M:%S")
    early, late = stamp.replace(tzinfo=zone, fold=0), stamp.replace(tzinfo=zone, fold=1)
    if early.utcoffset() != late.utcoffset():
        raise ValueError("Ambiguous or nonexistent local timestamp.")
    required_second = 59 if spec.timestamp_semantics == "last_second" else 0
    if stamp.second != required_second:
        raise ValueError("Clock label disagrees with declared minute convention.")
    point = early.astimezone(UTC)
    if spec.timestamp_semantics == "bar_open":
        return point
    return point - timedelta(seconds=59 if required_second == 59 else 60)


def iter_local_sample(
    handle: BinaryIO,
    suffix: str,
    spec: GlobalDatafeedsSampleSpec,
    registry: InstrumentRegistry,
    calendar: ExchangeCalendar,
) -> Iterator[ParsedRow]:
    """Normalize supported member layouts to existing candle contracts."""
    zone = ZoneInfo(spec.timezone)

    @lru_cache(maxsize=16_384)
    def resolve(symbol: str, day: date) -> str | None:
        try:
            instrument = registry.resolve_by_provider_symbol(PROVIDER, symbol, as_of=day)
        except (InstrumentNotFoundError, AmbiguousInstrumentMappingError):
            return None
        if (
            instrument.exchange != Exchange.NSE
            or instrument.instrument_type != InstrumentType.EQUITY
        ):
            return None
        return instrument.instrument_id

    @lru_cache(maxsize=4096)
    def session(start: datetime, instrument: str | None) -> str:
        day = start.astimezone(IST).date()
        coverage = calendar.describe_date(day)
        if not coverage.is_verified:
            return "unverified_session"
        if not coverage.is_trading_day:
            return "closed_session"
        classification = calendar.classify_interval_utc(
            start, start + MINUTE, instrument_id=instrument
        )
        if classification == SessionClassification.POST_CLOSE:
            return "unresolved_post_close"
        if classification in (
            SessionClassification.REGULAR_SESSION,
            SessionClassification.SPECIAL_SESSION,
        ):
            schedule = calendar.get_session(day)
            if not any(
                lo <= start < start + MINUTE <= hi and (start - lo) % MINUTE == timedelta(0)
                for lo, hi in schedule.segment_bounds_utc(day)
            ):
                return "misaligned_session_bucket"
        return classification.value

    def rows(stream: IO[bytes]) -> Iterator[ParsedRow]:
        with closing(_text_rows(stream)) as lines:
            header = next(lines, None)
            if header is None:
                raise ValueError("Empty CSV member.")
            columns = _columns(header)
            for line in lines:
                try:
                    values = next(csv.reader([line], strict=True))
                except csv.Error:
                    yield ParsedRow(None, issue="malformed_row")
                    continue
                if len(values) != len(columns):
                    yield ParsedRow(None, issue="malformed_row")
                    continue
                data = dict(zip(columns, values, strict=True))
                try:
                    opened = _local_timestamp(data, spec, zone)
                except (ValueError, OverflowError):
                    yield ParsedRow(None, issue="invalid_or_ambiguous_timestamp")
                    continue
                day = opened.astimezone(IST).date()
                if (
                    not spec.start_date <= day <= spec.end_date
                    or opened + MINUTE > spec.recorded_at
                ):
                    yield ParsedRow(None, issue="outside_declared_period")
                    continue
                symbol = data["symbol"].strip().upper()
                instrument = resolve(symbol, day) if symbol else None
                if instrument is None:
                    yield ParsedRow(None, issue="unmapped_equity")
                    continue
                # Standard and special sessions share a day-level classification. Only auction
                # eligibility depends on the instrument.
                kind = session(opened, None)
                if kind == "unresolved_post_close":
                    kind = session(opened, instrument)
                try:
                    prices, volume = _numeric_fields(data)
                    candle = normalized_candle(instrument, opened, prices, volume, spec, kind)
                except (
                    InvalidOperation,
                    ValidationError,
                    ValueError,
                    PriceOverflowError,
                    PricePrecisionError,
                ):
                    yield ParsedRow(None, kind, "invalid_ohlcv", (instrument, opened))
                    continue
                yield ParsedRow(candle, kind, key=(instrument, opened))

    if suffix.lower() == ".csv":
        yield from rows(handle)
    elif suffix.lower() == ".zip":
        _bound_zip_directory(handle)
        with zipfile.ZipFile(handle) as archive:
            for member in _zip_members(archive):
                with archive.open(member) as stream:
                    yield from rows(stream)
    else:
        raise ValueError("Expected a CSV or ZIP source.")


def _numeric_fields(data: dict[str, str]) -> tuple[tuple[Decimal, Decimal, Decimal, Decimal], int]:
    values = tuple(data[key].strip() for key in ("open", "high", "low", "close", "volume"))
    if any(
        not value
        or len(value) > 64
        or value.count(".") > 1
        or any(character not in "0123456789." for character in value)
        for value in values
    ):
        raise ValueError("Expected plain decimal OHLC and volume.")
    opened, high, low, closed, volume = map(Decimal, values)
    if not 0 <= volume <= INT64_MAX or volume != volume.to_integral_value():
        raise ValueError("Volume requires representable nonnegative shares.")
    return (opened, high, low, closed), int(volume)


def normalized_candle(
    instrument: str,
    opened: datetime,
    prices: tuple[Decimal, Decimal, Decimal, Decimal],
    volume: int,
    spec: GlobalDatafeedsSampleSpec,
    session: str,
) -> CandleRecord:
    """Assemble the canonical diagnostic candle from normalized values."""
    flags = [DataQualityFlag.MISSING_AVAILABILITY_TIME]
    complete = spec.completeness == "declared_complete"
    if not complete:
        flags.append(DataQualityFlag.INCOMPLETE_BAR)
    flag = {
        "unverified_session": DataQualityFlag.UNVERIFIED_CALENDAR_DATE,
        "unresolved_post_close": DataQualityFlag.UNRESOLVED_CLOSING_AUCTION,
        "closed_session": DataQualityFlag.UNKNOWN_SESSION_BAR,
        "misaligned_session_bucket": DataQualityFlag.UNKNOWN_SESSION_BAR,
        SessionClassification.UNKNOWN_SESSION.value: DataQualityFlag.UNKNOWN_SESSION_BAR,
        SessionClassification.CLOSING_AUCTION.value: DataQualityFlag.CLOSING_AUCTION_SESSION,
        SessionClassification.SPECIAL_SESSION.value: DataQualityFlag.SPECIAL_SESSION_BAR,
    }.get(session)
    if flag:
        flags.append(flag)
    return CandleRecord(
        instrument_id=instrument,
        timeframe=Timeframe.M1,
        bar_open_time=opened,
        bar_close_time=opened + MINUTE,
        event_time=opened + MINUTE,
        availability_source=AvailabilitySource.UNKNOWN,
        ingestion_time=spec.recorded_at,
        timestamp_provenance=f"{PROVIDER}:{spec.timestamp_semantics}:{spec.timezone}",
        open=prices[0],
        high=prices[1],
        low=prices[2],
        close=prices[3],
        volume=volume,
        source=PROVIDER,
        adjustment_status=spec.adjustment,
        is_complete=complete,
        quality_flags=tuple(flags),
        **(
            {"schema_version": PROVIDER_ADJUSTED_CANDLE_SCHEMA_VERSION}
            if spec.adjustment == AdjustmentStatus.PROVIDER_ADJUSTED
            else {}
        ),
    )
