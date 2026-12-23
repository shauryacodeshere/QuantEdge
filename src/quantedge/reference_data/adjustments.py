"""Decision-scoped split and bonus research views with independently pinned evidence."""

from __future__ import annotations

import hashlib
import json
import os
from bisect import bisect_right
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Context, Decimal, localcontext
from fractions import Fraction
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Annotated, Literal

from pydantic import AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from quantedge.market_data import IST, AdjustmentStatus, AvailabilitySource, CandleRecord
from quantedge.market_data.candles import (
    INT64_MAX,
    decimal_to_scaled_int64,
    scaled_int64_to_decimal,
)
from quantedge.reference_data.contracts import (
    CorporateActionRecord,
    PriceSeriesMode,
    SourceProvenance,
    VerificationStatus,
)
from quantedge.reference_data.corporate_actions import (
    CorporateActionLedger,
    compute_price_adjustment_ratio,
)
from quantedge.reference_data.exceptions import ReferenceAdjustmentError

type Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
type Ohlc = tuple[Decimal, Decimal, Decimal, Decimal]
type UtcDatetime = Annotated[AwareDatetime, AfterValidator(lambda value: value.astimezone(UTC))]

_VOLUME_PLACES = 8


class _Contract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class VerifiedAdjustmentSource(_Contract):
    """Point-in-time attestation from an independently reviewed source."""

    provenance: SourceProvenance
    verified_at_utc: UtcDatetime
    verification: VerificationStatus

    def require_verified_at(self, decision_at: datetime) -> None:
        source = self.provenance
        if (
            self.verification != VerificationStatus.VERIFIED
            or self.verified_at_utc > decision_at
            or (source.retrieved_at_utc is not None and source.retrieved_at_utc > decision_at)
            or not (source.source_document or "").strip()
            or not _is_sha256(source.source_checksum_sha256)
        ):
            raise ReferenceAdjustmentError("Verified, causal source evidence is required.")


class RawObservationEvidence(_Contract):
    """Verification of original traded prices and observed share volume for a candle source."""

    source: VerifiedAdjustmentSource
    adjustment_status: AdjustmentStatus


class ActionRevisionEvidence(_Contract):
    """Verification tied to the exact ledger revision and its observed publication."""

    action_id: str = Field(min_length=1)
    revision: int = Field(ge=1)
    record_sha256: Sha256
    published_at_utc: UtcDatetime
    verification: VerificationStatus


class AdjustmentCoverage(_Contract):
    """Reviewed event inventory for one stable instrument through the decision session."""

    instrument_id: str = Field(min_length=1)
    covered_from_date: date
    covered_to_date: date
    source: VerifiedAdjustmentSource
    revisions: tuple[ActionRevisionEvidence, ...]

    @model_validator(mode="after")
    def _validate_scope(self) -> AdjustmentCoverage:
        if self.covered_from_date > self.covered_to_date:
            raise ValueError("Action coverage dates must be ordered.")
        if self.source.verified_at_utc.astimezone(IST).date() < self.covered_to_date:
            raise ValueError("Action coverage must be observed through its claimed final date.")
        ids = [item.action_id for item in self.revisions]
        if len(set(ids)) != len(ids):
            raise ValueError("Action coverage must pin one active revision per action ID.")
        return self


class AdjustmentManifest(_Contract):
    """Deterministic provenance for one research-only view and its transformed values."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    methodology_version: Literal["split-bonus-pit-v1"] = "split-bonus-pit-v1"
    price_series_mode: Literal[PriceSeriesMode.SPLIT_BONUS_ADJUSTED_RESEARCH] = (
        PriceSeriesMode.SPLIT_BONUS_ADJUSTED_RESEARCH
    )
    decision_at_utc: UtcDatetime
    raw_evidence: RawObservationEvidence
    coverage: AdjustmentCoverage
    verified_events: tuple[CorporateActionRecord, ...]
    candle_count: int = Field(gt=0)
    raw_candles_sha256: Sha256
    adjusted_candles_sha256: Sha256

    @property
    def fingerprint_sha256(self) -> str:
        return hashlib.sha256(_canonical(self.model_dump(mode="json"))).hexdigest()


@dataclass(frozen=True, slots=True)
class AdjustedResearchCandle:
    """Adjusted INR and share-volume values alongside the untouched original candle."""

    raw: CandleRecord
    ohlc: Ohlc
    adjusted_volume: Decimal | None
    price_multiplier: Fraction

    @property
    def volume_multiplier(self) -> Fraction:
        return 1 / self.price_multiplier


@dataclass(frozen=True, slots=True)
class AdjustmentView:
    candles: tuple[AdjustedResearchCandle, ...]
    manifest: AdjustmentManifest


def _is_sha256(value: str | None) -> bool:
    return value is not None and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def corporate_action_revision_sha256(record: CorporateActionRecord) -> str:
    """Content identity used when pinning a corporate-action revision for research."""
    return hashlib.sha256(_canonical(record.model_dump(mode="json"))).hexdigest()


def _verified_events(
    ledger: CorporateActionLedger, coverage: AdjustmentCoverage, cutoff: datetime
) -> tuple[CorporateActionRecord, ...]:
    events = []
    for history in ledger.revision_histories_known_as_of(cutoff, require_causal_receipt=True):
        if not any(
            record.instrument_id == coverage.instrument_id
            and coverage.covered_from_date < record.ex_date <= coverage.covered_to_date
            for record in history
        ):
            continue
        if any(record.instrument_id != coverage.instrument_id for record in history):
            raise ReferenceAdjustmentError("Corporate action revisions disagree on instrument ID.")
        # Include corrections that move a previously covered action out of scope. Removing
        # an action requires the same verified revision evidence as applying one.
        events.append(history[-1])
    events.sort(key=lambda record: (record.ex_date, record.action_id))
    pinned = {item.action_id: item for item in coverage.revisions}
    if pinned.keys() != {record.action_id for record in events}:
        raise ReferenceAdjustmentError("Action coverage disagrees with the decision-scoped ledger.")

    effective_dates: set[date] = set()
    for record in events:
        proof = pinned[record.action_id]
        availability = record.availability_time_utc
        if (
            record.availability_source != AvailabilitySource.OBSERVED
            or availability is None
            or not (record.source_document or "").strip()
            or proof.verification != VerificationStatus.VERIFIED
            or proof.revision != record.revision
            or proof.record_sha256 != corporate_action_revision_sha256(record)
            or proof.published_at_utc > availability
            or (
                record.announcement_date is not None
                and proof.published_at_utc.astimezone(IST).date() < record.announcement_date
            )
            or max(availability, record.ingestion_time_utc) > coverage.source.verified_at_utc
        ):
            raise ReferenceAdjustmentError(f"Unverified causal action revision {record.action_id}.")
        if not coverage.covered_from_date < record.ex_date <= coverage.covered_to_date:
            continue
        if record.ex_date != record.effective_date or record.ex_date in effective_dates:
            raise ReferenceAdjustmentError(
                "Ambiguous effective date or multiple action IDs for the same instrument and date."
            )
        effective_dates.add(record.ex_date)
        if not record.formula_supported:
            raise ReferenceAdjustmentError(f"Unsupported action {record.action_type.value}.")
    return tuple(events)


def _rounded_units(value: int, factor: Fraction) -> int:
    """Round an exact rational to integer units using the candle half-up convention."""
    units, remainder = divmod(value * factor.numerator, factor.denominator)
    return units + int(2 * remainder >= factor.denominator)


def _decimal_units(value: int, places: int) -> Decimal:
    # Keep the conversion independent of a caller's Decimal precision and rounding context.
    with localcontext(Context(prec=max(32, value.bit_length()))):
        return Decimal(value).scaleb(-places)


def _adjust_candle(raw: CandleRecord, price_factor: Fraction) -> AdjustedResearchCandle:
    prices = tuple(
        _rounded_units(decimal_to_scaled_int64(price), price_factor)
        for price in (raw.open, raw.high, raw.low, raw.close)
    )
    if min(prices) <= 0 or max(prices) > INT64_MAX:
        raise ReferenceAdjustmentError("Adjusted price cannot be represented at candle precision.")

    open_, high, low, close = (scaled_int64_to_decimal(price) for price in prices)
    adjusted_volume = None
    if raw.volume is not None:
        volume_units = _rounded_units(raw.volume * 10**_VOLUME_PLACES, 1 / price_factor)
        adjusted_volume = _decimal_units(volume_units, _VOLUME_PLACES)
    return AdjustedResearchCandle(raw, (open_, high, low, close), adjusted_volume, price_factor)


def build_adjustment_view(
    raw_candles: Iterable[CandleRecord],
    *,
    ledger: CorporateActionLedger,
    raw_evidence: RawObservationEvidence,
    coverage: AdjustmentCoverage,
    decision_at_utc: datetime,
) -> AdjustmentView:
    """Evaluate one instrument and return a separate research view or withhold the batch."""
    if decision_at_utc.tzinfo is None or decision_at_utc.utcoffset() is None:
        raise ReferenceAdjustmentError("A timezone-aware decision cut-off is required.")
    cutoff = decision_at_utc.astimezone(UTC)
    target_date = cutoff.astimezone(IST).date()
    raw_evidence.source.require_verified_at(cutoff)
    coverage.source.require_verified_at(cutoff)
    if raw_evidence.adjustment_status != AdjustmentStatus.RAW:
        raise ReferenceAdjustmentError("Independently verified RAW observations are required.")
    if coverage.covered_to_date != target_date:
        raise ReferenceAdjustmentError("Action coverage must end on the decision session date.")

    coverage = coverage.model_copy(
        update={"revisions": tuple(sorted(coverage.revisions, key=lambda item: item.action_id))}
    )
    events = _verified_events(ledger, coverage, cutoff)
    applicable = [
        event for event in events if coverage.covered_from_date < event.ex_date <= target_date
    ]
    ex_dates = [event.ex_date for event in applicable]
    suffix_factors = [Fraction(1)] * (len(applicable) + 1)
    for index in range(len(applicable) - 1, -1, -1):
        suffix_factors[index] = suffix_factors[index + 1] * compute_price_adjustment_ratio(
            applicable[index]
        )

    raw_digest = hashlib.sha256()
    adjusted_digest = hashlib.sha256()
    candles: list[AdjustedResearchCandle] = []
    previous_key = None
    for raw in sorted(raw_candles, key=lambda row: (row.timeframe.value, row.bar_open_time)):
        key = (raw.timeframe.value, raw.bar_open_time)
        bar_date = raw.bar_open_time.astimezone(IST).date()
        if (
            raw.instrument_id != coverage.instrument_id
            or raw.source != raw_evidence.source.provenance.source_id
            or raw.adjustment_status != AdjustmentStatus.RAW
        ):
            raise ReferenceAdjustmentError(
                "Candle does not match the verified RAW source and scope."
            )
        if (
            raw.availability_source != AvailabilitySource.OBSERVED
            or raw.availability_time is None
            or raw.availability_time > cutoff
            or raw.ingestion_time > cutoff
            or not raw.is_complete
            or raw.bar_close_time.astimezone(IST).date() != bar_date
            or bar_date < coverage.covered_from_date
            or bar_date > target_date
        ):
            raise ReferenceAdjustmentError("Candle is incomplete or outside causal coverage.")
        if raw.volume is not None and raw.volume > INT64_MAX:
            raise ReferenceAdjustmentError("Observed share volume exceeds candle precision.")
        if key == previous_key:
            raise ReferenceAdjustmentError("Duplicate raw candle key.")
        previous_key = key

        factor = suffix_factors[bisect_right(ex_dates, bar_date)]
        candle = _adjust_candle(raw, factor)
        candles.append(candle)
        raw_digest.update(_canonical(raw.model_dump(mode="json")) + b"\n")
        adjusted_digest.update(
            _canonical(
                [
                    [str(price) for price in candle.ohlc],
                    str(candle.adjusted_volume) if candle.adjusted_volume is not None else None,
                    factor.numerator,
                    factor.denominator,
                ]
            )
            + b"\n"
        )
    if not candles:
        raise ReferenceAdjustmentError("At least one RAW candle is required.")

    manifest = AdjustmentManifest(
        decision_at_utc=cutoff,
        raw_evidence=raw_evidence,
        coverage=coverage,
        verified_events=events,
        candle_count=len(candles),
        raw_candles_sha256=raw_digest.hexdigest(),
        adjusted_candles_sha256=adjusted_digest.hexdigest(),
    )
    return AdjustmentView(tuple(candles), manifest)


class _ManifestEnvelope(_Contract):
    manifest: AdjustmentManifest
    fingerprint_sha256: Sha256


def write_adjustment_manifest(manifest: AdjustmentManifest, directory: Path) -> Path:
    """Atomically persist a content-addressed manifest without replacing existing files."""
    fingerprint = manifest.fingerprint_sha256
    path = directory / f"adjustment_{fingerprint}.json"
    envelope = _ManifestEnvelope(manifest=manifest, fingerprint_sha256=fingerprint)
    directory.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=directory, prefix=".adjustment_", delete=False) as out:
        temp_path = Path(out.name)
        try:
            out.write(_canonical(envelope.model_dump(mode="json")) + b"\n")
            out.close()
            try:
                os.link(temp_path, path)
            except FileExistsError:
                load_adjustment_manifest(path, expected_fingerprint=fingerprint)
        finally:
            temp_path.unlink()
    return path


def load_adjustment_manifest(
    path: Path, *, expected_fingerprint: str | None = None
) -> AdjustmentManifest:
    """Load and verify persisted evidence against its recorded and optional pinned digest."""
    envelope = _ManifestEnvelope.model_validate_json(path.read_bytes())
    fingerprint = envelope.manifest.fingerprint_sha256
    if fingerprint != envelope.fingerprint_sha256 or (
        expected_fingerprint is not None and fingerprint != expected_fingerprint
    ):
        raise ReferenceAdjustmentError("Adjustment manifest fingerprint mismatch.")
    return envelope.manifest
