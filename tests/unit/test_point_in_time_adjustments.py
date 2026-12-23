"""Synthetic decision-scoped split and bonus evidence and numerical regressions."""

import json
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, localcontext
from fractions import Fraction
from pathlib import Path

import pytest

from quantedge.market_data import AdjustmentStatus, AvailabilitySource, CandleRecord, Timeframe
from quantedge.reference_data import (
    ActionRevisionEvidence,
    AdjustmentCoverage,
    AdjustmentView,
    CorporateActionLedger,
    CorporateActionRecord,
    CorporateActionType,
    RawObservationEvidence,
    ReferenceAdjustmentError,
    ReferenceConflictError,
    SourceProvenance,
    VerificationStatus,
    VerifiedAdjustmentSource,
    build_adjustment_view,
    corporate_action_revision_sha256,
    load_adjustment_manifest,
    write_adjustment_manifest,
)

INSTRUMENT = "NSE:EQ:SYNTH_RELIANCE"
FIRST = date(2017, 9, 7)
SECOND = date(2024, 10, 28)
START = date(2017, 9, 6)


def _when(day: date, hour: int = 10) -> datetime:
    return datetime.combine(day, time(hour), tzinfo=UTC)


def _source(name: str, cutoff: datetime) -> VerifiedAdjustmentSource:
    return VerifiedAdjustmentSource(
        provenance=SourceProvenance(
            source_id=name,
            source_name="Synthetic exchange evidence",
            source_document=f"synthetic:{name}",
            source_checksum_sha256=("a" if name == "raw" else "b") * 64,
            is_synthetic=True,
        ),
        verification=VerificationStatus.VERIFIED,
        verified_at_utc=cutoff,
    )


def _raw(day: date, price: str = "1000", volume: int | None = 100) -> CandleRecord:
    close = _when(day, 9)
    value = Decimal(price)
    return CandleRecord(
        instrument_id=INSTRUMENT,
        timeframe=Timeframe.M1,
        bar_open_time=close - timedelta(minutes=1),
        bar_close_time=close,
        event_time=close,
        availability_time=close,
        availability_source=AvailabilitySource.OBSERVED,
        ingestion_time=close,
        timestamp_provenance="synthetic observed bar close",
        open=value,
        high=value * 2,
        low=(value / 2).quantize(Decimal("0.0001")),
        close=value,
        volume=volume,
        source="raw",
    )


def _event(action_id: str, day: date, **overrides: object) -> CorporateActionRecord:
    known = _when(day - timedelta(days=1))
    fields = {
        "action_id": action_id,
        "instrument_id": INSTRUMENT,
        "action_type": CorporateActionType.BONUS,
        "ex_date": day,
        "effective_date": day,
        "availability_time_utc": known,
        "availability_source": AvailabilitySource.OBSERVED,
        "ingestion_time_utc": known,
        "source_id": "notice",
        "source_document": f"synthetic:notice:{action_id}",
        "ratio_numerator": 1,
        "ratio_denominator": 1,
    }
    return CorporateActionRecord.model_validate(fields | overrides)


def _proof(event: CorporateActionRecord, **overrides: object) -> ActionRevisionEvidence:
    fields = {
        "action_id": event.action_id,
        "revision": event.revision,
        "record_sha256": corporate_action_revision_sha256(event),
        "published_at_utc": event.availability_time_utc or event.ingestion_time_utc,
        "verification": VerificationStatus.VERIFIED,
    }
    return ActionRevisionEvidence.model_validate(fields | overrides)


def _view(
    rows: tuple[CandleRecord, ...],
    events: tuple[CorporateActionRecord, ...],
    cutoff: datetime,
    proofs: tuple[ActionRevisionEvidence, ...],
    *,
    raw_evidence: RawObservationEvidence | None = None,
    start: date = START,
) -> AdjustmentView:
    return build_adjustment_view(
        rows,
        ledger=CorporateActionLedger(events),
        raw_evidence=raw_evidence
        or RawObservationEvidence(
            source=_source("raw", cutoff), adjustment_status=AdjustmentStatus.RAW
        ),
        coverage=AdjustmentCoverage(
            instrument_id=INSTRUMENT,
            covered_from_date=start,
            covered_to_date=cutoff.date(),
            revisions=proofs,
            source=_source("coverage", cutoff),
        ),
        decision_at_utc=cutoff,
    )


def test_synthetic_reliance_bonus_factors_and_raw_immutability() -> None:
    first, second = _event("2017", FIRST), _event("2024", SECOND)
    rows = (_raw(START), _raw(FIRST, "500"), _raw(SECOND, "250", None))
    intermediate = _view(rows[:2], (first,), _when(FIRST), (_proof(first),))
    assert intermediate.candles[0].ohlc == (500, 1000, 250, 500)
    assert intermediate.candles[0].adjusted_volume == 200
    assert intermediate.candles[1].price_multiplier == 1

    cumulative = _view(rows, (second, first), _when(SECOND), (_proof(second), _proof(first)))
    assert [candle.price_multiplier for candle in cumulative.candles] == [
        Fraction(1, 4),
        Fraction(1, 2),
        Fraction(1),
    ]
    assert [candle.adjusted_volume for candle in cumulative.candles] == [400, 200, None]
    assert [candle.ohlc[3] for candle in cumulative.candles] == [250, 250, 250]
    assert cumulative.candles[0].raw is rows[0]
    assert rows[0].close == 1000 and rows[0].volume == 100
    assert all(
        candle.raw.adjustment_status == AdjustmentStatus.RAW for candle in cumulative.candles
    )


@pytest.mark.parametrize(
    ("kind", "ratio", "price_factor", "adjusted_close", "adjusted_volume"),
    [
        (CorporateActionType.SPLIT, (3, 1), Fraction(1, 3), "333.3333", "3"),
        (CorporateActionType.SPLIT, (2, 1), Fraction(1, 2), "500.0001", "2"),
        (CorporateActionType.REVERSE_SPLIT, (1, 3), Fraction(3), "3000", "0.33333333"),
    ],
)
def test_split_rounding_and_fractional_volume(
    kind: CorporateActionType,
    ratio: tuple[int, int],
    price_factor: Fraction,
    adjusted_close: str,
    adjusted_volume: str,
) -> None:
    event = _event(
        "split", FIRST, action_type=kind, ratio_numerator=ratio[0], ratio_denominator=ratio[1]
    )
    raw = _raw(START, "1000.0001" if ratio == (2, 1) else "1000", 1)
    # The raw low must itself be encodable at 1e-4 INR.
    with localcontext() as ctx:
        ctx.prec = 3
        adjusted = _view((raw,), (event,), _when(FIRST), (_proof(event),)).candles[0]
    assert adjusted.ohlc[3] == Decimal(adjusted_close)
    assert adjusted.adjusted_volume == Decimal(adjusted_volume)
    assert adjusted.price_multiplier == price_factor
    assert adjusted.volume_multiplier == 1 / price_factor
    assert adjusted.raw.volume == 1


def test_future_actions_and_corrections_do_not_rewrite_earlier_decisions() -> None:
    first = _event("first", FIRST)
    future = _event("future", SECOND)
    revised = _event(
        "first",
        FIRST,
        revision=2,
        ratio_numerator=3,
        availability_time_utc=_when(SECOND, 9),
        ingestion_time_utc=_when(SECOND, 9),
    )
    announced_future = _event(
        "announced",
        SECOND,
        availability_time_utc=_when(FIRST, 9),
        ingestion_time_utc=_when(FIRST, 9),
    )
    late_notice = _event(
        "late",
        FIRST,
        availability_time_utc=_when(SECOND, 9),
        ingestion_time_utc=_when(SECOND, 9),
    )
    late_archive = _event("archive", FIRST, ingestion_time_utc=_when(SECOND, 9))
    rows = (_raw(START),)
    before = _view(rows, (first,), _when(FIRST), (_proof(first),))
    expanded = _view(
        rows,
        (late_notice, late_archive, announced_future, future, revised, first),
        _when(FIRST),
        (_proof(first),),
    )
    assert expanded == before
    assert expanded.manifest.fingerprint_sha256 == before.manifest.fingerprint_sha256

    after = _view(rows, (first, revised), _when(SECOND), (_proof(revised),))
    assert after.candles[0].ohlc[3] == 250
    assert after.manifest.verified_events == (revised,)
    with pytest.raises(ReferenceAdjustmentError, match="Unverified causal action revision"):
        _view(rows, (first, revised), _when(SECOND), (_proof(first),))


def test_correction_moving_date_needs_its_own_proof() -> None:
    first = _event("first", FIRST)
    corrected = _event(
        "first",
        SECOND,
        revision=2,
        availability_time_utc=_when(FIRST, 9),
        ingestion_time_utc=_when(FIRST, 9),
    )
    raw = _raw(START)
    with pytest.raises(ReferenceAdjustmentError, match="coverage disagrees"):
        _view((raw,), (first, corrected), _when(FIRST), ())
    view = _view((raw,), (first, corrected), _when(FIRST), (_proof(corrected),))
    assert view.candles[0].price_multiplier == 1
    assert view.manifest.verified_events == (corrected,)


def test_revision_instrument_change_is_rejected_only_after_it_is_visible() -> None:
    first = _event("first", FIRST)
    revised = _event(
        "first",
        FIRST,
        instrument_id="NSE:EQ:SYNTH_OTHER",
        revision=2,
        availability_time_utc=_when(SECOND, 9),
    )
    early = _view((_raw(START),), (first, revised), _when(FIRST), (_proof(first),))
    assert early.candles[0].ohlc[3] == 500
    with pytest.raises(ReferenceAdjustmentError, match="disagree on instrument ID"):
        _view((_raw(START),), (first, revised), _when(SECOND), ())


@pytest.mark.parametrize(
    "kind",
    [
        CorporateActionType.CASH_DIVIDEND,
        CorporateActionType.RIGHTS,
        CorporateActionType.MERGER_DEMERGER,
        CorporateActionType.OTHER_UNSUPPORTED,
    ],
)
def test_withhold_unsupported_actions(kind: CorporateActionType) -> None:
    action = _event(
        "unsupported",
        FIRST,
        action_type=kind,
        cash_amount_inr="10",
        formula_supported=kind == CorporateActionType.CASH_DIVIDEND,
    )
    with pytest.raises(ReferenceAdjustmentError, match=r"dividend adjustment|Unsupported action"):
        _view((_raw(START),), (action,), _when(FIRST), (_proof(action),))


def test_duplicate_conflicting_and_missing_records() -> None:
    first = _event("first", FIRST)
    raw = _raw(START)
    result = _view((raw,), (first, first), _when(FIRST), (_proof(first),))
    assert result.candles[0].ohlc[3] == 500
    with pytest.raises(ReferenceConflictError, match="Conflicting corporate action revision"):
        _view(
            (raw,),
            (first, _event("first", FIRST, ratio_numerator=2)),
            _when(FIRST),
            (_proof(first),),
        )
    other_id = _event("other", FIRST)
    with pytest.raises(ReferenceAdjustmentError, match="multiple action IDs"):
        _view((raw,), (first, other_id), _when(FIRST), (_proof(first), _proof(other_id)))
    for ledger, proofs in (((first,), ()), ((), (_proof(first),))):
        with pytest.raises(ReferenceAdjustmentError, match="coverage disagrees"):
            _view((raw,), ledger, _when(FIRST), proofs)
    with pytest.raises(ReferenceAdjustmentError, match="Duplicate raw candle"):
        _view((raw, raw), (first,), _when(FIRST), (_proof(first),))
    with pytest.raises(ReferenceAdjustmentError, match="outside causal coverage"):
        _view((raw,), (), _when(FIRST), (), start=FIRST)


@pytest.mark.parametrize(
    ("source", "availability"),
    [
        (AvailabilitySource.UNKNOWN, None),
        (AvailabilitySource.ESTIMATED_RULE, _when(FIRST, 9)),
    ],
)
def test_unresolved_received_correction_blocks_fallback(
    source: AvailabilitySource,
    availability: datetime | None,
) -> None:
    first = _event("first", FIRST)
    unresolved = _event(
        "first",
        FIRST,
        revision=2,
        availability_source=source,
        availability_time_utc=availability,
        ingestion_time_utc=_when(SECOND, 9),
    )
    assert (
        _view((_raw(START),), (first, unresolved), _when(FIRST), (_proof(first),))
        .candles[0]
        .ohlc[3]
        == 500
    )
    with pytest.raises(ReferenceAdjustmentError, match="Unverified causal action revision"):
        _view((_raw(START),), (first, unresolved), _when(SECOND), (_proof(first),))


def test_ambiguous_dates_and_unverified_publication_fail_closed() -> None:
    wrong_day = _event("first", FIRST, effective_date=SECOND)
    with pytest.raises(ReferenceAdjustmentError, match="Ambiguous effective date"):
        _view((_raw(START),), (wrong_day,), _when(FIRST), (_proof(wrong_day),))
    event = _event("event", FIRST)
    for proof in (
        _proof(event, published_at_utc=_when(SECOND)),
        _proof(event, record_sha256="f" * 64),
        _proof(event, verification=VerificationStatus.PARTIALLY_VERIFIED),
    ):
        with pytest.raises(ReferenceAdjustmentError, match="Unverified causal action revision"):
            _view((_raw(START),), (event,), _when(FIRST), (proof,))


@pytest.mark.parametrize(
    "status",
    [
        AdjustmentStatus.UNVERIFIED,
        AdjustmentStatus.PROVIDER_ADJUSTED,
        AdjustmentStatus.SPLIT_ADJUSTED,
        AdjustmentStatus.TOTAL_RETURN,
    ],
)
def test_existing_adjustment_basis_cannot_be_promoted(status: AdjustmentStatus) -> None:
    raw = _raw(START).model_copy(update={"adjustment_status": status})
    with pytest.raises(ReferenceAdjustmentError, match="verified RAW"):
        _view((raw,), (), _when(FIRST), ())


def test_raw_and_coverage_require_observed_causal_evidence() -> None:
    cutoff = _when(FIRST)
    raw = _raw(START)
    for source in (
        _source("raw", cutoff).model_copy(update={"verification": VerificationStatus.UNVERIFIED}),
        _source("raw", _when(SECOND)),
    ):
        evidence = RawObservationEvidence(source=source, adjustment_status=AdjustmentStatus.RAW)
        with pytest.raises(ReferenceAdjustmentError, match="Verified, causal source"):
            _view((raw,), (), cutoff, (), raw_evidence=evidence)

    for wrong_raw in (
        raw.model_copy(update={"availability_time": _when(SECOND)}),
        raw.model_copy(update={"ingestion_time": _when(SECOND)}),
        raw.model_copy(update={"availability_source": AvailabilitySource.ESTIMATED_RULE}),
        raw.model_copy(update={"is_complete": False}),
    ):
        with pytest.raises(ReferenceAdjustmentError, match="outside causal coverage"):
            _view((wrong_raw,), (), cutoff, ())

    raw_evidence = RawObservationEvidence(
        source=_source("raw", cutoff),
        adjustment_status=AdjustmentStatus.RAW,
    )
    coverage = AdjustmentCoverage(
        instrument_id=INSTRUMENT,
        covered_from_date=START,
        covered_to_date=START,
        source=_source("coverage", cutoff),
        revisions=(),
    )
    with pytest.raises(ReferenceAdjustmentError, match="end on the decision session"):
        build_adjustment_view(
            (raw,),
            ledger=CorporateActionLedger(),
            raw_evidence=raw_evidence,
            coverage=coverage,
            decision_at_utc=cutoff,
        )
    for source in (
        _source("coverage", _when(SECOND)),
        _source("coverage", cutoff).model_copy(
            update={"verification": VerificationStatus.UNVERIFIED}
        ),
    ):
        with pytest.raises(ReferenceAdjustmentError, match="Verified, causal source"):
            build_adjustment_view(
                (raw,),
                ledger=CorporateActionLedger(),
                raw_evidence=raw_evidence,
                coverage=coverage.model_copy(update={"source": source}),
                decision_at_utc=cutoff,
            )


def test_manifest_regeneration_persistence_and_integrity(tmp_path: Path) -> None:
    first, second = _event("first", FIRST), _event("second", SECOND)
    rows = (_raw(START), _raw(FIRST, volume=0))
    cutoff = _when(SECOND)
    view = _view(rows, (first, second), cutoff, (_proof(first), _proof(second)))
    again = _view(rows[::-1], (second, first), cutoff, (_proof(second), _proof(first)))
    assert view == again
    assert view.candles[1].adjusted_volume == 0
    assert view.manifest == again.manifest

    manifest = view.manifest
    path = write_adjustment_manifest(manifest, tmp_path)
    first_bytes = path.read_bytes()
    assert write_adjustment_manifest(again.manifest, tmp_path) == path
    assert path.read_bytes() == first_bytes
    assert (
        load_adjustment_manifest(path, expected_fingerprint=manifest.fingerprint_sha256) == manifest
    )

    changed = _view(
        (rows[0], _raw(FIRST, volume=1)), (first, second), cutoff, (_proof(first), _proof(second))
    )
    assert changed.manifest.raw_candles_sha256 != manifest.raw_candles_sha256
    assert changed.manifest.adjusted_candles_sha256 != manifest.adjusted_candles_sha256
    assert changed.manifest.fingerprint_sha256 != manifest.fingerprint_sha256

    content = json.loads(first_bytes)
    content["manifest"]["candle_count"] = 3
    path.write_text(json.dumps(content))
    with pytest.raises(ReferenceAdjustmentError, match="fingerprint mismatch"):
        load_adjustment_manifest(path)
    with pytest.raises(ReferenceAdjustmentError, match="fingerprint mismatch"):
        write_adjustment_manifest(manifest, tmp_path)


def test_exact_observed_cutoff_uses_ist_economic_date() -> None:
    cutoff = datetime.combine(START, time(18, 30), tzinfo=UTC)
    action = _event("at-boundary", FIRST, availability_time_utc=cutoff, ingestion_time_utc=cutoff)
    raw_evidence = RawObservationEvidence(
        source=_source("raw", _when(START)), adjustment_status=AdjustmentStatus.RAW
    )
    coverage = AdjustmentCoverage(
        instrument_id=INSTRUMENT,
        covered_from_date=START,
        covered_to_date=FIRST,
        source=_source("coverage", cutoff),
        revisions=(_proof(action),),
    )
    view = build_adjustment_view(
        (_raw(START),),
        ledger=CorporateActionLedger((action,)),
        raw_evidence=raw_evidence,
        coverage=coverage,
        decision_at_utc=cutoff,
    )
    assert view.candles[0].ohlc[3] == 500


def test_adjustment_that_rounds_price_to_zero_is_withheld() -> None:
    action = _event("large-bonus", FIRST, ratio_numerator=9)
    with pytest.raises(ReferenceAdjustmentError, match="cannot be represented"):
        _view((_raw(START, "0.0002"),), (action,), _when(FIRST), (_proof(action),))
