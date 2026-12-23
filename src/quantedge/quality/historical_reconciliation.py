"""Independent, offline reconciliation of bounded historical equity samples."""

from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import Context, localcontext
from fractions import Fraction
from typing import Literal

from pydantic import AwareDatetime, Field

from quantedge.market_data import IST, CandleRecord, ExchangeCalendar, Timeframe, TradingDayEntry
from quantedge.market_data.aggregation import aggregate_1m_candles
from quantedge.market_data.candles import candles_to_polars, scaled_int64_to_decimal
from quantedge.quality.provider_samples import (
    Contract,
    Inspected,
    Key,
    Tolerances,
    compare,
    observed_calendar,
)
from quantedge.reference_data import CorporateActionLedger, SourceProvenance, VerificationStatus

_PRICE_FIELDS = ("open", "high", "low", "close")
type ActionTerms = tuple[str, str | None, str | None, str, bool]
type ActionSummary = tuple[ActionTerms, str, int, str | None, bool]


class ComparisonSource(Contract):
    """Owner-supplied origin and review evidence pinned to the inspected file bytes."""

    upstream_origin: str = Field(min_length=1)
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    provenance: SourceProvenance
    verification: VerificationStatus = VerificationStatus.UNVERIFIED

    def verify_binding(self, sample: Inspected) -> None:
        if not self.upstream_origin.strip() or self.content_sha256 != sample.report["sha256"]:
            raise ValueError("Comparison origin is blank or evidence does not match the sample.")
        if self.verification == VerificationStatus.VERIFIED and not (
            (self.provenance.source_document or "").strip()
            and self.provenance.source_checksum_sha256 == self.content_sha256
        ):
            raise ValueError("Verified source claims require a document and the pinned checksum.")


class ReconciliationSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    recorded_at: AwareDatetime
    left: ComparisonSource
    right: ComparisonSource
    calendar: tuple[TradingDayEntry, ...]
    tolerances: Tolerances = Field(default_factory=Tolerances)


@dataclass(frozen=True)
class _Scope:
    instruments: tuple[str, ...]
    start: date
    end: date

    def days(self) -> Iterator[date]:
        for offset in range((self.end - self.start).days + 1):
            yield self.start + timedelta(days=offset)

    def includes(self, key: Key) -> bool:
        return (
            key[0] in self.instruments and self.start <= key[2].astimezone(IST).date() <= self.end
        )


def _project(
    sample: Inspected, scope: _Scope, calendar: ExchangeCalendar, top: int
) -> tuple[Inspected, dict[str, object]]:
    timeframe = sample.spec.timeframe
    grid = {
        day: {
            (bucket.bar_open_utc, bucket.bar_close_utc)
            for bucket in calendar.expected_buckets(day, timeframe)
        }
        for day in scope.days()
        if calendar.is_verified_date(day) and calendar.is_trading_day(day)
    }
    eligible = {}
    excluded = []
    incomplete = 0
    for key in sorted(sample.candles):
        if not scope.includes(key):
            continue
        if (key[2], key[3]) not in grid.get(key[2].astimezone(IST).date(), ()):
            excluded.append(key)
        elif not sample.candles[key].is_complete or key in sample.conflicts:
            incomplete += 1
        else:
            eligible[key] = sample.candles[key]

    expected = sum(map(len, grid.values())) * len(scope.instruments)
    missing_examples: list[tuple[str, str, str]] = []
    for day in sorted(grid):
        for opened, closed in sorted(grid[day]):
            for instrument in scope.instruments:
                key = instrument, timeframe, opened, closed
                if key not in eligible and len(missing_examples) < top:
                    missing_examples.append(_key_json(key))
    return replace(sample, candles=eligible), {
        "expected_intervals": expected,
        "missing_or_unusable_intervals": expected - len(eligible),
        "missing_examples": missing_examples,
        "excluded_boundary_count": len(excluded),
        "boundary_examples": [_key_json(key) for key in excluded[:top]],
        "unusable_intervals": incomplete,
        "original_unverified_dates": sample.report["unverified_dates"],
        "original_inspection_diagnostics": sample.report["diagnostics"],
    }


def _key_json(key: Key) -> tuple[str, str, str]:
    return key[0], key[2].isoformat(), key[3].isoformat()


def _daily(sample: Inspected, calendar: ExchangeCalendar) -> Inspected:
    if sample.spec.timeframe == Timeframe.D1:
        return sample
    frame = aggregate_1m_candles(
        candles_to_polars(tuple(sample.candles.values())),
        target_timeframe=Timeframe.D1,
        calendar=calendar,
    )
    daily = {}
    for row in frame.iter_rows(named=True):
        if not row["is_complete"]:
            continue
        for field in _PRICE_FIELDS:
            row[field] = scaled_int64_to_decimal(row[field])
        candle = CandleRecord.model_validate(row)
        key = candle.instrument_id, candle.timeframe, candle.bar_open_time, candle.bar_close_time
        daily[key] = candle
    return replace(
        sample,
        spec=sample.spec.model_copy(update={"timeframe": Timeframe.D1}),
        candles=daily,
        conflicts=frozenset(),
    )


def _coverage(
    left: Inspected, right: Inspected, scope: _Scope, calendar: ExchangeCalendar, top: int
) -> dict[str, object]:
    counts: Counter[str] = Counter()
    examples: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    timeframe = left.spec.timeframe
    for day in scope.days():
        if not calendar.is_verified_date(day) or not calendar.is_trading_day(day):
            continue
        for bucket in calendar.expected_buckets(day, timeframe):
            for instrument in scope.instruments:
                key = instrument, timeframe, bucket.bar_open_utc, bucket.bar_close_utc
                if key in left.candles and key in right.candles:
                    continue
                category = (
                    "missing_right"
                    if key in left.candles
                    else "missing_left"
                    if key in right.candles
                    else "missing_both"
                )
                counts[category] += 1
                if len(examples[category]) < top:
                    examples[category].append(_key_json(key))
    return {
        "counts": {key: counts[key] for key in ("missing_left", "missing_right", "missing_both")},
        "examples": dict(examples),
    }


def _action_inventory(
    sample: Inspected, scope: _Scope
) -> dict[tuple[str, date, str], list[ActionSummary]]:
    inventory: dict[tuple[str, date, str], list[ActionSummary]] = defaultdict(list)
    ledger = CorporateActionLedger(item.event for item in sample.spec.actions)
    evidence = {(item.event.action_id, item.event.revision): item for item in sample.spec.actions}
    for history in ledger.revision_histories_known_as_of(
        sample.spec.recorded_at, require_causal_receipt=True
    ):
        event = history[-1]
        if event.instrument_id not in scope.instruments or not (
            scope.start <= event.ex_date <= scope.end
        ):
            continue
        proof = evidence[event.action_id, event.revision]
        ratio = (
            Fraction(event.ratio_numerator, event.ratio_denominator)
            if event.ratio_numerator is not None and event.ratio_denominator is not None
            else None
        )
        inventory[event.instrument_id, event.ex_date, event.action_type.value].append(
            (
                (
                    event.effective_date.isoformat(),
                    str(ratio) if ratio is not None else None,
                    str(event.cash_amount_inr.normalize()) if event.cash_amount_inr else None,
                    event.currency,
                    event.formula_supported,
                ),
                event.action_id,
                event.revision,
                event.source_document,
                proof.verification == VerificationStatus.VERIFIED
                and event.availability_source.value == "OBSERVED"
                and bool(event.source_document),
            )
        )
    return inventory


def _actions(left: Inspected, right: Inspected, scope: _Scope) -> dict[str, object]:
    a, b = _action_inventory(left, scope), _action_inventory(right, scope)
    discrepancies = []
    for instrument, day, kind in sorted(a.keys() | b.keys()):
        first, second = a.get((instrument, day, kind), []), b.get((instrument, day, kind), [])
        if not first or not second:
            reason = "missing_source_evidence"
        elif len(first) != 1 or len(second) != 1:
            reason = "ambiguous_action_records"
        elif first[0][0] != second[0][0]:
            reason = "different_action_terms"
        elif not (first[0][-1] and second[0][-1]):
            reason = "unverified_action_evidence"
        else:
            continue
        discrepancies.append(
            {
                "instrument_id": instrument,
                "date": day.isoformat(),
                "action_type": kind,
                "reason": reason,
                "left": first,
                "right": second,
            }
        )
    return {
        "discrepancies": discrepancies,
        "inventory_completeness": "unestablished",
        "left_price_discontinuity_diagnostics": left.report["corporate_actions"],
        "right_price_discontinuity_diagnostics": right.report["corporate_actions"],
    }


def reconcile(left: Inspected, right: Inspected, spec: ReconciliationSpec) -> dict[str, object]:
    """Compare compatible inspected inputs without approving either source."""
    with localcontext(Context(prec=50)):
        return _reconcile(left, right, spec)


def _reconcile(left: Inspected, right: Inspected, spec: ReconciliationSpec) -> dict[str, object]:
    spec.left.verify_binding(left)
    spec.right.verify_binding(right)
    if (
        spec.left.upstream_origin.strip().casefold()
        == spec.right.upstream_origin.strip().casefold()
        or left.spec.provider.strip().casefold() == right.spec.provider.strip().casefold()
    ):
        raise ValueError(
            "Independent upstream origins and distinct inspected providers are required."
        )
    if max(left.spec.recorded_at, right.spec.recorded_at) > spec.recorded_at:
        raise ValueError("Reconciliation cutoff precedes sample inspection.")
    if any(sample.spec.timeframe not in (Timeframe.M1, Timeframe.D1) for sample in (left, right)):
        raise ValueError("Equity reconciliation supports minute and daily observations.")
    scope = _Scope(
        tuple(
            sorted(
                {item.instrument_id for item in left.spec.instruments}
                & {item.instrument_id for item in right.spec.instruments}
            )
        ),
        max(left.spec.start_date, right.spec.start_date),
        min(left.spec.end_date, right.spec.end_date),
    )
    if not scope.instruments or scope.start > scope.end:
        raise ValueError("Samples have no common declared dates and instruments.")
    calendar = observed_calendar(spec.calendar, spec.recorded_at)
    a, a_boundaries = _project(left, scope, calendar, spec.tolerances.top)
    b, b_boundaries = _project(right, scope, calendar, spec.tolerances.top)

    minute = None
    if a.spec.timeframe == b.spec.timeframe == Timeframe.M1:
        minute = compare(a, b, spec.tolerances, include_values=True) | {
            "missing_intervals": _coverage(a, b, scope, calendar, spec.tolerances.top)
        }

    daily_left, daily_right = _daily(a, calendar), _daily(b, calendar)
    daily = compare(daily_left, daily_right, spec.tolerances, include_values=True) | {
        "missing_intervals": _coverage(
            daily_left, daily_right, scope, calendar, spec.tolerances.top
        ),
        "left_basis": "derived_from_minutes"
        if a.spec.timeframe == Timeframe.M1
        else "source_daily",
        "right_basis": "derived_from_minutes"
        if b.spec.timeframe == Timeframe.M1
        else "source_daily",
    }

    def evidence(sample: Inspected, source: ComparisonSource) -> dict[str, object]:
        return {
            **source.model_dump(mode="json"),
            "inspection_spec_sha256": sample.report["inspection_spec_sha256"],
            "inspection_spec": sample.report["inspection_spec"],
            "inspection_defects": sample.report["defects"],
            "canonical_quality_counts": sample.report["canonical_quality_counts"],
            "structurally_clean_sample": not (
                sample.report["defects"] or sample.report["canonical_quality_counts"]
            ),
        }

    return {
        "schema_version": "1.0",
        "classification": "offline_cross_source_diagnostic",
        "independence_basis": "caller_declared_upstream_origins",
        "independent_dataset_verification_granted": False,
        "identical_source_bytes": spec.left.content_sha256 == spec.right.content_sha256,
        "left_evidence": evidence(left, spec.left),
        "right_evidence": evidence(right, spec.right),
        "scope": {"instruments": scope.instruments, "start": scope.start, "end": scope.end},
        "recorded_at": spec.recorded_at,
        "calendar_evidence": [
            calendar.get_entry(day).model_dump(mode="json")
            for day in scope.days()
            if calendar.is_verified_date(day)
        ],
        "unresolved_session_boundaries": {
            "unverified_dates": [
                day.isoformat() for day in scope.days() if not calendar.is_verified_date(day)
            ],
            "left": a_boundaries,
            "right": b_boundaries,
        },
        "minute": minute,
        "minute_evidence": "direct_comparison_only" if minute is not None else "not_evaluated",
        "daily": daily,
        "corporate_actions": _actions(left, right, scope),
        "authoritative_warehouse_publication": False,
    }
