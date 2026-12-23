"""Point-in-time corporate action ledger and exact split/bonus adjustments."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal, localcontext
from fractions import Fraction

import polars as pl

from quantedge.market_data.candles import (
    CANDLE_POLARS_SCHEMA,
    PRICE_SCALE,
    AdjustmentStatus,
    AvailabilitySource,
    decimal_to_scaled_int64,
    scaled_int64_to_decimal,
)
from quantedge.reference_data.contracts import (
    CorporateActionRecord,
    CorporateActionType,
)
from quantedge.reference_data.exceptions import (
    ReferenceAdjustmentError,
    ReferenceConflictError,
)


def compute_price_adjustment_ratio(action: CorporateActionRecord) -> Fraction:
    """Return exact backward price adjustment ratio (`Fraction`) for split/bonus events.

    A 5:1 stock split (`5` new shares per `1` old share) scales pre-split prices by `1/5`.
    A 1:1 bonus issue (`1` bonus share per `1` held share) scales pre-ex prices by `1/2`.
    Cash dividends, rights, mergers/demergers, and unsupported events reject silent formulas.
    """
    if action.action_type in {CorporateActionType.SPLIT, CorporateActionType.REVERSE_SPLIT}:
        if action.ratio_numerator is None or action.ratio_denominator is None:
            raise ReferenceAdjustmentError("Split action missing integer ratio bounds.")
        return Fraction(action.ratio_denominator, action.ratio_numerator)
    if action.action_type == CorporateActionType.BONUS:
        if action.ratio_numerator is None or action.ratio_denominator is None:
            raise ReferenceAdjustmentError("Bonus action missing integer ratio bounds.")
        total_shares = action.ratio_denominator + action.ratio_numerator
        return Fraction(action.ratio_denominator, total_shares)
    if action.action_type == CorporateActionType.CASH_DIVIDEND:
        raise ReferenceAdjustmentError(
            "Cash dividend adjustment requires unadjusted reference close context and belongs "
            "exclusively to an explicit total-return series, not split/bonus price ratios."
        )
    raise ReferenceAdjustmentError(
        f"Unsupported automatic corporate-action formula for {action.action_type.value}."
    )


def compute_cumulative_price_factor(
    actions: Iterable[CorporateActionRecord],
    *,
    bar_date: date,
    target_as_of_date: date,
    known_as_of_utc: datetime | None = None,
) -> tuple[Fraction, Decimal]:
    """Multiply exact split/bonus backward adjustment factors between `bar_date` and target date.

    Includes actions with `bar_date < ex_date <= target_as_of_date`. When `known_as_of_utc` is
    supplied, excludes actions whose `availability_time_utc` is missing or after `known_as_of_utc`.
    """
    if known_as_of_utc is not None and (
        known_as_of_utc.tzinfo is None or known_as_of_utc.utcoffset() is None
    ):
        raise ReferenceAdjustmentError("known_as_of_utc must be timezone-aware UTC.")
    cutoff_utc = known_as_of_utc.astimezone(UTC) if known_as_of_utc is not None else None

    factor = Fraction(1, 1)
    by_action_id: dict[str, CorporateActionRecord] = {}
    for action in sorted(actions, key=lambda item: (item.action_id, item.revision)):
        if action.action_type not in {
            CorporateActionType.SPLIT,
            CorporateActionType.REVERSE_SPLIT,
            CorporateActionType.BONUS,
        }:
            continue
        if cutoff_utc is not None and (
            action.availability_time_utc is None or action.availability_time_utc > cutoff_utc
        ):
            continue
        by_action_id[action.action_id] = action

    for action in sorted(
        by_action_id.values(), key=lambda item: (item.ex_date, item.action_id, item.revision)
    ):
        if not (bar_date < action.ex_date <= target_as_of_date):
            continue
        factor *= compute_price_adjustment_ratio(action)

    with localcontext() as ctx:
        ctx.prec = 28
        decimal_factor = (Decimal(factor.numerator) / Decimal(factor.denominator)).quantize(
            Decimal("0.00000001"), rounding=ROUND_HALF_UP
        )
    return factor, decimal_factor


class CorporateActionLedger:
    """Immutable-view revisioned corporate action ledger with point-in-time query safety."""

    def __init__(self, records: Iterable[CorporateActionRecord] = ()) -> None:
        self._revisions: dict[str, dict[int, CorporateActionRecord]] = {}
        for rec in sorted(records, key=lambda item: (item.action_id, item.revision)):
            rev_map = self._revisions.setdefault(rec.action_id, {})
            existing = rev_map.get(rec.revision)
            if existing is not None:
                if existing.model_dump(mode="json") == rec.model_dump(mode="json"):
                    continue
                raise ReferenceConflictError(
                    f"Conflicting corporate action revision {rec.revision} for "
                    f"action_id={rec.action_id!r}."
                )
            rev_map[rec.revision] = rec

    def latest_records(self) -> tuple[CorporateActionRecord, ...]:
        """Return latest revision for every recorded corporate action ordered deterministically."""
        latest: list[CorporateActionRecord] = []
        for action_id in sorted(self._revisions):
            rev_map = self._revisions[action_id]
            max_rev = max(rev_map)
            latest.append(rev_map[max_rev])
        return tuple(
            sorted(latest, key=lambda item: (item.ex_date, item.instrument_id, item.action_id))
        )

    def revisions_for(self, action_id: str) -> tuple[CorporateActionRecord, ...]:
        """Return full revision history for `action_id`."""
        rev_map = self._revisions.get(action_id)
        if rev_map is None:
            return ()
        return tuple(rev_map[rev] for rev in sorted(rev_map))

    def revision_histories_known_as_of(
        self, known_as_of_utc: datetime, *, require_causal_receipt: bool = False
    ) -> Iterator[tuple[CorporateActionRecord, ...]]:
        """Yield known revision histories in ascending revision order.

        Strict consumers require both observed availability and local receipt. Received
        unresolved revisions are surfaced as blockers, never as verified availability.
        """
        if known_as_of_utc.tzinfo is None or known_as_of_utc.utcoffset() is None:
            raise ReferenceAdjustmentError("known_as_of_utc must be timezone-aware UTC.")
        cutoff_utc = known_as_of_utc.astimezone(UTC)
        for action_id in sorted(self._revisions):
            eligible: list[CorporateActionRecord] = []
            for rec in self.revisions_for(action_id):
                avail = rec.availability_time_utc
                if require_causal_receipt:
                    avail = (
                        max(avail, rec.ingestion_time_utc)
                        if rec.availability_source == AvailabilitySource.OBSERVED
                        and avail is not None
                        else rec.ingestion_time_utc
                    )
                if avail is not None and avail <= cutoff_utc:
                    eligible.append(rec)
            if eligible:
                yield tuple(eligible)

    def records_known_as_of(self, known_as_of_utc: datetime) -> tuple[CorporateActionRecord, ...]:
        """Return highest revision per `action_id` with availability <= `known_as_of_utc`."""
        selected = (history[-1] for history in self.revision_histories_known_as_of(known_as_of_utc))
        return tuple(
            sorted(selected, key=lambda item: (item.ex_date, item.instrument_id, item.action_id))
        )

    def query_actions(
        self,
        *,
        instrument_id: str | None = None,
        action_type: CorporateActionType | None = None,
        start_ex_date: date | None = None,
        end_ex_date: date | None = None,
        known_as_of_utc: datetime | None = None,
    ) -> tuple[CorporateActionRecord, ...]:
        """Query point-in-time corporate actions without leaking future revisions."""
        pool = (
            self.records_known_as_of(known_as_of_utc)
            if known_as_of_utc is not None
            else self.latest_records()
        )
        results: list[CorporateActionRecord] = []
        for rec in pool:
            if instrument_id is not None and rec.instrument_id != instrument_id:
                continue
            if action_type is not None and rec.action_type != action_type:
                continue
            if start_ex_date is not None and rec.ex_date < start_ex_date:
                continue
            if end_ex_date is not None and rec.ex_date > end_ex_date:
                continue
            results.append(rec)
        return tuple(results)

    def adjust_raw_candles(
        self,
        candles: pl.DataFrame,
        *,
        target_as_of_date: date,
        known_as_of_utc: datetime | None = None,
        allow_unverified_override: bool = False,
    ) -> pl.DataFrame:
        """Compute a separate `SPLIT_ADJUSTED` research DataFrame from `RAW` candles.

        Guards against:
        - Double adjustment (`SPLIT_ADJUSTED` or `TOTAL_RETURN` rejected).
        - Unverified vendor adjustments (`AdjustmentStatus.UNVERIFIED` rejected by default).
        - Non-`RAW` price series contamination (input DataFrame is never mutated).
        """
        if candles.height == 0:
            return candles.clone()

        statuses = set(candles["adjustment_status"].unique().to_list())
        if AdjustmentStatus.SPLIT_ADJUSTED.value in statuses or (
            AdjustmentStatus.TOTAL_RETURN.value in statuses
        ):
            raise ReferenceAdjustmentError(
                "Double-adjustment blocked: candles already carry adjusted adjustment_status."
            )
        if AdjustmentStatus.UNVERIFIED.value in statuses and not allow_unverified_override:
            raise ReferenceAdjustmentError(
                "Automatic corporate-action adjustment is blocked for AdjustmentStatus.UNVERIFIED "
                "candles (e.g. unverified FYERS history); verify provider convention first."
            )
        if not statuses.issubset({AdjustmentStatus.RAW.value, AdjustmentStatus.UNVERIFIED.value}):
            raise ReferenceAdjustmentError(f"Unsupported adjustment_status set: {sorted(statuses)}")

        rows = candles.to_dicts()
        adjusted_rows: list[dict[str, object]] = []
        actions_by_inst: dict[str, tuple[CorporateActionRecord, ...]] = {}

        for row in rows:
            inst_id = str(row["instrument_id"])
            if inst_id not in actions_by_inst:
                actions_by_inst[inst_id] = self.query_actions(
                    instrument_id=inst_id,
                    known_as_of_utc=known_as_of_utc,
                )
            bar_open_dt = row["bar_open_time"]
            if not isinstance(bar_open_dt, datetime):
                raise ReferenceAdjustmentError(
                    "bar_open_time column must contain datetime objects."
                )
            bar_date = bar_open_dt.date()
            factor, _ = compute_cumulative_price_factor(
                actions_by_inst[inst_id],
                bar_date=bar_date,
                target_as_of_date=target_as_of_date,
                known_as_of_utc=known_as_of_utc,
            )
            new_row = dict(row)
            with localcontext() as ctx:
                ctx.prec = 50
                for price_col in ("open", "high", "low", "close"):
                    raw_dec = scaled_int64_to_decimal(int(row[price_col]))
                    scaled_rational = (
                        raw_dec * Decimal(factor.numerator) / Decimal(factor.denominator)
                    )
                    quantized = scaled_rational.quantize(
                        Decimal(1) / Decimal(PRICE_SCALE), rounding=ROUND_HALF_UP
                    )
                    new_row[price_col] = decimal_to_scaled_int64(quantized)
            new_row["adjustment_status"] = AdjustmentStatus.SPLIT_ADJUSTED.value
            adjusted_rows.append(new_row)

        return pl.DataFrame(adjusted_rows, schema=CANDLE_POLARS_SCHEMA)
