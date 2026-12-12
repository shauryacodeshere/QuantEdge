"""Point-in-time historical index constituent registry (Nifty 50 / Nifty 500 extensible)."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta

from quantedge.reference_data.contracts import (
    IndexConstituentRecord,
    IndexCoverageWindow,
)
from quantedge.reference_data.exceptions import (
    ReferenceConflictError,
    ReferenceCoverageError,
)


def _intervals_overlap(
    start_a: date,
    end_a: date | None,
    start_b: date,
    end_b: date | None,
) -> bool:
    eff_end_a = end_a or date.max
    eff_end_b = end_b or date.max
    return start_a <= eff_end_b and start_b <= eff_end_a


class HistoricalConstituentRegistry:
    """Point-in-time index constituent ledger preventing survivorship & look-ahead leakage."""

    def __init__(
        self,
        records: Iterable[IndexConstituentRecord] = (),
        coverage_windows: Iterable[IndexCoverageWindow] = (),
    ) -> None:
        self._revisions: dict[str, dict[int, IndexConstituentRecord]] = {}
        self._coverage_revs: dict[str, dict[int, IndexCoverageWindow]] = {}

        for rec in sorted(records, key=lambda item: (item.record_id, item.revision)):
            rev_map = self._revisions.setdefault(rec.record_id, {})
            existing = rev_map.get(rec.revision)
            if existing is not None:
                if existing.model_dump(mode="json") == rec.model_dump(mode="json"):
                    continue
                raise ReferenceConflictError(
                    f"Conflicting constituent revision {rec.revision} for "
                    f"record_id={rec.record_id!r}."
                )
            rev_map[rec.revision] = rec

        # Validate that latest active revisions never produce overlapping contradictory intervals
        # for the same (index_id, instrument_id).
        grouped: dict[tuple[str, str], list[IndexConstituentRecord]] = {}
        for rec in self.latest_records():
            grouped.setdefault((rec.index_id, rec.instrument_id), []).append(rec)

        for (index_id, instrument_id), member_recs in grouped.items():
            ordered = sorted(member_recs, key=lambda item: (item.effective_from, item.record_id))
            for idx in range(len(ordered) - 1):
                cur = ordered[idx]
                nxt = ordered[idx + 1]
                if _intervals_overlap(
                    cur.effective_from, cur.effective_to, nxt.effective_from, nxt.effective_to
                ):
                    raise ReferenceConflictError(
                        f"Overlapping contradictory constituent intervals for {index_id} / "
                        f"{instrument_id}: {cur.record_id} and {nxt.record_id}."
                    )

        for cov in sorted(coverage_windows, key=lambda item: (item.coverage_id, item.revision)):
            cov_map = self._coverage_revs.setdefault(cov.coverage_id, {})
            existing_cov = cov_map.get(cov.revision)
            if existing_cov is not None:
                if existing_cov.model_dump(mode="json") == cov.model_dump(mode="json"):
                    continue
                raise ReferenceConflictError(
                    f"Conflicting coverage revision {cov.revision} for "
                    f"coverage_id={cov.coverage_id!r}."
                )
            cov_map[cov.revision] = cov

    def latest_records(self) -> tuple[IndexConstituentRecord, ...]:
        """Return latest revision per membership record ordered deterministically."""
        items: list[IndexConstituentRecord] = []
        for record_id in sorted(self._revisions):
            revs = self._revisions[record_id]
            items.append(revs[max(revs)])
        return tuple(
            sorted(
                items, key=lambda r: (r.index_id, r.effective_from, r.instrument_id, r.record_id)
            )
        )

    def latest_coverage_windows(self) -> tuple[IndexCoverageWindow, ...]:
        """Return latest revision per declared coverage window."""
        items: list[IndexCoverageWindow] = []
        for cov_id in sorted(self._coverage_revs):
            revs = self._coverage_revs[cov_id]
            items.append(revs[max(revs)])
        return tuple(sorted(items, key=lambda w: (w.index_id, w.coverage_from, w.coverage_to)))

    def revisions_for_record(self, record_id: str) -> tuple[IndexConstituentRecord, ...]:
        """Return full historical revision log for `record_id`."""
        revs = self._revisions.get(record_id)
        if revs is None:
            return ()
        return tuple(revs[rev] for rev in sorted(revs))

    def coverage_known_as_of(self, known_as_of_utc: datetime) -> tuple[IndexCoverageWindow, ...]:
        """Select the latest coverage revisions recorded by the evidence cutoff."""
        if known_as_of_utc.utcoffset() is None:
            raise ReferenceCoverageError("Coverage cutoff must be timezone-aware.")
        selected = []
        for name in sorted(self._coverage_revs):
            revisions = self._coverage_revs[name]
            known = [
                record
                for record in revisions.values()
                if record.ingestion_time_utc <= known_as_of_utc
            ]
            if known:
                selected.append(max(known, key=lambda record: record.revision))
        return tuple(selected)

    def has_complete_coverage(
        self, index_id: str, *, start_date: date, end_date: date
    ) -> tuple[bool, tuple[tuple[date, date], ...]]:
        """Check whether verified complete coverage exists across `[start_date, end_date]`."""
        if end_date < start_date:
            raise ReferenceCoverageError("end_date must be >= start_date.")
        complete_windows = sorted(
            (w for w in self.latest_coverage_windows() if w.index_id == index_id and w.is_complete),
            key=lambda item: (item.coverage_from, item.coverage_to),
        )
        uncovered: list[tuple[date, date]] = []
        cursor = start_date
        for win in complete_windows:
            if win.coverage_to < cursor:
                continue
            if win.coverage_from > end_date:
                break
            if win.coverage_from > cursor:
                uncovered.append((cursor, min(end_date, win.coverage_from - timedelta(days=1))))
            cursor = max(cursor, win.coverage_to + timedelta(days=1))
            if cursor > end_date:
                break
        if cursor <= end_date:
            uncovered.append((cursor, end_date))
        return (len(uncovered) == 0, tuple(uncovered))

    def constituents_effective_on(
        self,
        index_id: str,
        as_of: date,
        *,
        require_verified_coverage: bool = True,
    ) -> tuple[str, ...]:
        """Return sorted `instrument_id` tuple effective on `as_of`."""
        covered, _ = self.has_complete_coverage(index_id, start_date=as_of, end_date=as_of)
        if require_verified_coverage and not covered:
            raise ReferenceCoverageError(
                f"Missing or incomplete index constituent coverage for {index_id!r} on "
                f"{as_of.isoformat()}."
            )
        members = {
            rec.instrument_id
            for rec in self.latest_records()
            if rec.index_id == index_id and rec.covers_date(as_of)
        }
        return tuple(sorted(members))

    def records_known_as_of(self, known_as_of_utc: datetime) -> tuple[IndexConstituentRecord, ...]:
        """Return highest eligible revision per `record_id` available <= `known_as_of_utc`."""
        if known_as_of_utc.tzinfo is None or known_as_of_utc.utcoffset() is None:
            raise ReferenceCoverageError("known_as_of_utc must be timezone-aware UTC.")
        cutoff_utc = known_as_of_utc.astimezone(UTC)
        selected: list[IndexConstituentRecord] = []
        for record_id in sorted(self._revisions):
            revs = self._revisions[record_id]
            eligible: list[IndexConstituentRecord] = []
            for r in sorted(revs):
                rec = revs[r]
                avail = rec.availability_time_utc
                if avail is not None and avail <= cutoff_utc:
                    eligible.append(rec)
            if eligible:
                selected.append(eligible[-1])
        return tuple(
            sorted(
                selected,
                key=lambda r: (r.index_id, r.effective_from, r.instrument_id, r.record_id),
            )
        )

    def constituents_known_as_of(
        self,
        index_id: str,
        *,
        effective_date: date,
        known_as_of_utc: datetime,
        require_verified_coverage: bool = True,
    ) -> tuple[str, ...]:
        """Return constituents known at `known_as_of_utc` without look-ahead leakage."""
        covered, _ = self.has_complete_coverage(
            index_id, start_date=effective_date, end_date=effective_date
        )
        if require_verified_coverage and not covered:
            raise ReferenceCoverageError(
                f"Missing or incomplete index constituent coverage for {index_id!r} on "
                f"{effective_date.isoformat()}."
            )

        members = {
            rec.instrument_id
            for rec in self.records_known_as_of(known_as_of_utc)
            if rec.index_id == index_id and rec.covers_date(effective_date)
        }
        return tuple(sorted(members))

    def membership_changes(
        self,
        index_id: str,
        *,
        start_date: date,
        end_date: date,
        known_as_of_utc: datetime | None = None,
    ) -> tuple[dict[str, str], ...]:
        """Return chronological additions and removals within `[start_date, end_date]`."""
        pool = (
            self.records_known_as_of(known_as_of_utc)
            if known_as_of_utc is not None
            else self.latest_records()
        )
        events: list[dict[str, str]] = []
        for rec in pool:
            if rec.index_id != index_id:
                continue
            if start_date <= rec.effective_from <= end_date:
                events.append(
                    {
                        "event_date": rec.effective_from.isoformat(),
                        "change": "ADDITION",
                        "instrument_id": rec.instrument_id,
                        "record_id": rec.record_id,
                    }
                )
            if rec.effective_to is not None and start_date <= rec.effective_to <= end_date:
                events.append(
                    {
                        "event_date": rec.effective_to.isoformat(),
                        "change": "REMOVAL",
                        "instrument_id": rec.instrument_id,
                        "record_id": rec.record_id,
                    }
                )
        return tuple(sorted(events, key=lambda item: (item["event_date"], item["instrument_id"])))
