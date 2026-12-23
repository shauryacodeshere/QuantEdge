"""Synthetic warehouse, reference and session evidence for governed replay."""

from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from hashlib import sha256

import duckdb

from quantedge.backtesting.contracts import (
    AvailabilityPolicy,
    BacktestConfig,
    CorporateActionCoverage,
    DatasetSnapshotRef,
    ResearchRunMode,
    SessionFilterPolicy,
)
from quantedge.backtesting.exceptions import BacktestDataError, BacktestGovernanceError
from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.fingerprints import canonical_bytes
from quantedge.backtesting.replay import ReplayCounters
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    InstrumentRegistry,
    InstrumentType,
    SessionType,
    Timeframe,
    TradingDayEntry,
)
from quantedge.portfolio import FeeSourceStatus, SettlementCalendar, SettlementVerificationStatus
from quantedge.reference_data import ReferenceDataError, ReferenceDataRepository, ReferenceSnapshot
from quantedge.risk import (
    ConcentrationEvidence,
    IntervalReturn,
    ReturnHistory,
    SectorClassification,
)
from quantedge.storage import (
    FileManifest,
    HistoricalWarehouse,
    IntegrityCheckMode,
    StorageError,
    resolve_safe_path,
)
from quantedge.strategies import CandleObservation, ObservationBatch

MINUTE = timedelta(minutes=1)
NON_EXECUTABLE_FLAGS = frozenset(
    {
        DataQualityFlag.MIXED_AVAILABILITY_SOURCE,
        DataQualityFlag.MIXED_DATA_SOURCE,
        DataQualityFlag.CLOSING_AUCTION_SESSION,
        DataQualityFlag.UNRESOLVED_CLOSING_AUCTION,
        DataQualityFlag.POST_CLOSE_SESSION,
        DataQualityFlag.UNKNOWN_SESSION_BAR,
        DataQualityFlag.UNVERIFIED_CALENDAR_DATE,
        DataQualityFlag.INCOMPLETE_BAR,
    }
)


def require_synthetic_warehouse(config: BacktestConfig, settlement: SettlementCalendar) -> None:
    policy = config.simulation_policy
    if (
        config.run_mode != ResearchRunMode.SYNTHETIC_EXPLORATORY
        or not config.allow_synthetic_data
        or config.integrity_mode != IntegrityCheckMode.CHECKSUM
        or config.adjustment_status != AdjustmentStatus.RAW
        or policy.availability_policy != AvailabilityPolicy.OBSERVED_ONLY
        or policy.allow_unknown_availability
        or policy.execution_timing.execution_delay_seconds != 0
        or not policy.require_verified_calendar
        or not policy.exclude_post_close
        or policy.session_filter_policy == SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR
    ):
        raise BacktestGovernanceError(
            "Governed warehouse execution requires explicitly synthetic RAW, observed, "
            "checksum-verified data, verified session evidence and zero extra entry clock delay."
        )
    if (
        config.execution_policy is None
        or config.execution_policy.execution_timeframe != Timeframe.M1
        or Timeframe.M1 not in config.timeframes
        or config.accounting_policy is None
        or not config.accounting_policy.owner_selective_lots
        or not config.fee_schedules
        or any(
            row.verification.status != FeeSourceStatus.SYNTHETIC_TEST
            for row in config.fee_schedules
        )
        or config.accounting_policy.settlement_policy.verification_status
        != SettlementVerificationStatus.SYNTHETIC_TEST
        or settlement.verification_status != SettlementVerificationStatus.SYNTHETIC_TEST
        or config.max_history_window is None
        or len(config.instrument_ids) > 501
    ):
        raise BacktestGovernanceError(
            "Provide explicit M1 execution, owner accounting, synthetic fee and settlement "
            "evidence, and bounded strategy history for at most 501 instruments."
        )


def verify_warehouse(
    warehouse: HistoricalWarehouse, dataset: DatasetSnapshotRef
) -> tuple[FileManifest, ...]:
    if (
        dataset.source != "synthetic"
        or not dataset.contains_synthetic_reference_data
        or dataset.reference_snapshot_id is None
    ):
        raise BacktestGovernanceError(
            "Governed warehouse replay requires synthetic dataset provenance and reference linkage."
        )
    try:
        manifests = warehouse.verify_sealed_manifests(
            dataset_id=dataset.dataset_id, dataset_version=dataset.dataset_version
        )
    except StorageError as exc:
        raise BacktestDataError(f"Cannot verify governed warehouse seal: {exc}") from exc
    if any(
        row.source != "synthetic" or row.adjustment_status != AdjustmentStatus.RAW
        for row in manifests
    ):
        raise BacktestGovernanceError("Sealed manifests disagree with synthetic RAW provenance.")
    snap = warehouse.catalog.get_dataset_snapshot(dataset.dataset_id, dataset.dataset_version)
    if snap is None or snap.snapshot_digest != dataset.snapshot_digest:
        raise BacktestDataError("Verified manifests differ from the requested snapshot identity.")
    return manifests


def logical_dataset_digest(
    warehouse: HistoricalWarehouse,
    dataset: DatasetSnapshotRef,
    manifests: tuple[FileManifest, ...],
    *,
    reference_sha256: str,
    memory_limit_mb: int,
) -> str:
    """Hash the complete verified candle stream independently of its physical layout."""
    paths = [
        str(resolve_safe_path(warehouse.config.warehouse_root, *row.relative_path.split("/")))
        for row in manifests
    ]
    hasher = sha256()
    hasher.update(
        canonical_bytes(
            {
                "methodology": "governed-warehouse-logical-candles-1",
                "reference_snapshot_id": dataset.reference_snapshot_id,
                "reference_sha256": reference_sha256,
                "source": dataset.source,
                "adjustment_status": dataset.adjustment_status.value,
                "synthetic_reference": dataset.contains_synthetic_reference_data,
                "candle_schema_versions": sorted({row.candle_schema_version for row in manifests}),
            }
        )
        + b"\n"
    )
    # Physical ingestion time establishes storage provenance. Observed availability and
    # timestamp provenance govern visibility, and are hashed with the economic fields.
    try:
        with duckdb.connect(":memory:") as connection:
            connection.execute("SET memory_limit = ?", [f"{memory_limit_mb}MB"])
            connection.execute("SET threads = 1")
            cursor = connection.execute(
                """
                SELECT instrument_id, timeframe, epoch_us(bar_open_time),
                       epoch_us(bar_close_time), epoch_us(event_time),
                       epoch_us(availability_time), availability_source, timestamp_provenance,
                       open, high, low, close, volume, source, adjustment_status,
                       is_complete, schema_version, list_sort(quality_flags)
                FROM read_parquet(?)
                ORDER BY instrument_id, timeframe, bar_open_time
                """,
                [paths],
            )
            previous = None
            count = 0
            while rows := cursor.fetchmany(4096):
                for row in rows:
                    key = row[:3]
                    if key == previous:
                        raise BacktestDataError("Duplicate canonical candle in the sealed dataset.")
                    hasher.update(canonical_bytes(row) + b"\n")
                    previous = key
                count += len(rows)
    except duckdb.Error as exc:
        raise BacktestDataError(f"Cannot hash the logical candle stream: {exc}") from exc
    if count != sum(row.row_count for row in manifests):
        raise BacktestDataError("Logical candle row count differs from the verified manifests.")
    return hasher.hexdigest()


@dataclass(frozen=True, slots=True)
class ReferenceWindow:
    snapshot: ReferenceSnapshot
    calendar: ExchangeCalendar
    sessions: tuple[TradingDayEntry, ...]
    days: tuple[TradingDayEntry, ...]


def load_reference_window(
    config: BacktestConfig,
    *,
    dataset: DatasetSnapshotRef,
    repository: ReferenceDataRepository,
    registry: InstrumentRegistry,
    settlement: SettlementCalendar,
    actions: CorporateActionCoverage,
    grace: int,
) -> ReferenceWindow:
    sid = dataset.reference_snapshot_id
    if sid is None:
        raise BacktestGovernanceError("Dataset has no reference snapshot.")
    try:
        snapshot, _ = repository.verify_constituent_snapshot(sid)
        calendar = repository.load_calendar()
        ledger = repository.load_corporate_action_ledger()
        lifecycle = repository.load_lifecycle_events()
        repository.verify_constituent_snapshot(sid)
    except ReferenceDataError as exc:
        raise BacktestGovernanceError(f"Reference snapshot cannot be verified: {exc}") from exc
    start = config.start_time_utc.astimezone(IST).date()
    end = config.end_time_utc.astimezone(IST).date()
    universe = set(config.instrument_ids)
    if (
        not snapshot.contains_synthetic_fixtures
        or not actions.contains_synthetic
        or not actions.is_verified
        or actions.source_id != sid
        or not universe.issubset(actions.covered_instrument_ids)
        or actions.covered_from_date > start
        or actions.covered_to_date < end
    ):
        raise BacktestGovernanceError("Missing synthetic corporate-action coverage for the seal.")
    if any(
        row.instrument_id in universe and start <= revision.ex_date <= end
        for row in ledger.latest_records()
        for revision in ledger.revisions_for(row.action_id)
    ):
        raise BacktestGovernanceError("Governed warehouse replay gates corporate-action windows.")
    for name in sorted(universe):
        instrument = registry.find(name)
        if (
            instrument is None
            or instrument.instrument_type != InstrumentType.EQUITY
            or instrument.exchange != Exchange.NSE
        ):
            raise BacktestGovernanceError(f"Missing cash-equity identity for {name!r}.")
        stored = tuple(row for row in lifecycle if row.instrument_id == name)
        if {row.model_dump_json() for row in stored} != {
            row.model_dump_json() for row in instrument.lifecycle_events
        }:
            raise BacktestGovernanceError(f"Conflicting archived lifecycle evidence for {name!r}.")
        if len(instrument.specifications) != 1 or not all(
            instrument.specifications[0].covers(day) for day in (start, end)
        ):
            raise BacktestGovernanceError(
                f"Governed warehouse requires one stable synthetic specification for {name!r}."
            )
    sessions = []
    days = []
    day = start
    while day <= end:
        status = calendar.describe_date(day)
        entry = status.entry
        if (
            not status.is_verified
            or entry is None
            or entry.availability_time_utc is None
            or entry.availability_source != AvailabilitySource.OBSERVED
            or not settlement.is_covered(day)
        ):
            raise BacktestGovernanceError(
                f"Missing verified synthetic calendar evidence for {day}."
            )
        days.append(entry)
        if entry.session is not None:
            opened, _ = entry.session.bounds_utc(day)
            if calendar.describe_date_as_of(day, known_as_of_utc=opened).entry != entry:
                raise BacktestGovernanceError("Session revision was unavailable at session open.")
            if entry.session.session_type != SessionType.REGULAR and (
                config.simulation_policy.session_filter_policy
                != SessionFilterPolicy.INCLUDE_SPECIAL_SESSIONS
                or config.execution_policy is None
                or not config.execution_policy.allow_special_session_execution
            ):
                raise BacktestGovernanceError(
                    "Special sessions require explicit matching policies."
                )
            sessions.append(entry)
        day += timedelta(days=1)
    if not sessions or sessions[0].session is None or sessions[-1].session is None:
        raise BacktestGovernanceError("Governed evaluation requires complete session boundaries.")
    opening = sessions[0].session.bounds_utc(sessions[0].trading_date)[0]
    close = sessions[-1].session.bounds_utc(sessions[-1].trading_date)[1]
    if config.start_time_utc != opening or not close <= config.end_time_utc <= close + timedelta(
        seconds=grace
    ):
        raise BacktestGovernanceError(
            "Start at the verified session open and end at close or within grace."
        )
    try:
        repository.verify_synthetic_calendar_provenance(tuple(days))
    except ReferenceDataError as exc:
        raise BacktestGovernanceError(f"Unverified calendar provenance: {exc}") from exc
    return ReferenceWindow(snapshot, calendar, tuple(sessions), tuple(days))


def session_cutoffs(
    sessions: tuple[TradingDayEntry, ...], config: BacktestConfig, grace: int
) -> Iterator[datetime]:
    policy = None if config.execution_policy is None else config.execution_policy.governed_intraday
    for entry in sessions:
        if entry.session is None:
            continue
        opened, close = entry.session.bounds_utc(entry.trading_date)
        if policy is not None:
            _, last_segment_close = entry.session.segment_bounds_utc(entry.trading_date)[-1]
            for cutoff in sorted(
                {
                    last_segment_close - timedelta(minutes=policy.entry_cutoff_minutes),
                    last_segment_close - timedelta(minutes=policy.square_off_lead_minutes),
                    last_segment_close,
                }
            ):
                if opened < cutoff < close:
                    yield cutoff
        yield close
        if grace and close + timedelta(seconds=grace) < config.end_time_utc:
            yield close + timedelta(seconds=grace)
    if (
        sessions[-1].session is not None
        and config.end_time_utc > sessions[-1].session.bounds_utc(sessions[-1].trading_date)[1]
    ):
        yield config.end_time_utc


class WarehouseObservations:
    """Preserve first-arrival prices and build bounded aligned returns from eligible M1 closes."""

    def __init__(
        self,
        source: str,
        sectors: tuple[SectorClassification, ...],
        calendar: ExchangeCalendar,
    ) -> None:
        self._source = source
        self._sectors = sectors
        self._calendar = calendar
        self._opens: dict[tuple[str, Timeframe], datetime] = {}
        self.marks: dict[str, CandleObservation] = {}
        self._returns: dict[str, deque[IntervalReturn]] = {}
        self.non_executable = 0
        self.late_or_duplicate = 0
        self.eligible_minutes = 0

    def filter(self, batch: ObservationBatch, counters: ReplayCounters) -> ObservationBatch:
        observations = []
        for bar in batch.observations:
            if bar.source != "synthetic" or bar.adjustment_status != AdjustmentStatus.RAW:
                raise BacktestGovernanceError("Physical candle provenance disagrees with its seal.")
            if bar.event_time_utc > bar.effective_availability_time_utc:
                raise BacktestDataError("Candle event time exceeds observed availability.")
            key = bar.instrument_id, bar.timeframe
            previous = self._opens.get(key)
            if previous is not None and bar.bar_open_time_utc <= previous:
                self.late_or_duplicate += 1
                continue
            self._opens[key] = bar.bar_open_time_utc
            if bar.timeframe == Timeframe.M1:
                entry = self._calendar.describe_date_as_of(
                    bar.bar_open_time_utc.astimezone(IST).date(),
                    known_as_of_utc=bar.effective_availability_time_utc,
                ).entry
                if entry is None or not OhlcExecutionSimulator._is_calendar_minute(bar, entry):
                    raise BacktestDataError(
                        "M1 candle is outside its exact verified session bucket."
                    )
            if NON_EXECUTABLE_FLAGS.intersection(bar.quality_flags):
                self.non_executable += 1
                bar = replace(bar, is_complete=False)
            elif not bar.is_complete:
                self.non_executable += 1
            observations.append(bar)
        counters.observations_dispatched -= len(batch.observations) - len(observations)
        return replace(batch, observations=tuple(observations))

    def mark(self, bar: CandleObservation) -> None:
        prior = self.marks.get(bar.instrument_id)
        if prior is not None and bar.bar_close_time_utc <= prior.bar_close_time_utc:
            return
        self.eligible_minutes += 1
        self.marks[bar.instrument_id] = bar
        if prior is None or (
            bar.bar_open_time_utc != prior.bar_close_time_utc
            or bar.bar_close_time_utc - prior.bar_close_time_utc != MINUTE
        ):
            return
        buffer = self._returns.setdefault(bar.instrument_id, deque(maxlen=512))
        buffer.append(
            IntervalReturn(
                start_at_utc=prior.bar_close_time_utc,
                end_at_utc=bar.bar_close_time_utc,
                available_at_utc=bar.effective_availability_time_utc,
                availability_source=AvailabilitySource.OBSERVED,
                value=float(bar.close_decimal() / prior.close_decimal() - 1),
            )
        )

    def concentration(self, at: datetime) -> ConcentrationEvidence:
        return ConcentrationEvidence(
            classifications=self._sectors,
            histories=tuple(
                ReturnHistory(
                    instrument_id=name,
                    timeframe=Timeframe.M1,
                    adjustment_status=AdjustmentStatus.RAW,
                    source_id=self._source,
                    observations=tuple(rows),
                )
                for name, rows in sorted(self._returns.items())
            ),
        ).known_at(at)
