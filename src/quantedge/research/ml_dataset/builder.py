"""Causal assembly using verified replay batches, the feature engine and trading sessions."""

import os
from collections import Counter, deque
from collections.abc import Mapping
from contextlib import ExitStack, closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from importlib.metadata import version
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from quantedge.backtesting import (
    BacktestConfig,
    resolve_source_identity,
    validate_replay_dataset_and_files,
)
from quantedge.backtesting.contracts import (
    AvailabilityPolicy,
    BacktestSimulationPolicy,
    SessionFilterPolicy,
    SourceIdentityRecord,
    UniverseProvenance,
)
from quantedge.backtesting.fingerprints import digest
from quantedge.backtesting.replay import ReplayCounters, iter_chronological_batches
from quantedge.backtesting.universe import resolve_universe
from quantedge.features import (
    EvidenceQuality,
    FeatureEngine,
    FeatureSource,
    FeatureStatus,
    FeatureValue,
    RegimeObservation,
    RegimeScope,
)
from quantedge.market_data import (
    IST,
    ExchangeCalendar,
    InstrumentRegistry,
    InstrumentTradingStatus,
    Timeframe,
)
from quantedge.reference_data import CorporateActionLedger, ReferenceDataRepository
from quantedge.research.ml_dataset.contracts import (
    DatasetSpec,
    Exclusion,
    FeatureCell,
    FeatureColumn,
    LabelResult,
    LabelSpec,
    Partition,
)
from quantedge.research.ml_dataset.labels import label
from quantedge.research.ml_dataset.storage import (
    LABEL_SCHEMA,
    Artifact,
    ArtifactKind,
    BatchWriter,
    DatasetManifest,
    PartitionSummary,
    feature_schema,
    verify,
)
from quantedge.research.walk_forward import (
    OutcomeInterval,
    Window,
    calendar_digest,
    observed_calendar_entries,
    purge_intervals,
)
from quantedge.storage import HistoricalWarehouse
from quantedge.storage.warehouse import _sha256_file
from quantedge.strategies import CandleObservation


@dataclass(frozen=True, slots=True)
class Session:
    date: date
    opening: datetime
    close: datetime


@dataclass(frozen=True, slots=True)
class Plan:
    sessions: tuple[Session, ...]
    calendar: ExchangeCalendar
    windows: Mapping[Partition, Window]
    membership: tuple[Partition | None, ...]
    last_index: Mapping[Partition, int]


def plan(spec: DatasetSpec, calendar: ExchangeCalendar) -> Plan:
    # Also validate callers that created a new configuration using an unchecked model copy.
    DatasetSpec.model_validate(spec.model_dump())
    entries = observed_calendar_entries(
        calendar, spec.first_session, spec.last_session, spec.calendar_known_at
    )
    if calendar_digest(entries) != spec.calendar_sha256:
        raise ValueError("Pinned calendar digest mismatch.")
    sessions = tuple(
        Session(item.trading_date, *item.session.bounds_utc(item.trading_date))
        for item in entries
        if item.session is not None
    )
    if (
        not sessions
        or sessions[0].date != spec.first_session
        or sessions[-1].date != spec.last_session
        or max(spec.calendar_known_at, spec.universe_known_at) > sessions[0].opening
        or spec.warmup_sessions >= len(sessions)
    ):
        raise ValueError(
            "Dataset requires ordered observed whole sessions and an earlier calendar cutoff."
        )
    index = {session.date: position for position, session in enumerate(sessions)}
    membership: list[Partition | None] = [None] * len(sessions)
    last_index: dict[Partition, int] = {}
    windows: dict[Partition, Window] = {}
    prior = None
    for split in spec.splits:
        first, last = index.get(split.first_session), index.get(split.last_session)
        if (
            first is None
            or last is None
            or (prior is not None and first - prior - 1 < spec.separation_sessions)
        ):
            raise ValueError("Split bounds must be trading sessions with the required separation.")
        membership[first : last + 1] = [split.partition] * (last - first + 1)
        last_index[split.partition] = last
        windows[split.partition] = Window(
            sessions=tuple(item.date for item in sessions[first : last + 1]),
            start=sessions[first].opening,
            end=sessions[last].close,
        )
        prior = last
    if membership[0] != Partition.TRAIN or membership[-1] != spec.splits[-1].partition:
        raise ValueError("Partitions must cover the first and last decision sessions.")
    return Plan(
        sessions, ExchangeCalendar.from_entries(entries), windows, tuple(membership), last_index
    )


@dataclass(frozen=True, slots=True)
class Candidate:
    row_id: str
    instrument_id: str
    partition: Partition
    index: int
    decision: datetime
    anchor: CandleObservation | None
    exclusion: Exclusion | None


class _Readings:
    def __init__(self) -> None:
        self.values: dict[tuple[str, Timeframe, str], FeatureValue] = {}
        self.regimes: dict[tuple[str, Timeframe, str, RegimeScope], RegimeObservation] = {}

    def cell(self, spec: FeatureColumn, instrument_id: str, session: Session) -> FeatureCell:
        key = (spec.source_instrument or instrument_id, spec.timeframe, spec.feature_id)
        row: FeatureValue | RegimeObservation | None
        value: str | float | None
        if spec.field == "value":
            row = self.values.get(key)
            if row is None:
                return FeatureCell(None, None, "missing")
            if row.status != FeatureStatus.VALID or row.value is None:
                return FeatureCell(None, row.effective_availability_time_utc, row.status.value)
            if not isfinite(row.value) or row.includes_estimated_inputs:
                return FeatureCell(None, row.effective_availability_time_utc, "invalid")
            value = row.value
        else:
            row = self.regimes.get((*key, RegimeScope(spec.regime_scope)))
            if row is None:
                return FeatureCell(None, None, "missing")
            evidence = getattr(row, f"{spec.field}_evidence")
            if evidence.quality != EvidenceQuality.SUFFICIENT or evidence.includes_estimated_inputs:
                return FeatureCell(
                    None,
                    row.effective_availability_time_utc,
                    evidence.quality.value if not evidence.includes_estimated_inputs else "invalid",
                )
            value = str(getattr(row, spec.field))
        available, close = row.effective_availability_time_utc, row.bar_close_time_utc
        if available is None or close is None or available > session.close or close > available:
            return FeatureCell(None, None, "unavailable")
        if session.close - close > timedelta(seconds=spec.max_age_seconds) or (
            spec.same_session and close.astimezone(IST).date() != session.date
        ):
            return FeatureCell(None, available, "stale")
        return FeatureCell(value, available, "valid")


def _remember[T: (FeatureValue, RegimeObservation), K](
    readings: dict[K, T], key: K, row: T
) -> None:
    previous = readings.get(key)
    if (
        previous is not None
        and previous.bar_close_time_utc is not None
        and (row.bar_close_time_utc is None or row.bar_close_time_utc < previous.bar_close_time_utc)
    ):
        return
    readings[key] = row


class _Assembly:
    def __init__(
        self,
        spec: DatasetSpec,
        design: Plan,
        registry: InstrumentRegistry,
        writers: Mapping[tuple[Partition, ArtifactKind], BatchWriter],
        eligible_universe: Mapping[date, frozenset[str]],
    ):
        self.spec, self.plan, self.registry, self.writers = spec, design, registry, writers
        self.eligible_universe = eligible_universe
        self.readings = _Readings()
        self.pending: deque[Candidate] = deque()
        self.daily: dict[int, dict[str, CandleObservation]] = {}
        self.index = {session.date: position for position, session in enumerate(design.sessions)}
        self.lookahead = (
            max(item.horizon_sessions for item in spec.labels) + spec.label_lag_sessions
        )
        self.feature_counts: dict[Partition, Counter[str]] = {
            part: Counter() for part in design.windows if part != Partition.HOLDOUT
        }
        self.label_counts: dict[Partition, dict[str, Counter[str]]] = {
            part: {item.name: Counter() for item in spec.labels} for part in self.feature_counts
        }
        self.all_eligible: Counter[Partition] = Counter()
        self.left = 0
        self.separation = 0

    def daily_bar(self, row: CandleObservation) -> None:
        if row.timeframe != Timeframe.D1 or row.instrument_id not in self.spec.instruments:
            return
        position = self.index.get(row.bar_close_time_utc.astimezone(IST).date())
        if position is None or position < self.left:
            return
        session = self.plan.sessions[position]
        if (row.bar_open_time_utc, row.bar_close_time_utc) != (session.opening, session.close):
            return
        bars = self.daily.setdefault(position, {})
        if row.instrument_id in bars:
            raise ValueError("Duplicate daily observation.")
        bars[row.instrument_id] = row

    def emit(self, index: int) -> None:
        partition = self.plan.membership[index]
        if partition is None:
            self.separation += len(self.spec.instruments)
            return
        session = self.plan.sessions[index]
        for instrument in sorted(self.spec.instruments):
            anchor = self.daily.get(index, {}).get(instrument)
            cells = [self.readings.cell(col, instrument, session) for col in self.spec.columns]
            reason: Exclusion | None = None
            if index < self.spec.warmup_sessions:
                reason = "warmup"
            elif (
                instrument not in self.eligible_universe[session.date]
                or self.registry.get(instrument).trading_status_on(
                    session.date, known_as_of_utc=session.close
                )
                != InstrumentTradingStatus.ACTIVE
            ):
                reason = "outside_as_of_universe"
            elif anchor is None:
                reason = "decision_close_unavailable"
            elif (
                any(cell.value is None for cell in cells)
                and self.spec.missing_features == "exclude"
            ):
                reason = "missing_feature"
            row_id = digest((instrument, session.close.isoformat()))
            candidate = Candidate(
                row_id, instrument, partition, index, session.close, anchor, reason
            )
            feature: dict[str, object] = {
                "row_id": row_id,
                "instrument_id": instrument,
                "session": session.date,
                "observation_at": anchor.bar_close_time_utc if anchor else None,
                "decision_at": session.close,
                "feature_exclusion": reason,
                "feature_eligible": reason is None,
            }
            for column, cell in zip(self.spec.columns, cells, strict=True):
                feature[f"f_{column.name}"] = cell.value
                feature[f"a_{column.name}"] = cell.available_at
                feature[f"s_{column.name}"] = cell.status
            self.writers[(partition, "features")].append(feature)
            if partition in self.feature_counts:
                self.feature_counts[partition][reason or "eligible"] += 1
            self.pending.append(candidate)

    def mature(self, index: int, *, drain: bool = False) -> None:
        while self.pending and (drain or self.pending[0].index + self.lookahead <= index):
            item = self.pending.popleft()
            valid = True
            for definition in self.spec.labels:
                outcome = self._target(item, definition)
                self.writers[(item.partition, "labels")].append(
                    {
                        "row_id": item.row_id,
                        "decision_at": item.decision,
                        "label_name": definition.name,
                        "entry_scaled": item.anchor.close_scaled if item.anchor else None,
                        "eligible": outcome.reason is None,
                        "exclusion": outcome.reason,
                        "outcome_at": outcome.outcome_at,
                        "label_available_at": outcome.available_at,
                        "reference_return": outcome.reference_return,
                        "target_class": outcome.target_class,
                        "event": outcome.event,
                    }
                )
                valid &= outcome.reason is None
                if item.partition in self.label_counts:
                    counts = self.label_counts[item.partition][definition.name]
                    counts[outcome.reason or "eligible"] += 1
                    if outcome.reason is None and outcome.target_class is not None:
                        counts[f"class:{outcome.target_class}"] += 1
            if valid and item.partition in self.feature_counts:
                self.all_eligible[item.partition] += 1
        keep_from = self.pending[0].index if self.pending else index + 1
        while self.left < keep_from:
            self.daily.pop(self.left, None)
            self.left += 1

    def _target(self, item: Candidate, definition: LabelSpec) -> LabelResult:
        if item.exclusion is not None or item.anchor is None:
            return LabelResult(reason=item.exclusion or "decision_close_unavailable")
        horizon = item.index + definition.horizon_sessions
        split_end = self.plan.last_index[item.partition]
        dataset_end = len(self.plan.sessions) - 1
        end = min(horizon, split_end)
        deadline = min(horizon + self.spec.label_lag_sessions, split_end)
        cutoff = self.plan.sessions[deadline].close
        future: list[CandleObservation | None] = []
        for offset in range(item.index + 1, end + 1):
            bar = self.daily.get(offset, {}).get(item.instrument_id)
            future.append(
                bar if bar is not None and bar.effective_availability_time_utc <= cutoff else None
            )
        result = label(definition, item.anchor, future, complete_horizon=horizon <= split_end)
        if split_end < dataset_end and (
            (horizon > split_end and result.reason == "incomplete_horizon")
            or (
                horizon + self.spec.label_lag_sessions > split_end
                and result.reason == "missing_candle"
            )
        ):
            return LabelResult(reason="purged_partition_cutoff")
        if result.available_at is not None and not next(
            purge_intervals(
                (
                    (
                        True,
                        OutcomeInterval(
                            observation_at=item.decision, outcome_available_at=result.available_at
                        ),
                    ),
                ),
                self.plan.windows[item.partition],
            ),
            False,
        ):
            return LabelResult(reason="purged_partition_cutoff")
        return result

    def summaries(self) -> tuple[PartitionSummary, ...]:
        return tuple(
            PartitionSummary(
                partition=part,
                window=window,
                candidates=self.writers[(part, "features")].rows,
                feature_eligible=self.feature_counts[part]["eligible"]
                if part in self.feature_counts
                else None,
                all_labels_eligible=self.all_eligible[part]
                if part in self.feature_counts
                else None,
                feature_exclusions={
                    key: count
                    for key, count in self.feature_counts[part].items()
                    if key != "eligible"
                }
                if part in self.feature_counts
                else None,
                label_counts={key: dict(value) for key, value in self.label_counts[part].items()}
                if part in self.label_counts
                else None,
            )
            for part, window in self.plan.windows.items()
        )


def _config(spec: DatasetSpec, design: Plan) -> BacktestConfig:
    timeframes = (
        {Timeframe.D1}
        | {item.timeframe for item in spec.feature_config.specs}
        | {item.alignment.timeframe for item in spec.feature_config.specs if item.alignment}
    )
    return BacktestConfig(
        strategy_id="offline_ml_observation_reader_v1",
        dataset_id=spec.dataset_id,
        dataset_version=spec.dataset_version,
        adjustment_status=spec.adjustment,
        instrument_ids=(*spec.instruments, *spec.context_instruments),
        timeframes=tuple(sorted(timeframes)),
        start_time_utc=design.sessions[0].opening,
        end_time_utc=design.sessions[-1].close,
        allow_synthetic_data=True,
        simulation_policy=BacktestSimulationPolicy(
            availability_policy=AvailabilityPolicy.OBSERVED_ONLY,
            session_filter_policy=SessionFilterPolicy.INCLUDE_SPECIAL_SESSIONS,
        ),
        features=spec.feature_config,
    )


def _stream(
    assembly: _Assembly, engine: FeatureEngine, files: list[str], config: BacktestConfig
) -> None:
    counter = ReplayCounters()
    design = assembly.plan
    with closing(
        iter_chronological_batches(
            file_paths=files,
            config=config,
            calendar=design.calendar,
            counters=counter,
            point_in_time_sessions=True,
        )
    ) as batches:
        batch = next(batches, None)
        for index, session in enumerate(design.sessions):
            while batch is not None and batch.decision_time_utc <= session.close:
                view = engine.advance_view(batch)
                for row in view.values:
                    _remember(
                        assembly.readings.values,
                        (row.instrument_id, row.timeframe, row.feature_id),
                        row,
                    )
                for regime in view.regimes:
                    _remember(
                        assembly.readings.regimes,
                        (regime.instrument_id, regime.timeframe, regime.regime_id, regime.scope),
                        regime,
                    )
                for observed in batch.observations:
                    assembly.daily_bar(observed)
                batch = next(batches, None)
            assembly.emit(index)
            assembly.mature(index)
        assembly.mature(len(design.sessions) - 1, drain=True)


def build(
    spec: DatasetSpec,
    *,
    warehouse: HistoricalWarehouse,
    calendar: ExchangeCalendar,
    registry: InstrumentRegistry,
    actions: CorporateActionLedger,
    output: Path,
    reference_repository: ReferenceDataRepository | None = None,
) -> tuple[Path, DatasetManifest]:
    """Write verified artifacts from sealed, standalone synthetic observations."""
    design = plan(spec, calendar)
    config = _config(spec, design)
    if digest(registry.to_canonical_json()) != spec.instruments_sha256 or actions.latest_records():
        raise ValueError("Require pinned instrument records and an empty synthetic action ledger.")
    for instrument in config.instrument_ids:
        registry.get(instrument)
    catalog = warehouse.catalog
    snapshot = catalog.get_dataset_snapshot(spec.dataset_id, spec.dataset_version)
    if (
        snapshot is None
        or snapshot.source != "synthetic"
        or snapshot.parent_version is not None
        or snapshot.snapshot_digest != spec.dataset_sha256
        or snapshot.manifest_count > 8192
    ):
        raise ValueError("Require a pinned standalone synthetic snapshot.")
    manifests = catalog.list_manifests(
        dataset_id=spec.dataset_id, dataset_version=spec.dataset_version
    )
    if (
        not manifests
        or any(row.source != "synthetic" for row in manifests)
        or sum(row.row_count for row in manifests) > 500_000
    ):
        raise ValueError("Require bounded synthetic candle manifests.")
    ref, _, files = validate_replay_dataset_and_files(warehouse, config, calendar=design.calendar)
    universe = resolve_universe(
        config.model_copy(update={"universe_selection": spec.universe}),
        instruments=spec.instruments,
        snapshot_id=ref.reference_snapshot_id,
        repository=reference_repository,
        synthetic=True,
    )
    if universe.reference_content_sha256 != spec.reference_sha256:
        raise ValueError("Constituent reference digest mismatch.")
    if ref.reference_snapshot_id is not None and spec.universe is None:
        raise ValueError("A reference-linked snapshot requires pinned as-of universe evidence.")
    eligible = _universe_membership(spec, design, reference_repository)
    implementation = resolve_source_identity()
    engine = FeatureEngine(
        config=spec.feature_config,
        calendar=design.calendar,
        source=FeatureSource(
            dataset_id=spec.dataset_id,
            dataset_version=spec.dataset_version,
            snapshot_digest=spec.dataset_sha256,
            provider=ref.source,
            adjustment_status=spec.adjustment,
            input_policy_digest=config.config_digest(),
            implementation_digest=digest(
                {
                    "source": implementation.model_dump(mode="json"),
                    "writer": {pkg: version(pkg) for pkg in ("pyarrow", "duckdb", "polars")},
                }
            ),
            instrument_ids=config.instrument_ids,
            start_time_utc=config.start_time_utc,
            end_time_utc=config.end_time_utc,
        ),
    )
    return _publish(
        spec, design, registry, output, engine, config, files, universe, implementation, eligible
    )


def _universe_membership(
    spec: DatasetSpec,
    design: Plan,
    repository: ReferenceDataRepository | None,
) -> dict[date, frozenset[str]]:
    cohort = frozenset(spec.instruments)
    selection = spec.universe
    if selection is None:
        return {session.date: cohort for session in design.sessions}
    if repository is None:
        raise ValueError("Reference-backed cohort requires its pinned repository.")
    snapshot, constituents = repository.verify_constituent_snapshot(selection.reference_snapshot_id)
    if snapshot.content_fingerprint_sha256 != spec.reference_sha256:
        raise ValueError("Constituent reference digest mismatch.")
    result = {}
    for session in design.sessions:
        covered = [
            window
            for window in constituents.coverage_known_as_of(session.close)
            if window.index_id == selection.index_id
            and window.coverage_from <= session.date <= window.coverage_to
        ]
        if not covered or any(not window.is_complete for window in covered):
            raise ValueError("Point-in-time universe coverage is incomplete.")
        members = frozenset(
            row.instrument_id
            for row in constituents.records_known_as_of(session.close)
            if row.index_id == selection.index_id
            and row.covers_date(session.date)
            and row.availability_source.value == "OBSERVED"
            and row.availability_time_utc is not None
            and (
                row.announcement_time_utc is None
                or row.announcement_time_utc <= row.availability_time_utc
            )
        )
        result[session.date] = members & cohort
    return result


def _publish(
    spec: DatasetSpec,
    design: Plan,
    registry: InstrumentRegistry,
    output: Path,
    engine: FeatureEngine,
    config: BacktestConfig,
    files: list[str],
    universe: UniverseProvenance,
    implementation: SourceIdentityRecord,
    eligible_universe: Mapping[date, frozenset[str]],
) -> tuple[Path, DatasetManifest]:
    output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".ml-stage-", dir=output) as stage:
        folder = Path(stage) / "build"
        folder.mkdir()
        schema = feature_schema(spec)
        writers: dict[tuple[Partition, ArtifactKind], BatchWriter] = {}
        schemas: tuple[tuple[ArtifactKind, pa.Schema], ...] = (
            ("features", schema),
            ("labels", LABEL_SCHEMA),
        )
        with ExitStack() as resources:
            for partition in design.windows:
                for kind, arrow_schema in schemas:
                    writer = BatchWriter(folder / f"{kind}-{partition}.parquet", arrow_schema, 1024)
                    resources.callback(writer.close)
                    writers[(partition, kind)] = writer
            assembly = _Assembly(spec, design, registry, writers, eligible_universe)
            _stream(assembly, engine, files, config)
        artifacts = tuple(
            Artifact(
                kind=kind,
                partition=part,
                rows=writer.rows,
                sha256=_sha256_file(folder / f"{kind}-{part}.parquet"),
            )
            for (part, kind), writer in writers.items()
        )
        manifest = DatasetManifest(
            spec=spec,
            source=implementation,
            features=engine.manifest,
            universe=universe,
            feature_schema_sha256=digest(str(schema)),
            label_schema_sha256=digest(str(LABEL_SCHEMA)),
            labels_sha256=digest([item.model_dump(mode="json") for item in spec.labels]),
            partitions=assembly.summaries(),
            separation_candidates=assembly.separation,
            artifacts=artifacts,
        )
        (folder / "manifest.json").write_text(manifest.model_dump_json(indent=2))
        staged = Path(stage) / manifest.dataset_id
        folder.rename(staged)
        verify(staged)
        target = output / manifest.dataset_id
        try:
            os.rename(staged, target)
        except OSError:
            if not target.is_dir():
                raise
            return target, verify(target)
        return target, manifest
