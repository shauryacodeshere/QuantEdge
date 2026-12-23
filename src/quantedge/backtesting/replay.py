"""Bounded-memory chronological warehouse replay and time-bounded strategy context."""

from __future__ import annotations

from collections import deque
from collections.abc import Generator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

import duckdb

from quantedge.backtesting.contracts import (
    AvailabilityPolicy,
    BacktestConfig,
    DatasetSnapshotRef,
    ResearchRunMode,
    SessionFilterPolicy,
    validate_authoritative_accounting_policy,
    validate_authoritative_execution_policy,
)
from quantedge.backtesting.exceptions import (
    BacktestConfigError,
    BacktestDataError,
    BacktestGovernanceError,
    BacktestLookaheadError,
)
from quantedge.features.output import FeatureView
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    CalendarDayStatus,
    DataQualityFlag,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    SessionType,
    Timeframe,
)
from quantedge.market_data.strategy_metadata import (
    StrategyInstrumentMetadata,
    project_strategy_instrument,
)
from quantedge.storage import (
    DatasetHealthState,
    DatasetLifecycleState,
    GovernanceStatus,
    HistoricalWarehouse,
    PublicationState,
    WarehouseCorruptionError,
    WarehouseQueryError,
    resolve_safe_path,
)
from quantedge.strategies.delivery import DeliveryView
from quantedge.strategies.intraday import IntradayView

_TIMEFRAME_ORDER = {
    Timeframe.M1.value: 1,
    Timeframe.M5.value: 2,
    Timeframe.M15.value: 3,
    Timeframe.M30.value: 4,
    Timeframe.M60.value: 5,
    Timeframe.D1.value: 6,
}

from quantedge.strategies import CandleObservation, ObservationBatch, PortfolioView  # noqa: E402


class TimeBoundedStrategyContext:
    """Strict causal read-only context preventing access to future bars or warehouse APIs."""

    def __init__(
        self,
        *,
        strategy_id: str,
        tracked_instruments: tuple[str, ...],
        max_history_window: int | None,
        registry: InstrumentRegistry | None = None,
        point_in_time_metadata: bool = True,
    ) -> None:
        self._strategy_id = strategy_id
        self._tracked_instruments = tracked_instruments
        self._max_history_window = max_history_window
        if not point_in_time_metadata:
            raise BacktestConfigError(
                "Historical strategy metadata requires point-in-time projection."
            )
        self._instrument_map: dict[str, Instrument] = (
            {inst.instrument_id: inst for inst in registry.list_instruments()}
            if registry is not None
            else {}
        )
        self._history: dict[tuple[str, Timeframe], deque[CandleObservation]] = {}
        self._current_time_utc: datetime | None = None
        self._earliest_executable_time_utc: datetime | None = None
        self._is_warmup = False
        self._feature_view: FeatureView | None = None
        self._intraday_view: IntradayView | None = None
        self._delivery_view: DeliveryView | None = None
        self._portfolio_snapshot: PortfolioView | None = None
        self._total_buffer_items = 0
        self.peak_buffer_items = 0

    @property
    def strategy_id(self) -> str:
        return self._strategy_id

    @property
    def current_time_utc(self) -> datetime:
        if self._current_time_utc is None:
            raise BacktestLookaheadError("StrategyContext accessed before simulation clock start.")
        return self._current_time_utc

    @property
    def earliest_executable_time_utc(self) -> datetime:
        if self._earliest_executable_time_utc is None:
            raise BacktestLookaheadError("StrategyContext accessed before simulation clock start.")
        return self._earliest_executable_time_utc

    @property
    def is_warmup(self) -> bool:
        return self._is_warmup

    @property
    def tracked_instruments(self) -> tuple[str, ...]:
        return self._tracked_instruments

    @property
    def portfolio_snapshot(self) -> PortfolioView | None:
        """Return causal read-only portfolio view strictly `<= current_time_utc`, or None."""
        return self._portfolio_snapshot

    @property
    def feature_view(self) -> FeatureView | None:
        return self._feature_view

    @property
    def intraday_view(self) -> IntradayView | None:
        return self._intraday_view

    @property
    def delivery_view(self) -> DeliveryView | None:
        return self._delivery_view

    def begin_tick(
        self,
        *,
        decision_time_utc: datetime,
        earliest_executable_time_utc: datetime,
        is_warmup: bool,
        observations: tuple[CandleObservation, ...],
        portfolio_snapshot: PortfolioView | None = None,
        feature_view: FeatureView | None = None,
        intraday_view: IntradayView | None = None,
        delivery_view: DeliveryView | None = None,
    ) -> None:
        """Commit observations and portfolio view whose timestamps are `<= decision_time_utc`."""
        self._current_time_utc = decision_time_utc
        self._earliest_executable_time_utc = earliest_executable_time_utc
        self._is_warmup = is_warmup
        if portfolio_snapshot is not None and portfolio_snapshot.as_of_utc > decision_time_utc:
            raise BacktestLookaheadError(
                f"Future portfolio snapshot (as_of={portfolio_snapshot.as_of_utc.isoformat()}) "
                f"blocked at decision_time={decision_time_utc.isoformat()}."
            )
        self._portfolio_snapshot = portfolio_snapshot
        if feature_view is not None and feature_view.decision_time_utc != decision_time_utc:
            raise BacktestLookaheadError("Feature view does not match current replay decision.")
        self._feature_view = feature_view
        self._intraday_view = intraday_view
        self._delivery_view = delivery_view

        for obs in observations:
            if obs.effective_availability_time_utc > decision_time_utc:
                raise BacktestLookaheadError(
                    f"Future observation {obs.instrument_id} {obs.timeframe.value} "
                    f"(avail={obs.effective_availability_time_utc.isoformat()}) blocked at "
                    f"decision_time={decision_time_utc.isoformat()}."
                )
            key = (obs.instrument_id, obs.timeframe)
            buf = self._history.get(key)
            if buf is None:
                buf = deque(maxlen=self._max_history_window)
                self._history[key] = buf
            prior_len = len(buf)
            buf.append(obs)
            self._total_buffer_items += len(buf) - prior_len
            if self._total_buffer_items > self.peak_buffer_items:
                self.peak_buffer_items = self._total_buffer_items

    def get_history(
        self,
        instrument_id: str,
        timeframe: Timeframe,
        *,
        limit: int | None = None,
    ) -> tuple[CandleObservation, ...]:
        now_utc = self.current_time_utc
        buf = self._history.get((instrument_id, timeframe))
        if not buf:
            return ()
        if limit is not None:
            if limit <= 0:
                return ()
            items = list(buf)[-limit:]
        else:
            items = list(buf)
        for item in items:
            if item.effective_availability_time_utc > now_utc:
                raise BacktestLookaheadError(
                    f"History leak detected for {instrument_id}: "
                    f"{item.effective_availability_time_utc.isoformat()} > {now_utc.isoformat()}."
                )
        return tuple(items)

    def get_latest(self, instrument_id: str, timeframe: Timeframe) -> CandleObservation | None:
        buf = self._history.get((instrument_id, timeframe))
        if not buf:
            return None
        latest = buf[-1]
        if latest.effective_availability_time_utc > self.current_time_utc:
            raise BacktestLookaheadError(
                f"Latest bar leak detected for {instrument_id} {timeframe.value}."
            )
        return latest

    def get_instrument_metadata(self, instrument_id: str) -> StrategyInstrumentMetadata | None:
        if instrument_id not in self._tracked_instruments:
            return None
        instrument = self._instrument_map.get(instrument_id)
        return (
            None
            if instrument is None
            else project_strategy_instrument(instrument, self.current_time_utc)
        )


def strategy_configuration_registry(
    registry: InstrumentRegistry | None, *, instruments: tuple[str, ...], at: datetime
) -> InstrumentRegistry | None:
    """Limit configuration callbacks to visible opening specifications and stable identity."""
    if registry is None:
        return None
    projected = []
    for name in instruments:
        instrument = registry.find(name)
        if instrument is None:
            continue
        view = project_strategy_instrument(instrument, at)
        if view is None:
            continue
        identity = instrument.model_dump(
            include={
                "schema_version",
                "instrument_id",
                "instrument_type",
                "exchange",
                "segment",
                "currency",
                "underlying_id",
                "expiry_date",
                "strike_price",
                "option_type",
                "exercise_style",
                "settlement_type",
            }
        )
        projected.append(
            Instrument.model_validate(
                identity
                | {
                    "symbol": view.symbol,
                    "listing_date": view.listing_date,
                    "delisting_date": view.delisting_date,
                    "specifications": view.specifications,
                }
            )
        )
    return InstrumentRegistry.from_instruments(projected)


@dataclass(slots=True)
class ReplayCounters:
    """Mutable internal counters accumulated during bounded replay streaming."""

    observations_read: int = 0
    observations_dispatched: int = 0
    observations_filtered_post_close: int = 0
    observations_filtered_session: int = 0
    gaps_detected_count: int = 0
    special_session_observations: int = 0
    unknown_availability_count: int = 0
    _prev_close_by_key: dict[tuple[str, Timeframe], datetime] = field(default_factory=dict)


def validate_replay_dataset_and_files(
    warehouse: HistoricalWarehouse,
    config: BacktestConfig,
    *,
    calendar: ExchangeCalendar | None = None,
) -> tuple[DatasetSnapshotRef, GovernanceStatus, list[str]]:
    """Verify sealed, healthy snapshot, governance rules, and target Parquet file integrity."""
    catalog = warehouse.catalog
    snap = catalog.get_dataset_snapshot(config.dataset_id, config.dataset_version)
    if snap is None:
        raise BacktestDataError(
            f"Dataset {config.dataset_id!r} version {config.dataset_version!r} does not exist."
        )
    if snap.health_state != DatasetHealthState.HEALTHY:
        raise BacktestDataError(
            f"Dataset {config.dataset_id!r}@{config.dataset_version!r} is "
            f"{snap.health_state.value}; resolve warehouse integrity failures before replay."
        )
    if snap.lifecycle_state != DatasetLifecycleState.SEALED:
        raise BacktestDataError(
            f"Backtest replay requires a SEALED snapshot; {config.dataset_id!r}@"
            f"{config.dataset_version!r} is {snap.lifecycle_state.value}."
        )
    if snap.snapshot_digest is None:
        raise BacktestDataError("Sealed snapshot is missing deterministic snapshot_digest.")
    if catalog.list_staging_batches(
        dataset_id=config.dataset_id, dataset_version=config.dataset_version
    ):
        raise BacktestDataError(
            f"Dataset {config.dataset_id!r}@{config.dataset_version!r} has unrecovered "
            "STAGING batches; run recover_interrupted_writes() before replay."
        )
    if snap.adjustment_status != config.adjustment_status:
        raise BacktestDataError(
            f"Config adjustment_status={config.adjustment_status.value!r} does not match "
            f"dataset adjustment_status={snap.adjustment_status.value!r}."
        )

    gov = catalog.get_dataset_governance(config.dataset_id, config.dataset_version)
    eff_gov = gov or GovernanceStatus()

    if config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST:
        from quantedge.storage import IntegrityCheckMode

        if config.allow_synthetic_data:
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST strictly forbids allow_synthetic_data=True."
            )
        if config.simulation_policy.allow_unknown_availability:
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST strictly forbids allow_unknown_availability=True."
            )
        if (
            not config.simulation_policy.require_verified_calendar
            or config.simulation_policy.session_filter_policy
            == SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR
        ):
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST requires verified calendar enforcement."
            )
        if not config.simulation_policy.exclude_post_close:
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST requires exclude_post_close=True."
            )
        if config.integrity_mode != IntegrityCheckMode.CHECKSUM:
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST requires integrity_mode=CHECKSUM."
            )
        if config.execution_policy is not None:
            reason = validate_authoritative_execution_policy(config.execution_policy)
            if reason is not None:
                raise BacktestGovernanceError(reason)
        if config.accounting_policy is not None:
            acct_reason = validate_authoritative_accounting_policy(
                accounting_policy=config.accounting_policy,
                fee_schedules=config.fee_schedules,
                adjustment_status=config.adjustment_status,
                start_time_utc=config.start_time_utc,
                end_time_utc=config.end_time_utc,
            )
            if acct_reason is not None:
                raise BacktestGovernanceError(acct_reason)

    if eff_gov.contains_synthetic_reference_data:
        if config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST:
            raise BacktestGovernanceError(
                "Synthetic/unverified dataset cannot be replayed in AUTHORITATIVE_BACKTEST mode."
            )
        if not config.allow_synthetic_data:
            raise BacktestGovernanceError(
                "Dataset contains synthetic/unverified reference data; set "
                "allow_synthetic_data=True in exploratory or diagnostic mode."
            )
    elif config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST and not (
        eff_gov.fyers_licensing_verified
        and eff_gov.official_nse_calendar_verified
        and eff_gov.historical_constituents_verified
        and eff_gov.reference_snapshot_id is not None
    ):
        raise BacktestGovernanceError(
            "AUTHORITATIVE_BACKTEST blocked: dataset lacks verified licensing, official NSE "
            "calendar coverage, historical constituents, or reference snapshot linkage."
        )

    if config.simulation_policy.require_verified_calendar and calendar is None:
        raise BacktestGovernanceError(
            "simulation_policy.require_verified_calendar=True requires an explicit "
            "ExchangeCalendar (no implicit weekday assumptions)."
        )

    manifests_by_id: dict[str, Any] = {}
    for tf in config.timeframes:
        found = catalog.list_committed_for_query(
            dataset_id=config.dataset_id,
            dataset_version=config.dataset_version,
            timeframe=tf,
            adjustment_status=config.adjustment_status,
            instrument_ids=config.instrument_ids,
            start_time_utc=config.start_time_utc,
            end_time_utc=config.end_time_utc,
            time_bound_column="bar_open_time",
        )
        for m in found:
            manifests_by_id[m.file_id] = m

    ordered_manifests = [manifests_by_id[k] for k in sorted(manifests_by_id.keys())]
    if ordered_manifests:
        try:
            file_paths = warehouse._verify_query_target_files(
                ordered_manifests, integrity_mode=config.integrity_mode
            )
        except (WarehouseCorruptionError, WarehouseQueryError) as exc:
            raise BacktestDataError(f"Warehouse integrity check failed: {exc}") from exc
    else:
        file_paths = []
        # Confirm committed manifests on disk still pass existence check
        all_ds_manifests = catalog.list_manifests(
            dataset_id=config.dataset_id,
            dataset_version=config.dataset_version,
            publication_states=(PublicationState.COMMITTED,),
        )
        root = warehouse.config.warehouse_root.resolve()
        for m in all_ds_manifests:
            target = resolve_safe_path(root, *m.relative_path.split("/"))
            if not target.is_file():
                raise BacktestDataError(f"Committed manifest missing on disk: {m.relative_path!r}.")

    dataset_ref = DatasetSnapshotRef(
        dataset_id=snap.dataset_id,
        dataset_version=snap.dataset_version,
        snapshot_digest=snap.snapshot_digest,
        lifecycle_state=snap.lifecycle_state,
        health_state=snap.health_state,
        source=snap.source,
        adjustment_status=snap.adjustment_status,
        reference_snapshot_id=eff_gov.reference_snapshot_id,
        contains_synthetic_reference_data=eff_gov.contains_synthetic_reference_data,
    )
    return dataset_ref, eff_gov, file_paths


_IST_OFFSET_US = 19_800_000_000
_US_PER_DAY = 86_400_000_000


class _SessionFilterHelper:
    """Per-date memoized ExchangeCalendar classifier avoiding per-row ZoneInfo overhead."""

    def __init__(
        self,
        *,
        calendar: ExchangeCalendar | None,
        policy: SessionFilterPolicy,
        exclude_post_close: bool,
    ) -> None:
        self._calendar = calendar
        self._policy = policy
        self._exclude_post_close = exclude_post_close
        # Maps IST day index `(open_us + 19_800_000_000) // 86_400_000_000` -> precomputed bounds
        self._day_cache: dict[
            int,
            tuple[
                date,
                bool,  # is_trading_day
                bool,  # is_special_session_day
                tuple[tuple[int, int], ...],  # segment (open_us, close_us) bounds
                int,  # outer_close_us
                int,  # post_close_limit_us
            ],
        ] = {}
        self._cache_key_as_of: dict[int, datetime | None] = {}
        self._post_close_flag = DataQualityFlag.POST_CLOSE_SESSION.value

    def _get_day_info(
        self, day_idx: int, bar_open_utc: datetime, known_as_of_utc: datetime | None
    ) -> tuple[date, bool, bool, tuple[tuple[int, int], ...], int, int]:
        cached = self._day_cache.get(day_idx)
        if cached is not None and self._cache_key_as_of[day_idx] == known_as_of_utc:
            return cached
        if self._calendar is None:
            raise BacktestDataError("SessionFilterHelper requires calendar for _get_day_info.")
        trading_d = bar_open_utc.astimezone(IST).date()
        cov = self._calendar.describe_date_as_of(trading_d, known_as_of_utc=known_as_of_utc)
        self._cache_key_as_of[day_idx] = known_as_of_utc
        info: tuple[date, bool, bool, tuple[tuple[int, int], ...], int, int]
        if cov.status == CalendarDayStatus.MISSING_CALENDAR_COVERAGE:
            if self._policy == SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR:
                info = (trading_d, True, False, (), 0, 0)
                self._day_cache[day_idx] = info
                return info
            raise BacktestGovernanceError(
                f"Calendar lacks verified coverage for {trading_d.isoformat()}."
            )
        if not cov.is_trading_day or cov.entry is None or cov.entry.session is None:
            info = (trading_d, False, False, (), 0, 0)
            self._day_cache[day_idx] = info
            return info

        sess = cov.entry.session
        segs_us = tuple(
            (int(so.timestamp() * 1_000_000), int(sc.timestamp() * 1_000_000))
            for so, sc in sess.segment_bounds_utc(trading_d)
        )
        _, outer_close = sess.bounds_utc(trading_d)
        outer_close_us = int(outer_close.timestamp() * 1_000_000)
        post_limit_us = outer_close_us + 15 * 60 * 1_000_000
        is_special = sess.session_type != SessionType.REGULAR
        info = (trading_d, True, is_special, segs_us, outer_close_us, post_limit_us)
        self._day_cache[day_idx] = info
        return info

    def classify_bar_us(
        self,
        *,
        open_us: int,
        close_us: int,
        bar_open_utc: datetime,
        quality_flags: tuple[str, ...],
        known_as_of_utc: datetime | None = None,
    ) -> tuple[date | None, bool, bool, bool]:
        """Return `(ist_trading_date, keep_bar, is_post_close_filtered, is_special_session)`."""
        if DataQualityFlag.UNRESOLVED_CLOSING_AUCTION.value in quality_flags:
            return None, False, True, False
        if self._exclude_post_close and self._post_close_flag in quality_flags:
            return None, False, True, False

        if self._calendar is None:
            return None, True, False, False

        day_idx = (open_us + _IST_OFFSET_US) // _US_PER_DAY
        trading_d, is_trading, is_special, segs_us, outer_close_us, post_limit_us = (
            self._get_day_info(day_idx, bar_open_utc, known_as_of_utc)
        )
        if (
            not segs_us
            and is_trading
            and (self._policy == SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR)
        ):
            return trading_d, True, False, False
        if not is_trading:
            return trading_d, False, False, False

        in_segment = False
        for seg_open_us, seg_close_us in segs_us:
            if open_us >= seg_open_us and close_us <= seg_close_us:
                in_segment = True
                break

        if in_segment:
            if not is_special:
                return trading_d, True, False, False
            if self._policy == SessionFilterPolicy.INCLUDE_SPECIAL_SESSIONS:
                return trading_d, True, False, True
            return trading_d, False, False, False

        if open_us >= outer_close_us and close_us <= post_limit_us:
            if self._exclude_post_close:
                return trading_d, False, True, False
            return trading_d, True, False, False

        return trading_d, False, False, False


def _epoch_us_to_utc(epoch_us: int) -> datetime:
    sec, rem_us = divmod(epoch_us, 1_000_000)
    return datetime.fromtimestamp(sec, tz=UTC).replace(microsecond=rem_us)


def iter_chronological_batches(
    *,
    file_paths: list[str],
    config: BacktestConfig,
    calendar: ExchangeCalendar | None,
    counters: ReplayCounters,
    point_in_time_sessions: bool = False,
) -> Generator[ObservationBatch, None, None]:
    """Stream simultaneous causal `ObservationBatch` groups chronologically from DuckDB."""
    if not file_paths:
        return

    policy = config.simulation_policy
    delay_us = int(policy.estimated_availability_delay_seconds) * 1_000_000
    exec_delay = timedelta(seconds=policy.execution_timing.execution_delay_seconds)
    start_us = int(config.start_time_utc.timestamp() * 1_000_000)
    end_us = int(config.end_time_utc.timestamp() * 1_000_000)
    cutoff_us = (
        int(config.warmup_until_utc.timestamp() * 1_000_000) if config.warmup_until_utc else None
    )
    inst_list = list(config.instrument_ids)
    tf_list = [tf.value for tf in config.timeframes]

    sql = (
        "SELECT "
        "  instrument_id, timeframe, "
        "  epoch_us(bar_open_time) AS open_us, "
        "  epoch_us(bar_close_time) AS close_us, "
        "  epoch_us(event_time) AS event_us, "
        "  epoch_us(availability_time) AS avail_us, "
        "  availability_source, "
        "  CASE "
        "    WHEN availability_time IS NULL THEN epoch_us(bar_close_time) "
        "    ELSE GREATEST(epoch_us(availability_time), epoch_us(bar_close_time)) + "
        "      (CASE WHEN availability_source = 'ESTIMATED_RULE' "
        "       THEN ?::BIGINT ELSE 0::BIGINT END) "
        "  END AS eff_avail_us, "
        "  source, adjustment_status, "
        "  open, high, low, close, volume, is_complete, "
        "  quality_flags "
        "FROM read_parquet(?) "
        "WHERE list_contains(CAST(? AS VARCHAR[]), instrument_id) "
        "  AND list_contains(CAST(? AS VARCHAR[]), timeframe) "
        "  AND epoch_us(bar_open_time) >= ? "
        "  AND epoch_us(bar_close_time) <= ? "
        "ORDER BY eff_avail_us ASC, "
        "  CASE timeframe "
        "    WHEN '1m' THEN 1 WHEN '5m' THEN 2 WHEN '15m' THEN 3 "
        "    WHEN '30m' THEN 4 WHEN '60m' THEN 5 WHEN '1d' THEN 6 ELSE 99 END ASC, "
        "  close_us ASC, open_us ASC, instrument_id ASC"
    )

    session_helper = _SessionFilterHelper(
        calendar=calendar,
        policy=policy.session_filter_policy,
        exclude_post_close=policy.exclude_post_close,
    )

    tf_map = {t.value: t for t in Timeframe}
    avail_map = {a.value: a for a in AvailabilitySource}
    adj_map = {a.value: a for a in AdjustmentStatus}
    dt_cache: dict[int, datetime] = {}
    prev_day_map: dict[tuple[str, str], tuple[int, int]] = {}

    def _cached_utc(us_val: int) -> datetime:
        dt = dt_cache.get(us_val)
        if dt is None:
            if len(dt_cache) > 120_000:
                dt_cache.clear()
            dt = _epoch_us_to_utc(us_val)
            dt_cache[us_val] = dt
        return dt

    conn = duckdb.connect(database=":memory:")
    seq = 0
    pending_eff_us: int | None = None
    pending_group: list[CandleObservation] = []

    try:
        conn.execute(f"SET memory_limit = '{config.duckdb_memory_limit_mb}MB'")
        conn.execute("SET threads = 2")
        conn.execute("SET TimeZone = 'UTC'")

        reader = conn.execute(
            sql, [delay_us, file_paths, inst_list, tf_list, start_us, end_us]
        ).to_arrow_reader(batch_size=config.replay_batch_size)

        for arrow_batch in reader:
            cols = [arrow_batch.column(i).to_pylist() for i in range(17)]
            for (
                inst_id,
                tf_str,
                open_us,
                close_us,
                event_us,
                avail_us,
                avail_src_str,
                eff_avail_us,
                src_str,
                adj_str,
                o_px,
                h_px,
                l_px,
                c_px,
                vol_val,
                is_comp,
                qf_list,
            ) in zip(*cols, strict=True):
                counters.observations_read += 1
                avail_src = avail_map[avail_src_str]

                if avail_us is None or avail_src == AvailabilitySource.UNKNOWN:
                    counters.unknown_availability_count += 1
                    if (
                        config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
                        or not policy.allow_unknown_availability
                    ):
                        raise BacktestLookaheadError(
                            f"Unknown availability_time encountered for {inst_id} {tf_str}; "
                            "fail-closed policy rejects observations without causal timing."
                        )
                elif policy.availability_policy == AvailabilityPolicy.OBSERVED_ONLY and (
                    avail_src != AvailabilitySource.OBSERVED
                ):
                    raise BacktestLookaheadError(
                        f"OBSERVED_ONLY policy rejected {avail_src.value} candle for {inst_id}."
                    )

                if avail_us is not None and avail_us < close_us:
                    raise BacktestLookaheadError(
                        f"Causal violation in dataset: availability_time < bar_close_time "
                        f"for {inst_id} {tf_str}."
                    )
                if eff_avail_us > end_us or (
                    cutoff_us is not None and open_us < cutoff_us <= eff_avail_us
                ):
                    continue

                open_dt = _cached_utc(open_us)
                qf_tuple = tuple(sorted(qf_list)) if len(qf_list) > 1 else tuple(qf_list)

                _, keep, post_close_filtered, is_special = session_helper.classify_bar_us(
                    open_us=open_us,
                    close_us=close_us,
                    bar_open_utc=open_dt,
                    quality_flags=qf_tuple,
                    known_as_of_utc=_cached_utc(eff_avail_us)
                    if config.features or point_in_time_sessions
                    else None,
                )
                if not keep:
                    if post_close_filtered:
                        counters.observations_filtered_post_close += 1
                    else:
                        counters.observations_filtered_session += 1
                    continue

                if is_special:
                    counters.special_session_observations += 1

                if tf_str != "1d":
                    day_idx = (open_us + _IST_OFFSET_US) // _US_PER_DAY
                    gk = (inst_id, tf_str)
                    prev = prev_day_map.get(gk)
                    if prev is not None and prev[0] == day_idx and open_us > prev[1]:
                        counters.gaps_detected_count += 1
                    prev_day_map[gk] = (day_idx, close_us)

                close_dt = _cached_utc(close_us)
                event_dt = close_dt if event_us == close_us else _cached_utc(event_us)
                avail_dt = (
                    None
                    if avail_us is None
                    else (close_dt if avail_us == close_us else _cached_utc(avail_us))
                )
                eff_avail_dt = close_dt if eff_avail_us == close_us else _cached_utc(eff_avail_us)

                seq += 1
                obs = CandleObservation(
                    instrument_id=inst_id,
                    timeframe=tf_map[tf_str],
                    bar_open_time_utc=open_dt,
                    bar_close_time_utc=close_dt,
                    event_time_utc=event_dt,
                    availability_time_utc=avail_dt,
                    availability_source=avail_src,
                    effective_availability_time_utc=eff_avail_dt,
                    source=src_str,
                    adjustment_status=adj_map[adj_str],
                    open_scaled=o_px,
                    high_scaled=h_px,
                    low_scaled=l_px,
                    close_scaled=c_px,
                    volume=vol_val,
                    is_complete=bool(is_comp),
                    quality_flags=qf_tuple,
                    sequence_number=seq,
                )

                if pending_eff_us is None:
                    pending_eff_us = eff_avail_us
                    pending_group.append(obs)
                elif eff_avail_us == pending_eff_us:
                    pending_group.append(obs)
                else:
                    dec_dt = pending_group[0].effective_availability_time_utc
                    counters.observations_dispatched += len(pending_group)
                    yield ObservationBatch(
                        decision_time_utc=dec_dt,
                        earliest_executable_time_utc=dec_dt + exec_delay,
                        is_warmup=False,
                        observations=tuple(pending_group),
                    )
                    pending_group.clear()
                    pending_eff_us = eff_avail_us
                    pending_group.append(obs)

        if pending_group:
            dec_dt = pending_group[0].effective_availability_time_utc
            counters.observations_dispatched += len(pending_group)
            yield ObservationBatch(
                decision_time_utc=dec_dt,
                earliest_executable_time_utc=dec_dt + exec_delay,
                is_warmup=False,
                observations=tuple(pending_group),
            )
    except duckdb.Error as exc:
        raise BacktestDataError(f"DuckDB chronological replay failed: {exc}") from exc
    finally:
        conn.close()
