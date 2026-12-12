"""Bounded-memory exact-interval reconciliation across Silver, Quarantine, Jobs & Reference."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from quantedge.ingestion.job_store import SQLiteJobStore
from quantedge.ingestion.jobs import IngestionJobRecord, JobStatus
from quantedge.market_data.candles import AdjustmentStatus, DataQualityFlag
from quantedge.market_data.registry import InstrumentRegistry
from quantedge.market_data.sessions import IST, ExchangeCalendar, Timeframe
from quantedge.quality.contracts import (
    QUALITY_REPORT_SCHEMA_VERSION,
    READINESS_POLICY_VERSION,
    DatasetQualityMetrics,
    DatasetReconciliationReport,
    IngestionJobEvidenceRecord,
    InstrumentQualityMetrics,
    IntervalClassification,
    MissingCauseCategory,
    MissingIntervalDiagnostic,
    SessionQualityMetrics,
)
from quantedge.quality.exceptions import QualityConfigurationError, QualityError
from quantedge.quality.expected_coverage import compute_universe_expected_coverage
from quantedge.quality.readiness import evaluate_all_readiness_purposes
from quantedge.reference_data.contracts import ReferenceSnapshot, SourceGovernanceRecord
from quantedge.storage.contracts import (
    DatasetHealthState,
    IntegrityCheckMode,
    PublicationState,
    resolve_safe_path,
)
from quantedge.storage.exceptions import WarehouseCorruptionError
from quantedge.storage.warehouse import HistoricalWarehouse, _sha256_file


@dataclass(frozen=True)
class _ObservedDayCounts:
    total_rows: int = 0
    valid_distinct_expected: int = 0
    silver_dup_excess: int = 0
    incomplete_rows: int = 0
    unexpected_or_oos: int = 0
    unknown_avail_rows: int = 0
    unverified_adj_rows: int = 0
    dup_resolved_rows: int = 0


@dataclass(frozen=True)
class _DiscrepancyIsland:
    instrument_id: str
    trading_date: date
    start_time_utc: datetime
    end_time_utc: datetime
    interval_count: int
    quarantine_id: str | None = None


_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)


def _dt_to_us(value: datetime) -> int:
    delta = value.astimezone(UTC) - _EPOCH_UTC
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _us_to_dt(value: int) -> datetime:
    return datetime.fromtimestamp(value / 1_000_000, tz=UTC)


def _build_expected_segments_df(
    *,
    expected_map: dict[str, Any],
    calendar: ExchangeCalendar,
    timeframe: Timeframe,
    as_of_utc: datetime,
    calendar_as_of_utc: datetime | None,
) -> tuple[pl.DataFrame, dict[tuple[str, date], int]]:
    """Build small segment table for verified active `(instrument_id, trading_date)` pairs."""
    as_of_us = _dt_to_us(as_of_utc)
    tf_minutes = timeframe.minutes
    rows: list[dict[str, Any]] = []
    expected_bars_lookup: dict[tuple[str, date], int] = {}

    for inst_id, exp_summary in sorted(expected_map.items()):
        for exp_day in exp_summary.expectations:
            if exp_day.classification_hint != IntervalClassification.EXPECTED_AND_PRESENT:
                continue
            exp_bars = int(exp_day.expected_bars or 0)
            expected_bars_lookup[(inst_id, exp_day.trading_date)] = exp_bars
            if exp_bars == 0:
                continue
            cal_status = calendar.describe_date_as_of(
                exp_day.trading_date, known_as_of_utc=calendar_as_of_utc
            )
            entry = cal_status.entry
            if entry is None or not entry.is_trading_day or entry.session is None:
                continue
            for seg_open, seg_close in entry.session.segment_bounds_utc(exp_day.trading_date):
                seg_open_us = _dt_to_us(seg_open)
                seg_close_us = _dt_to_us(seg_close)
                step_us = (
                    tf_minutes * 60_000_000
                    if tf_minutes is not None
                    else max(1, seg_close_us - seg_open_us)
                )
                bucket_limit_us = min(seg_close_us, as_of_us)
                if bucket_limit_us <= seg_open_us:
                    continue
                rows.append(
                    {
                        "instrument_id": inst_id,
                        "ist_date_iso": exp_day.trading_date.isoformat(),
                        "seg_open_us": seg_open_us,
                        "seg_close_us": seg_close_us,
                        "bucket_limit_us": bucket_limit_us,
                        "step_us": step_us,
                    }
                )

    schema = {
        "instrument_id": pl.String(),
        "ist_date_iso": pl.String(),
        "seg_open_us": pl.Int64(),
        "seg_close_us": pl.Int64(),
        "bucket_limit_us": pl.Int64(),
        "step_us": pl.Int64(),
    }
    df = pl.DataFrame(rows, schema=schema) if rows else pl.DataFrame(schema=schema)
    return df, expected_bars_lookup


def _scan_silver_intervals(
    *,
    file_paths: list[Path],
    expected_segs_df: pl.DataFrame,
    timeframe: Timeframe,
    start_us: int,
    end_us: int,
    memory_limit: str = "512MB",
) -> tuple[dict[tuple[str, date], _ObservedDayCounts], frozenset[AdjustmentStatus]]:
    """Verify exact candle `(bar_open_time, bar_close_time)` alignment/uniqueness in DuckDB."""
    if not file_paths:
        return {}, frozenset()

    paths_sql = [p.as_posix() for p in file_paths]
    conn = duckdb.connect()
    try:
        conn.execute(f"SET memory_limit = '{memory_limit}'")
        conn.register("expected_segs", expected_segs_df)
        rows = conn.execute(
            """
            WITH silver AS (
                SELECT
                    instrument_id,
                    strftime(bar_open_time AT TIME ZONE 'Asia/Kolkata', '%Y-%m-%d')
                        AS row_ist_date,
                    epoch_us(bar_open_time) AS open_us,
                    epoch_us(bar_close_time) AS close_us,
                    is_complete,
                    availability_source,
                    adjustment_status,
                    quality_flags
                FROM read_parquet(?, union_by_name=false)
                WHERE timeframe = ?
                  AND epoch_us(bar_open_time) >= ?
                  AND epoch_us(bar_open_time) < ?
            ),
            matched AS (
                SELECT
                    sv.*,
                    (
                        seg.seg_open_us IS NOT NULL
                        AND sv.close_us <= seg.bucket_limit_us
                        AND ((sv.open_us - seg.seg_open_us) % seg.step_us) = 0
                        AND sv.close_us = LEAST(sv.open_us + seg.step_us, seg.seg_close_us)
                    ) AS matches_expected,
                    (
                        list_contains(sv.quality_flags, ?)
                        OR list_contains(sv.quality_flags, ?)
                        OR list_contains(sv.quality_flags, ?)
                        OR list_contains(sv.quality_flags, ?)
                    ) AS has_disallowed_flag
                FROM silver sv
                LEFT JOIN expected_segs seg
                  ON sv.instrument_id = seg.instrument_id
                 AND sv.row_ist_date = seg.ist_date_iso
                 AND sv.open_us >= seg.seg_open_us
                 AND sv.close_us <= seg.seg_close_us
            )
            SELECT
                instrument_id,
                row_ist_date,
                COUNT(*)::BIGINT AS total_rows,
                COUNT(
                    DISTINCT CASE
                        WHEN matches_expected AND is_complete AND NOT has_disallowed_flag
                        THEN open_us
                    END
                )::BIGINT AS valid_distinct_expected,
                (
                    COUNT(*) FILTER (
                        WHERE matches_expected AND is_complete AND NOT has_disallowed_flag
                    )
                    - COUNT(
                        DISTINCT CASE
                            WHEN matches_expected AND is_complete AND NOT has_disallowed_flag
                            THEN open_us
                        END
                    )
                )::BIGINT AS silver_dup_excess,
                COUNT(*) FILTER (WHERE NOT is_complete)::BIGINT AS incomplete_rows,
                COUNT(*) FILTER (
                    WHERE NOT matches_expected OR has_disallowed_flag
                )::BIGINT AS unexpected_or_oos,
                COUNT(*) FILTER (WHERE availability_source = 'UNKNOWN')::BIGINT AS unknown_avail,
                COUNT(*) FILTER (WHERE adjustment_status = 'UNVERIFIED')::BIGINT AS unverified_adj,
                COUNT(*) FILTER (
                    WHERE list_contains(quality_flags, ?)
                )::BIGINT AS dup_resolved
            FROM matched
            GROUP BY 1, 2
            """,
            [
                paths_sql,
                timeframe.value,
                start_us,
                end_us,
                DataQualityFlag.POST_CLOSE_SESSION.value,
                DataQualityFlag.UNKNOWN_SESSION_BAR.value,
                DataQualityFlag.UNRESOLVED_CLOSING_AUCTION.value,
                DataQualityFlag.UNVERIFIED_CALENDAR_DATE.value,
                DataQualityFlag.DUPLICATE_IDENTICAL_RESOLVED.value,
            ],
        ).fetchall()

        adj_rows = conn.execute(
            """
            SELECT DISTINCT adjustment_status
            FROM read_parquet(?, union_by_name=false)
            WHERE timeframe = ?
              AND epoch_us(bar_open_time) >= ?
              AND epoch_us(bar_open_time) < ?
            """,
            [paths_sql, timeframe.value, start_us, end_us],
        ).fetchall()
    except duckdb.Error as exc:
        raise WarehouseCorruptionError(f"DuckDB reconciliation scan failed: {exc}") from exc
    finally:
        conn.close()

    by_key: dict[tuple[str, date], _ObservedDayCounts] = {}
    for row in rows:
        inst_id = str(row[0])
        ist_d = date.fromisoformat(str(row[1]))
        by_key[(inst_id, ist_d)] = _ObservedDayCounts(
            total_rows=int(row[2]),
            valid_distinct_expected=int(row[3]),
            silver_dup_excess=int(row[4]),
            incomplete_rows=int(row[5]),
            unexpected_or_oos=int(row[6]),
            unknown_avail_rows=int(row[7]),
            unverified_adj_rows=int(row[8]),
            dup_resolved_rows=int(row[9]),
        )
    adj_set = frozenset(AdjustmentStatus(str(r[0])) for r in adj_rows)
    return by_key, adj_set


def _scan_discrepancy_intervals(
    *,
    silver_paths: list[Path],
    quarantine_paths: list[Path],
    path_to_qid: dict[str, str],
    discrepant_segs_df: pl.DataFrame,
    timeframe: Timeframe,
    start_us: int,
    end_us: int,
    memory_limit: str = "512MB",
) -> tuple[
    dict[tuple[str, date], int],
    dict[tuple[str, date], list[_DiscrepancyIsland]],
    dict[tuple[str, date], list[_DiscrepancyIsland]],
]:
    """Expand ONLY discrepant days in DuckDB to match exact missing & quarantined intervals."""
    if discrepant_segs_df.height == 0:
        return {}, {}, {}

    conn = duckdb.connect()
    try:
        conn.execute(f"SET memory_limit = '{memory_limit}'")
        conn.register("discrepant_segs", discrepant_segs_df)

        conn.execute(
            """
            CREATE TEMP TABLE expected_buckets AS
            SELECT
                seg.instrument_id,
                seg.ist_date_iso,
                gs AS open_us,
                LEAST(gs + seg.step_us, seg.seg_close_us) AS close_us,
                seg.step_us
            FROM discrepant_segs seg,
                 generate_series(seg.seg_open_us, seg.bucket_limit_us - 1, seg.step_us) AS t(gs)
            WHERE LEAST(gs + seg.step_us, seg.seg_close_us) <= seg.bucket_limit_us
            """
        )

        if silver_paths:
            conn.execute(
                """
                CREATE TEMP TABLE unfilled_buckets AS
                WITH valid_sv AS (
                    SELECT DISTINCT
                        instrument_id,
                        epoch_us(bar_open_time) AS open_us,
                        epoch_us(bar_close_time) AS close_us
                    FROM read_parquet(?, union_by_name=false)
                    WHERE timeframe = ?
                      AND epoch_us(bar_open_time) >= ?
                      AND epoch_us(bar_open_time) < ?
                      AND is_complete
                      AND NOT list_contains(quality_flags, ?)
                      AND NOT list_contains(quality_flags, ?)
                      AND NOT list_contains(quality_flags, ?)
                      AND NOT list_contains(quality_flags, ?)
                )
                SELECT eb.*
                FROM expected_buckets eb
                LEFT JOIN valid_sv sv
                  ON eb.instrument_id = sv.instrument_id
                 AND eb.open_us = sv.open_us
                 AND eb.close_us = sv.close_us
                WHERE sv.open_us IS NULL
                """,
                [
                    [p.as_posix() for p in silver_paths],
                    timeframe.value,
                    start_us,
                    end_us,
                    DataQualityFlag.POST_CLOSE_SESSION.value,
                    DataQualityFlag.UNKNOWN_SESSION_BAR.value,
                    DataQualityFlag.UNRESOLVED_CLOSING_AUCTION.value,
                    DataQualityFlag.UNVERIFIED_CALENDAR_DATE.value,
                ],
            )
        else:
            conn.execute("CREATE TEMP TABLE unfilled_buckets AS SELECT * FROM expected_buckets")

        q_matched_counts: dict[tuple[str, date], int] = {}
        q_islands_by_day: dict[tuple[str, date], list[_DiscrepancyIsland]] = {}

        if quarantine_paths:
            try:
                conn.execute(
                    """
                    CREATE TEMP TABLE q_distinct AS
                    SELECT
                        instrument_id,
                        epoch_us(bar_open_time) AS open_us,
                        epoch_us(bar_close_time) AS close_us,
                        MIN(filename) AS first_file
                    FROM read_parquet(?, union_by_name=false, filename=true)
                    WHERE timeframe = ?
                      AND epoch_us(bar_open_time) >= ?
                      AND epoch_us(bar_open_time) < ?
                    GROUP BY 1, 2, 3
                    """,
                    [
                        [p.as_posix() for p in quarantine_paths],
                        timeframe.value,
                        start_us,
                        end_us,
                    ],
                )
                conn.execute(
                    """
                    CREATE TEMP TABLE matched_q AS
                    SELECT
                        ub.instrument_id,
                        ub.ist_date_iso,
                        ub.open_us,
                        ub.close_us,
                        ub.step_us,
                        qd.first_file
                    FROM unfilled_buckets ub
                    INNER JOIN q_distinct qd
                      ON ub.instrument_id = qd.instrument_id
                     AND ub.open_us = qd.open_us
                     AND ub.close_us = qd.close_us
                    """
                )
                q_island_rows = conn.execute(
                    """
                    WITH seq AS (
                        SELECT
                            *,
                            (
                                open_us - (
                                    ROW_NUMBER() OVER (
                                        PARTITION BY instrument_id, ist_date_iso ORDER BY open_us
                                    ) * step_us
                                )
                            ) AS island_id
                        FROM matched_q
                    )
                    SELECT
                        instrument_id,
                        ist_date_iso,
                        MIN(open_us) AS gap_start_us,
                        MAX(close_us) AS gap_end_us,
                        COUNT(*)::BIGINT AS cnt,
                        MIN(first_file) AS sample_file
                    FROM seq
                    GROUP BY instrument_id, ist_date_iso, island_id
                    ORDER BY instrument_id, gap_start_us
                    """
                ).fetchall()
                for row in q_island_rows:
                    d_key = (str(row[0]), date.fromisoformat(str(row[1])))
                    cnt = int(row[4])
                    q_matched_counts[d_key] = q_matched_counts.get(d_key, 0) + cnt
                    fname = Path(str(row[5])).as_posix()
                    q_islands_by_day.setdefault(d_key, []).append(
                        _DiscrepancyIsland(
                            instrument_id=d_key[0],
                            trading_date=d_key[1],
                            start_time_utc=_us_to_dt(int(row[2])),
                            end_time_utc=_us_to_dt(int(row[3])),
                            interval_count=cnt,
                            quarantine_id=path_to_qid.get(fname),
                        )
                    )

                conn.execute(
                    """
                    CREATE TEMP TABLE still_missing AS
                    SELECT ub.*
                    FROM unfilled_buckets ub
                    LEFT JOIN matched_q mq
                      ON ub.instrument_id = mq.instrument_id
                     AND ub.open_us = mq.open_us
                     AND ub.close_us = mq.close_us
                    WHERE mq.open_us IS NULL
                    """
                )
            except duckdb.Error:
                conn.execute("CREATE TEMP TABLE still_missing AS SELECT * FROM unfilled_buckets")
        else:
            conn.execute("CREATE TEMP TABLE still_missing AS SELECT * FROM unfilled_buckets")

        missing_rows = conn.execute(
            """
            WITH seq AS (
                SELECT
                    *,
                    (
                        open_us - (
                            ROW_NUMBER() OVER (
                                PARTITION BY instrument_id, ist_date_iso ORDER BY open_us
                            ) * step_us
                        )
                    ) AS island_id
                FROM still_missing
            )
            SELECT
                instrument_id,
                ist_date_iso,
                MIN(open_us) AS gap_start_us,
                MAX(close_us) AS gap_end_us,
                COUNT(*)::BIGINT AS cnt
            FROM seq
            GROUP BY instrument_id, ist_date_iso, island_id
            ORDER BY instrument_id, gap_start_us
            """
        ).fetchall()

        missing_islands: dict[tuple[str, date], list[_DiscrepancyIsland]] = {}
        for row in missing_rows:
            d_key = (str(row[0]), date.fromisoformat(str(row[1])))
            missing_islands.setdefault(d_key, []).append(
                _DiscrepancyIsland(
                    instrument_id=d_key[0],
                    trading_date=d_key[1],
                    start_time_utc=_us_to_dt(int(row[2])),
                    end_time_utc=_us_to_dt(int(row[3])),
                    interval_count=int(row[4]),
                )
            )
    except duckdb.Error as exc:
        raise WarehouseCorruptionError(f"DuckDB discrepancy interval scan failed: {exc}") from exc
    finally:
        conn.close()

    return q_matched_counts, q_islands_by_day, missing_islands


def _collect_quarantine_metadata(
    *,
    warehouse: HistoricalWarehouse,
    dataset_id: str,
    dataset_version: str,
    timeframe: Timeframe,
) -> tuple[list[Path], dict[str, int], dict[str, str], tuple[str, ...]]:
    """Collect quarantine Parquet paths, catalog issue counts & immutable IDs."""
    q_events = warehouse.catalog.list_quarantine_events(
        dataset_id=dataset_id, dataset_version=dataset_version
    )
    root = warehouse.config.warehouse_root.resolve()
    issue_totals: dict[str, int] = {
        "duplicate_identical": 0,
        "duplicate_conflict": 0,
        "invalid_ohlcv": 0,
        "out_of_session": 0,
        "quarantined_rows": 0,
        "rejected_rows": 0,
    }
    valid_pq_paths: list[Path] = []
    path_to_qid: dict[str, str] = {}
    q_ids: list[str] = []

    for ev in q_events:
        if ev.timeframe is not None and ev.timeframe != timeframe.value:
            continue
        q_ids.append(ev.quarantine_id)
        issue_totals["quarantined_rows"] += ev.quarantined_rows
        issue_totals["rejected_rows"] += ev.rejected_rows
        for cat, cnt in ev.issue_counts.items():
            if cat == "DUPLICATE_IDENTICAL":
                issue_totals["duplicate_identical"] += cnt
            elif cat == "DUPLICATE_CONFLICT":
                issue_totals["duplicate_conflict"] += cnt
            elif cat in {"OUTSIDE_SESSION_BOUNDS", "UNVERIFIED_OR_NON_TRADING_DATE"}:
                issue_totals["out_of_session"] += cnt
            elif any(tok in cat for tok in ("PRICE", "HIGH", "LOW", "VOLUME", "OHLC", "ZERO")):
                issue_totals["invalid_ohlcv"] += cnt
        q_path = resolve_safe_path(root, *ev.relative_path.split("/"))
        if q_path.is_file():
            valid_pq_paths.append(q_path)
            path_to_qid[q_path.as_posix()] = ev.quarantine_id

    return valid_pq_paths, issue_totals, path_to_qid, tuple(sorted(set(q_ids)))


def _job_covers_date(job: IngestionJobRecord, trading_date: date) -> bool:
    day_open_utc = datetime.combine(trading_date, time(0, 0), tzinfo=IST).astimezone(UTC)
    day_close_utc = datetime.combine(
        trading_date + timedelta(days=1), time(0, 0), tzinfo=IST
    ).astimezone(UTC)
    return job.start_time_utc < day_close_utc and job.end_time_utc > day_open_utc


def _verify_manifest_files(
    *,
    warehouse: HistoricalWarehouse,
    dataset_id: str,
    dataset_version: str,
    timeframe: Timeframe,
    integrity_mode: IntegrityCheckMode,
) -> list[Path]:
    snap = warehouse.catalog.get_dataset_snapshot(dataset_id, dataset_version)
    if snap is None:
        return []
    if snap.health_state == DatasetHealthState.CORRUPTED:
        raise WarehouseCorruptionError(
            f"Dataset {dataset_id}@{dataset_version} is marked CORRUPTED; reconciliation blocked."
        )
    if warehouse.catalog.list_staging_batches(
        dataset_id=dataset_id, dataset_version=dataset_version
    ):
        raise WarehouseCorruptionError(
            f"Dataset {dataset_id}@{dataset_version} has uncommitted STAGING batches."
        )
    manifests = [
        m
        for m in warehouse.catalog.list_manifests(
            dataset_id=dataset_id,
            dataset_version=dataset_version,
            publication_states=(PublicationState.COMMITTED,),
        )
        if m.timeframe == timeframe
    ]
    root = warehouse.config.warehouse_root.resolve()
    paths: list[Path] = []
    for m in manifests:
        target = resolve_safe_path(root, *m.relative_path.split("/"))
        if not target.is_file():
            raise WarehouseCorruptionError(f"Missing committed Silver file: {m.relative_path}")
        if target.stat().st_size != m.file_size_bytes:
            raise WarehouseCorruptionError(f"Size mismatch on Silver file: {m.relative_path}")
        if (
            integrity_mode == IntegrityCheckMode.CHECKSUM
            and _sha256_file(target) != m.sha256_checksum
        ):
            raise WarehouseCorruptionError(
                f"SHA-256 checksum mismatch on Silver file: {m.relative_path}"
            )
        paths.append(target)
    return paths


def reconcile_dataset_coverage(
    *,
    warehouse: HistoricalWarehouse,
    registry: InstrumentRegistry,
    calendar: ExchangeCalendar,
    dataset_id: str,
    dataset_version: str,
    instrument_ids: tuple[str, ...],
    timeframe: Timeframe,
    start_date: date,
    end_date: date,
    as_of_utc: datetime | None = None,
    job_store: SQLiteJobStore | None = None,
    reference_snapshot: ReferenceSnapshot | None = None,
    governance_policies: tuple[SourceGovernanceRecord, ...] = (),
    index_constituents_complete: bool = False,
    integrity_mode: IntegrityCheckMode = IntegrityCheckMode.FAST_STAT,
    calendar_as_of_utc: datetime | None = None,
    lifecycle_as_of_utc: datetime | None = None,
    contains_synthetic_data: bool = True,
) -> DatasetReconciliationReport:
    """Reconcile exact candle intervals across Silver, Quarantine, Jobs, and Reference data."""
    if end_date < start_date:
        raise QualityConfigurationError("end_date must be >= start_date.")
    if not instrument_ids:
        raise QualityConfigurationError("instrument_ids must not be empty.")

    eff_as_of = (as_of_utc or datetime.now(UTC)).astimezone(UTC)
    now_utc = datetime.now(UTC)

    snap = warehouse.catalog.get_dataset_snapshot(dataset_id, dataset_version)
    if snap is None:
        raise QualityError(f"Unknown warehouse dataset {dataset_id}@{dataset_version}.")

    silver_paths = _verify_manifest_files(
        warehouse=warehouse,
        dataset_id=dataset_id,
        dataset_version=dataset_version,
        timeframe=timeframe,
        integrity_mode=integrity_mode,
    )

    query_start_utc = datetime.combine(start_date, time(0, 0), tzinfo=IST).astimezone(UTC)
    query_end_utc = datetime.combine(
        end_date + timedelta(days=1), time(0, 0), tzinfo=IST
    ).astimezone(UTC)
    start_us = _dt_to_us(query_start_utc)
    end_us = _dt_to_us(query_end_utc)

    expected_map = compute_universe_expected_coverage(
        registry=registry,
        instrument_ids=instrument_ids,
        calendar=calendar,
        timeframe=timeframe,
        start_date=start_date,
        end_date=end_date,
        as_of_utc=eff_as_of,
        calendar_as_of_utc=calendar_as_of_utc,
        lifecycle_as_of_utc=lifecycle_as_of_utc,
        reference_snapshot_id=(
            reference_snapshot.snapshot_id if reference_snapshot is not None else None
        ),
    )

    expected_segs_df, expected_bars_lookup = _build_expected_segments_df(
        expected_map=expected_map,
        calendar=calendar,
        timeframe=timeframe,
        as_of_utc=eff_as_of,
        calendar_as_of_utc=calendar_as_of_utc,
    )

    observed_by_day, adj_statuses = _scan_silver_intervals(
        file_paths=silver_paths,
        expected_segs_df=expected_segs_df,
        timeframe=timeframe,
        start_us=start_us,
        end_us=end_us,
    )

    quarantine_paths, q_issue_totals, path_to_qid, quarantine_ids = _collect_quarantine_metadata(
        warehouse=warehouse,
        dataset_id=dataset_id,
        dataset_version=dataset_version,
        timeframe=timeframe,
    )

    # Identify strictly discrepant (instrument_id, trading_date) pairs needing interval expansion.
    discrepant_keys: list[tuple[str, str]] = [
        (inst_id, d.isoformat())
        for (inst_id, d), exp_cnt in expected_bars_lookup.items()
        if observed_by_day.get((inst_id, d), _ObservedDayCounts()).valid_distinct_expected < exp_cnt
    ]
    if discrepant_keys and expected_segs_df.height > 0:
        disc_df = pl.DataFrame(
            {
                "instrument_id": [k[0] for k in discrepant_keys],
                "ist_date_iso": [k[1] for k in discrepant_keys],
            },
            schema={"instrument_id": pl.String(), "ist_date_iso": pl.String()},
        )
        discrepant_segs_df = expected_segs_df.join(
            disc_df, on=["instrument_id", "ist_date_iso"], how="inner"
        )
    else:
        discrepant_segs_df = expected_segs_df.clear()

    q_matched_counts, q_islands_by_day, missing_islands_by_day = _scan_discrepancy_intervals(
        silver_paths=silver_paths,
        quarantine_paths=quarantine_paths,
        path_to_qid=path_to_qid,
        discrepant_segs_df=discrepant_segs_df,
        timeframe=timeframe,
        start_us=start_us,
        end_us=end_us,
    )

    jobs_by_inst: dict[str, list[IngestionJobRecord]] = {}
    frozen_jobs: list[IngestionJobEvidenceRecord] = []
    if job_store is not None:
        for j in job_store.list_jobs():
            if (
                j.dataset_id == dataset_id
                and j.dataset_version == dataset_version
                and j.timeframe == timeframe
                and j.instrument_id in expected_map
                and j.start_time_utc < query_end_utc
                and j.end_time_utc > query_start_utc
            ):
                jobs_by_inst.setdefault(j.instrument_id, []).append(j)
                frozen_jobs.append(
                    IngestionJobEvidenceRecord(
                        job_id=j.job_id,
                        instrument_id=j.instrument_id,
                        status=j.status.value,
                        attempt_count=j.attempt_count,
                        start_time_utc=j.start_time_utc,
                        end_time_utc=j.end_time_utc,
                        returned_rows=j.returned_rows,
                        published_rows=j.published_rows,
                        rejected_rows=j.rejected_rows,
                        quarantined_rows=j.quarantined_rows,
                        bronze_artifact_id=j.bronze_artifact_id,
                        warehouse_batch_id=j.warehouse_batch_id,
                        quarantine_id=j.quarantine_id,
                        updated_at_utc=j.updated_at_utc,
                    )
                )
    frozen_jobs.sort(key=lambda item: item.job_id)

    interval_breakdown: dict[IntervalClassification, int] = {
        cls_val: 0 for cls_val in IntervalClassification
    }
    per_instrument: list[InstrumentQualityMetrics] = []
    session_accum: dict[date, dict[str, int]] = {}
    diagnostics: list[MissingIntervalDiagnostic] = []

    ds_verified_expected = 0
    ds_valid_observed = 0
    ds_incomplete_observed = 0
    ds_missing = 0
    ds_unknown_avail = 0
    ds_unverified_adj = 0
    ds_dup_resolved = 0
    ds_silver_dup_excess = 0
    ds_oos_silver = 0
    ds_any_unknown_calendar = False

    cal_complete_range, _ = calendar.has_full_coverage(start_date, end_date)
    ref_cov_complete = (
        cal_complete_range
        and index_constituents_complete
        and (reference_snapshot is None or not reference_snapshot.contains_synthetic_fixtures)
    )

    for inst_id in sorted(instrument_ids):
        exp_summary = expected_map[inst_id]
        inst_jobs = jobs_by_inst.get(inst_id, [])

        inst_valid_present = 0
        inst_incomplete = 0
        inst_missing_unexplained = 0
        inst_q_shortfall = 0
        inst_nodata_shortfall = 0
        inst_oos = 0
        inst_unknown_avail = 0
        inst_unverified_adj = 0
        inst_dup_records = 0

        if exp_summary.unknown_calendar_days > 0:
            ds_any_unknown_calendar = True

        for exp_day in exp_summary.expectations:
            d = exp_day.trading_date
            sess_entry = session_accum.setdefault(
                d,
                {
                    "verified_expected": 0,
                    "valid_observed": 0,
                    "missing": 0,
                    "q_shortfall": 0,
                    "nodata_shortfall": 0,
                    "oos": 0,
                    "unknown_cal": 0,
                },
            )
            obs = observed_by_day.get((inst_id, d), _ObservedDayCounts())

            inst_incomplete += obs.incomplete_rows
            inst_unknown_avail += obs.unknown_avail_rows
            inst_unverified_adj += obs.unverified_adj_rows
            inst_dup_records += obs.dup_resolved_rows + obs.silver_dup_excess
            ds_silver_dup_excess += obs.silver_dup_excess

            if exp_day.classification_hint == IntervalClassification.KNOWN_MARKET_CLOSURE:
                interval_breakdown[IntervalClassification.KNOWN_MARKET_CLOSURE] += 1
                inst_oos += obs.total_rows
                sess_entry["oos"] += obs.total_rows
                interval_breakdown[IntervalClassification.UNEXPECTED_OR_OUT_OF_SESSION] += (
                    obs.total_rows
                )
                continue

            if exp_day.classification_hint == IntervalClassification.KNOWN_INSTRUMENT_SUSPENSION:
                interval_breakdown[IntervalClassification.KNOWN_INSTRUMENT_SUSPENSION] += 1
                inst_oos += obs.total_rows
                sess_entry["oos"] += obs.total_rows
                interval_breakdown[IntervalClassification.UNEXPECTED_OR_OUT_OF_SESSION] += (
                    obs.total_rows
                )
                continue

            if exp_day.classification_hint == IntervalClassification.UNKNOWN_OR_UNRESOLVED:
                interval_breakdown[IntervalClassification.UNKNOWN_OR_UNRESOLVED] += 1
                sess_entry["unknown_cal"] += 1
                inst_oos += obs.total_rows
                sess_entry["oos"] += obs.total_rows
                interval_breakdown[IntervalClassification.UNEXPECTED_OR_OUT_OF_SESSION] += (
                    obs.total_rows
                )
                diagnostics.append(
                    MissingIntervalDiagnostic(
                        instrument_id=inst_id,
                        timeframe=timeframe,
                        trading_date=d,
                        missing_bars=1,
                        cause=MissingCauseCategory.CALENDAR_UNVERIFIED,
                        evidence=(
                            "Missing authoritative ExchangeCalendar entry; expected bars unknown."
                        ),
                        eligible_for_reingestion=False,
                    )
                )
                continue

            # Verified active trading day: exact timestamp matches only!
            inst_oos += obs.unexpected_or_oos
            sess_entry["oos"] += obs.unexpected_or_oos
            interval_breakdown[IntervalClassification.UNEXPECTED_OR_OUT_OF_SESSION] += (
                obs.unexpected_or_oos
            )

            exp_bars = exp_day.expected_bars or 0
            present_clean = obs.valid_distinct_expected
            shortfall = max(0, exp_bars - present_clean)

            inst_valid_present += present_clean
            q_attrib = min(shortfall, q_matched_counts.get((inst_id, d), 0))
            rem_shortfall = shortfall - q_attrib

            covering_jobs = [j for j in inst_jobs if _job_covers_date(j, d)]
            nodata_job = next((j for j in covering_jobs if j.status == JobStatus.NO_DATA), None)
            failed_job = next(
                (
                    j
                    for j in covering_jobs
                    if j.status
                    in {
                        JobStatus.RETRY_SCHEDULED,
                        JobStatus.PERMANENTLY_FAILED,
                        JobStatus.AUTH_BLOCKED,
                    }
                ),
                None,
            )
            completed_job = next(
                (
                    j
                    for j in covering_jobs
                    if j.status in {JobStatus.COMPLETED, JobStatus.PARTIAL_OR_QUALITY_BLOCKED}
                ),
                None,
            )

            nodata_attrib = rem_shortfall if (rem_shortfall > 0 and nodata_job is not None) else 0
            unexplained_attrib = rem_shortfall - nodata_attrib

            inst_q_shortfall += q_attrib
            inst_nodata_shortfall += nodata_attrib
            inst_missing_unexplained += unexplained_attrib

            interval_breakdown[IntervalClassification.EXPECTED_AND_PRESENT] += present_clean
            interval_breakdown[IntervalClassification.REJECTED_OR_QUARANTINED] += q_attrib
            interval_breakdown[IntervalClassification.PROVIDER_REPORTED_NO_DATA] += nodata_attrib
            interval_breakdown[IntervalClassification.EXPECTED_BUT_MISSING] += unexplained_attrib

            sess_entry["verified_expected"] += exp_bars
            sess_entry["valid_observed"] += present_clean
            sess_entry["q_shortfall"] += q_attrib
            sess_entry["nodata_shortfall"] += nodata_attrib
            sess_entry["missing"] += unexplained_attrib

            if q_attrib > 0:
                for q_isl in q_islands_by_day.get((inst_id, d), ()):
                    diagnostics.append(
                        MissingIntervalDiagnostic(
                            instrument_id=inst_id,
                            timeframe=timeframe,
                            trading_date=d,
                            start_time_utc=q_isl.start_time_utc,
                            end_time_utc=q_isl.end_time_utc,
                            missing_bars=q_isl.interval_count,
                            cause=MissingCauseCategory.QUARANTINED_OR_REJECTED,
                            evidence="Expected candle interval(s) quarantined during validation.",
                            quarantine_id=q_isl.quarantine_id,
                            eligible_for_reingestion=False,
                        )
                    )

            day_missing_islands = missing_islands_by_day.get((inst_id, d), ())
            if nodata_attrib > 0 and nodata_job is not None:
                for m_isl in day_missing_islands:
                    diagnostics.append(
                        MissingIntervalDiagnostic(
                            instrument_id=inst_id,
                            timeframe=timeframe,
                            trading_date=d,
                            start_time_utc=m_isl.start_time_utc,
                            end_time_utc=m_isl.end_time_utc,
                            missing_bars=m_isl.interval_count,
                            cause=MissingCauseCategory.PROVIDER_NO_DATA_AMBIGUOUS,
                            evidence=(
                                "Provider reported NO_DATA; may reflect zero trades, suspension, "
                                "or depth limit — not proof of holiday."
                            ),
                            job_id=nodata_job.job_id,
                            eligible_for_reingestion=False,
                        )
                    )
            elif unexplained_attrib > 0:
                if failed_job is not None:
                    cause = MissingCauseCategory.INGESTION_JOB_FAILED
                    ev_text = (
                        f"Covering ingestion job ended with {failed_job.status.value} "
                        f"({failed_job.failure_category})."
                    )
                    job_ref = failed_job.job_id
                elif completed_job is not None:
                    cause = MissingCauseCategory.UNRESOLVED_WITHIN_COMPLETED_JOB
                    ev_text = (
                        "Completed job exists without covering Silver/quarantine intervals; "
                        "missing bars may reflect no-trade intervals or provider gaps."
                    )
                    job_ref = completed_job.job_id
                else:
                    cause = MissingCauseCategory.INGESTION_NOT_ATTEMPTED
                    ev_text = "No ingestion job covers verified missing interval(s)."
                    job_ref = None
                for m_isl in day_missing_islands:
                    diagnostics.append(
                        MissingIntervalDiagnostic(
                            instrument_id=inst_id,
                            timeframe=timeframe,
                            trading_date=d,
                            start_time_utc=m_isl.start_time_utc,
                            end_time_utc=m_isl.end_time_utc,
                            missing_bars=m_isl.interval_count,
                            cause=cause,
                            evidence=ev_text,
                            job_id=job_ref,
                            eligible_for_reingestion=True,
                        )
                    )

        inst_missing_total = inst_nodata_shortfall + inst_missing_unexplained
        inst_cov_pct: float | None = (
            None
            if (exp_summary.total_expected_bars is None or exp_summary.total_expected_bars == 0)
            else min(
                100.0, round((inst_valid_present / exp_summary.total_expected_bars) * 100.0, 4)
            )
        )

        per_instrument.append(
            InstrumentQualityMetrics(
                instrument_id=inst_id,
                timeframe=timeframe,
                expected_candles=exp_summary.total_expected_bars,
                verified_expected_candles=exp_summary.verified_expected_bars,
                valid_observed_candles=inst_valid_present,
                incomplete_observed_candles=inst_incomplete,
                missing_intervals=inst_missing_total + inst_q_shortfall,
                coverage_pct=inst_cov_pct,
                expected_and_present_bars=inst_valid_present,
                expected_but_missing_bars=inst_missing_unexplained,
                quarantined_shortfall_bars=inst_q_shortfall,
                provider_no_data_bars=inst_nodata_shortfall,
                known_closed_days=exp_summary.known_closed_days,
                known_unavailable_days=exp_summary.known_unavailable_days,
                unknown_calendar_days=exp_summary.unknown_calendar_days,
                unexpected_out_of_session_bars=inst_oos,
                duplicate_records=inst_dup_records,
                conflicting_records=0,
                invalid_ohlcv_records=0,
                out_of_session_records=inst_oos,
                unknown_availability_records=inst_unknown_avail,
                unverified_adjustment_records=inst_unverified_adj,
                quarantined_records=sum(
                    q_matched_counts.get((inst_id, ex.trading_date), 0)
                    for ex in exp_summary.expectations
                ),
                rejected_records=0,
                reference_coverage_complete=ref_cov_complete,
            )
        )

        ds_verified_expected += exp_summary.verified_expected_bars
        ds_valid_observed += inst_valid_present
        ds_incomplete_observed += inst_incomplete
        ds_missing += inst_missing_total + inst_q_shortfall
        ds_unknown_avail += inst_unknown_avail
        ds_unverified_adj += inst_unverified_adj
        ds_dup_resolved += inst_dup_records
        ds_oos_silver += inst_oos

    per_session: list[SessionQualityMetrics] = []
    for d in sorted(session_accum):
        s = session_accum[d]
        s_pct: float | None = (
            None
            if (s["unknown_cal"] > 0 or s["verified_expected"] == 0)
            else min(100.0, round((s["valid_observed"] / s["verified_expected"]) * 100.0, 4))
        )
        per_session.append(
            SessionQualityMetrics(
                trading_date=d,
                timeframe=timeframe,
                verified_expected_candles=s["verified_expected"],
                valid_observed_candles=s["valid_observed"],
                missing_intervals=s["missing"] + s["nodata_shortfall"] + s["q_shortfall"],
                quarantined_shortfall_bars=s["q_shortfall"],
                provider_no_data_bars=s["nodata_shortfall"],
                out_of_session_records=s["oos"],
                unknown_calendar_instruments=s["unknown_cal"],
                coverage_pct=s_pct,
            )
        )

    ds_expected: int | None = None if ds_any_unknown_calendar else ds_verified_expected
    ds_cov_pct: float | None = (
        None
        if (ds_expected is None or ds_expected == 0)
        else min(100.0, round((ds_valid_observed / ds_expected) * 100.0, 4))
    )

    dataset_metrics = DatasetQualityMetrics(
        expected_candles=ds_expected,
        verified_expected_candles=ds_verified_expected,
        valid_observed_candles=ds_valid_observed,
        incomplete_observed_candles=ds_incomplete_observed,
        missing_intervals=ds_missing,
        coverage_pct=ds_cov_pct,
        duplicate_records=ds_dup_resolved + q_issue_totals["duplicate_identical"],
        conflicting_records=q_issue_totals["duplicate_conflict"],
        invalid_ohlcv_records=q_issue_totals["invalid_ohlcv"],
        out_of_session_records=ds_oos_silver + q_issue_totals["out_of_session"],
        unknown_availability_records=ds_unknown_avail,
        unverified_adjustment_records=ds_unverified_adj,
        quarantined_records=q_issue_totals["quarantined_rows"],
        rejected_records=q_issue_totals["rejected_rows"],
        reference_coverage_complete=ref_cov_complete,
        interval_breakdown=interval_breakdown,
    )

    gov_status = warehouse.catalog.get_dataset_governance(dataset_id, dataset_version)
    effective_ref_id = (
        reference_snapshot.snapshot_id
        if reference_snapshot is not None
        else (gov_status.reference_snapshot_id if gov_status is not None else None)
    )
    effective_synth = contains_synthetic_data or (
        gov_status is not None and gov_status.contains_synthetic_reference_data
    )

    readiness = evaluate_all_readiness_purposes(
        dataset_snapshot=snap,
        reference_snapshot=reference_snapshot,
        metrics=dataset_metrics,
        adjustment_statuses=adj_statuses,
        governance_status=gov_status,
        governance_policies=governance_policies,
        contains_synthetic_data=effective_synth,
    )

    evidence_payload = {
        "quarantine_ids": quarantine_ids,
        "jobs": [item.model_dump(mode="json") for item in frozen_jobs],
    }
    evidence_sha256 = hashlib.sha256(
        json.dumps(evidence_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    id_payload: dict[str, Any] = {
        "schema_version": QUALITY_REPORT_SCHEMA_VERSION,
        "readiness_policy_version": READINESS_POLICY_VERSION,
        "dataset_id": dataset_id,
        "dataset_version": dataset_version,
        "dataset_snapshot_digest": snap.snapshot_digest,
        "reference_snapshot_id": effective_ref_id,
        "ingestion_evidence_sha256": evidence_sha256,
        "timeframe": timeframe.value,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "instrument_ids": sorted(instrument_ids),
        "as_of_utc": eff_as_of.isoformat(),
        "calendar_as_of_utc": calendar_as_of_utc.isoformat() if calendar_as_of_utc else None,
        "lifecycle_as_of_utc": lifecycle_as_of_utc.isoformat() if lifecycle_as_of_utc else None,
    }
    report_digest = hashlib.sha256(
        json.dumps(id_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    return DatasetReconciliationReport(
        report_id=f"qrep_{report_digest[:24]}",
        readiness_policy_version=READINESS_POLICY_VERSION,
        dataset_id=dataset_id,
        dataset_version=dataset_version,
        dataset_lifecycle_state=snap.lifecycle_state.value,
        dataset_health_state=snap.health_state.value,
        dataset_snapshot_digest=snap.snapshot_digest,
        reference_snapshot_id=effective_ref_id,
        timeframe=timeframe,
        start_date=start_date,
        end_date=end_date,
        as_of_utc=eff_as_of,
        calendar_as_of_utc=calendar_as_of_utc,
        lifecycle_as_of_utc=lifecycle_as_of_utc,
        created_at_utc=now_utc,
        quarantine_evidence_ids=quarantine_ids,
        ingestion_evidence=tuple(frozen_jobs),
        ingestion_evidence_sha256=evidence_sha256,
        dataset_metrics=dataset_metrics,
        per_instrument_metrics=tuple(per_instrument),
        per_session_metrics=tuple(per_session),
        missing_diagnostics=tuple(diagnostics),
        readiness_assessments=readiness,
        notes=(
            f"integrity_mode={integrity_mode.value}",
            f"readiness_policy_version={READINESS_POLICY_VERSION}",
            "Provider NO_DATA intervals are never equated with market holidays.",
            "Undefined coverage_pct reflects missing authoritative ExchangeCalendar dates.",
        ),
    )
