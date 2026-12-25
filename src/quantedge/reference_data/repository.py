"""Transactional SQLite repository for historical reference data, provenance, and snapshots."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from quantedge.core.readonly_sqlite import read_sqlite
from quantedge.market_data.instruments import InstrumentLifecycleEvent
from quantedge.market_data.sessions import ExchangeCalendar, TradingDayEntry
from quantedge.reference_data.constituents import HistoricalConstituentRegistry
from quantedge.reference_data.contracts import (
    CorporateActionRecord,
    IndexConstituentRecord,
    IndexCoverageWindow,
    LocalFixtureBundle,
    ReferenceSnapshot,
    SourceGovernanceRecord,
    VerificationStatus,
)
from quantedge.reference_data.corporate_actions import CorporateActionLedger
from quantedge.reference_data.exceptions import (
    ReferenceConflictError,
    ReferenceDataError,
)
from quantedge.reference_data.governance import default_external_source_governance

REFERENCE_DB_SCHEMA_VERSION = "1.0.0"
SUPPORTED_REFERENCE_DB_SCHEMA_VERSIONS = frozenset({REFERENCE_DB_SCHEMA_VERSION})


def _sha256_canonical(payload: Any) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class ReferenceDataReader:
    """Read reference records and verify snapshots from an existing repository."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path

    _snapshot_revision_limit: int | None = 100_000

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        with read_sqlite(
            self._db_path,
            version_query="SELECT value FROM reference_schema_meta WHERE key = 'schema_version'",
            versions=SUPPORTED_REFERENCE_DB_SCHEMA_VERSIONS,
        ) as conn:
            yield conn

    def contains_synthetic_imports(self) -> bool:
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT EXISTS (SELECT 1 FROM reference_import_batches WHERE is_synthetic = 1)"
            ).fetchone()
            return bool(row[0])

    def corporate_action_revisions(
        self, instrument_id: str, *, start_date: date, end_date: date, limit: int, offset: int
    ) -> tuple[tuple[CorporateActionRecord, bool], ...]:
        """Return bounded audit revisions with their recorded import classification."""
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT record_json, is_synthetic, record_checksum_sha256 FROM corporate_actions "
                "WHERE instrument_id = ? AND ex_date BETWEEN ? AND ? "
                "ORDER BY ex_date, action_id, revision LIMIT ? OFFSET ?",
                (instrument_id, start_date.isoformat(), end_date.isoformat(), limit, offset),
            ).fetchall()
        actions = []
        for row in rows:
            raw = json.loads(str(row["record_json"]))
            if _sha256_canonical(raw) != row["record_checksum_sha256"]:
                raise ReferenceDataError("Corporate action revision checksum mismatch.")
            actions.append((CorporateActionRecord.model_validate(raw), bool(row["is_synthetic"])))
        return tuple(actions)

    def load_index_coverage(self, index_id: str) -> HistoricalConstituentRegistry:
        """Load only the specified index's coverage revisions."""
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT record_json, record_checksum_sha256 FROM index_coverage_windows "
                "WHERE index_id = ? ORDER BY coverage_id, revision LIMIT 10001",
                (index_id,),
            ).fetchall()
        if len(rows) > 10_000:
            raise ReferenceDataError("Index coverage exceeds the inspection budget.")
        windows = []
        for row in rows:
            raw = json.loads(str(row["record_json"]))
            if _sha256_canonical(raw) != row["record_checksum_sha256"]:
                raise ReferenceDataError("Constituent coverage revision checksum mismatch.")
            windows.append(IndexCoverageWindow.model_validate(raw))
        return HistoricalConstituentRegistry(coverage_windows=windows)

    @property
    def db_path(self) -> Path:
        """Return configured SQLite database file path."""
        return self._db_path

    def load_calendar(
        self, *, start_date: date | None = None, end_date: date | None = None
    ) -> ExchangeCalendar:
        """Build `ExchangeCalendar` retaining revision history from stored entries."""
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT entry_json, record_checksum_sha256 FROM exchange_calendar_entries "
                "WHERE (? IS NULL OR trading_date >= ?) AND (? IS NULL OR trading_date <= ?) "
                "ORDER BY trading_date, revision LIMIT ?",
                (
                    start_date.isoformat() if start_date else None,
                    start_date.isoformat() if start_date else None,
                    end_date.isoformat() if end_date else None,
                    end_date.isoformat() if end_date else None,
                    -1
                    if self._snapshot_revision_limit is None
                    else self._snapshot_revision_limit + 1,
                ),
            ).fetchall()
        if self._snapshot_revision_limit is not None and len(rows) > self._snapshot_revision_limit:
            raise ReferenceDataError("Calendar revisions exceed the inspection budget.")
        entries = [TradingDayEntry.model_validate_json(str(row["entry_json"])) for row in rows]
        if any(
            _sha256_canonical(json.loads(str(row["entry_json"]))) != row["record_checksum_sha256"]
            for row in rows
        ):
            raise ReferenceDataError("Calendar revision checksum mismatch.")
        return ExchangeCalendar.from_revision_log(entries)

    def calendar_synthetic_revisions(
        self, start_date: date, end_date: date
    ) -> set[tuple[date, int]]:
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT trading_date, revision FROM exchange_calendar_entries "
                "WHERE is_synthetic = 1 AND trading_date BETWEEN ? AND ?",
                (start_date.isoformat(), end_date.isoformat()),
            ).fetchall()
        return {(date.fromisoformat(row["trading_date"]), int(row["revision"])) for row in rows}

    def verify_synthetic_calendar_provenance(self, entries: tuple[TradingDayEntry, ...]) -> None:
        """Verify selected revisions against the archive's synthetic-import marker and payload."""
        with self._read_conn() as conn:
            for entry in entries:
                row = conn.execute(
                    "SELECT entry_json, is_synthetic FROM exchange_calendar_entries "
                    "WHERE trading_date = ? AND revision = ?",
                    (entry.trading_date.isoformat(), entry.revision),
                ).fetchone()
                if (
                    row is None
                    or not row["is_synthetic"]
                    or TradingDayEntry.model_validate_json(str(row["entry_json"])) != entry
                ):
                    raise ReferenceDataError(
                        f"Calendar entry {entry.trading_date} has no matching synthetic import."
                    )

    def load_corporate_action_ledger(self) -> CorporateActionLedger:
        """Load all revisioned corporate actions into `CorporateActionLedger`."""
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT record_json FROM corporate_actions ORDER BY action_id, revision"
            ).fetchall()
        records = [CorporateActionRecord.model_validate_json(str(r["record_json"])) for r in rows]
        return CorporateActionLedger(records)

    def load_constituent_registry(self) -> HistoricalConstituentRegistry:
        """Load all revisioned constituent membership records and coverage windows."""
        with self._read_conn() as conn:
            member_rows = conn.execute(
                "SELECT record_json FROM index_constituents ORDER BY record_id, revision"
            ).fetchall()
            cov_rows = conn.execute(
                "SELECT record_json FROM index_coverage_windows ORDER BY coverage_id, revision"
            ).fetchall()
        return HistoricalConstituentRegistry(
            records=[
                IndexConstituentRecord.model_validate_json(str(r["record_json"]))
                for r in member_rows
            ],
            coverage_windows=[
                IndexCoverageWindow.model_validate_json(str(r["record_json"])) for r in cov_rows
            ],
        )

    def load_lifecycle_events(
        self, *, instrument_id: str | None = None
    ) -> tuple[InstrumentLifecycleEvent, ...]:
        """Return ordered lifecycle events, optionally filtered by `instrument_id`."""
        with self._read_conn() as conn:
            if instrument_id is not None:
                rows = conn.execute(
                    "SELECT record_json FROM instrument_lifecycle_events "
                    "WHERE instrument_id = ? ORDER BY effective_date, event_id",
                    (instrument_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT record_json FROM instrument_lifecycle_events "
                    "ORDER BY instrument_id, effective_date, event_id"
                ).fetchall()
        return tuple(
            InstrumentLifecycleEvent.model_validate_json(str(r["record_json"])) for r in rows
        )

    def load_governance_policies(self) -> tuple[SourceGovernanceRecord, ...]:
        """Return latest governance record per external data source."""
        with self._read_conn() as conn:
            rows = conn.execute(
                """
                SELECT p1.record_json
                FROM source_governance_policies p1
                INNER JOIN (
                    SELECT source_id, MAX(revision) AS max_rev
                    FROM source_governance_policies
                    GROUP BY source_id
                ) p2 ON p1.source_id = p2.source_id AND p1.revision = p2.max_rev
                ORDER BY p1.source_id
                """
            ).fetchall()
        return tuple(
            SourceGovernanceRecord.model_validate_json(str(r["record_json"])) for r in rows
        )

    def describe_coverage(
        self,
        *,
        index_id: str = "NSE:IDX:NIFTY50",
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> dict[str, Any]:
        """Return reference coverage summary distinguishing synthetic vs verified status."""
        cal = self.load_calendar()
        cal_dates = sorted(self._all_calendar_dates())
        actions = self.load_corporate_action_ledger().latest_records()
        constituents = self.load_constituent_registry()
        gov = self.load_governance_policies()

        with self._read_conn() as conn:
            synth_row = conn.execute(
                "SELECT EXISTS("
                "SELECT 1 FROM reference_import_batches WHERE is_synthetic = 1"
                ") AS has_synth"
            ).fetchone()
            contains_synthetic = bool(synth_row["has_synth"])

        missing_cal_dates: list[str] = []
        if start_date is not None and end_date is not None:
            _, missing = cal.has_full_coverage(start_date, end_date)
            missing_cal_dates = [d.isoformat() for d in missing]
            cov_ok, cov_gaps = constituents.has_complete_coverage(
                index_id, start_date=start_date, end_date=end_date
            )
        else:
            cov_windows = [
                w for w in constituents.latest_coverage_windows() if w.index_id == index_id
            ]
            cov_ok = bool(cov_windows) and all(w.is_complete for w in cov_windows)
            cov_gaps = ()

        unapproved_sources = [
            g.source_id
            for g in gov
            if g.verification_status != VerificationStatus.VERIFIED
            or not g.derived_research_approved
        ]
        blockers: list[str] = []
        if not cal_dates:
            blockers.append("No verified exchange calendar dates recorded.")
        if missing_cal_dates:
            blockers.append(
                f"Missing exchange calendar coverage for {len(missing_cal_dates)} dates."
            )
        if not cov_ok:
            blockers.append(f"Index constituent coverage for {index_id} is missing or incomplete.")
        if contains_synthetic:
            blockers.append("Repository contains synthetic fixture records (non-authoritative).")
        if unapproved_sources:
            blockers.append(
                f"Unverified governance approval on sources: {', '.join(unapproved_sources)}"
            )

        return {
            "calendar_verified_dates": len(cal_dates),
            "calendar_trading_dates": len(cal.verified_trading_dates()),
            "missing_calendar_dates": missing_cal_dates,
            "corporate_actions_count": len(actions),
            "constituent_records_count": len(constituents.latest_records()),
            "index_id": index_id,
            "index_coverage_complete": cov_ok,
            "index_coverage_gaps": [
                {"from": g[0].isoformat(), "to": g[1].isoformat()} for g in cov_gaps
            ],
            "contains_synthetic_fixtures": contains_synthetic,
            "authoritative_research_ready": len(blockers) == 0,
            "blocking_reasons": blockers,
        }

    def _all_calendar_dates(self) -> list[date]:
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT DISTINCT trading_date FROM exchange_calendar_entries ORDER BY trading_date"
            ).fetchall()
        return [date.fromisoformat(str(r["trading_date"])) for r in rows]

    def _describe_snapshot(
        self,
        ts: datetime,
        constituents: HistoricalConstituentRegistry,
    ) -> ReferenceSnapshot:
        cal = self.load_calendar()
        actions = self.load_corporate_action_ledger().latest_records()
        lifecycle = self.load_lifecycle_events()
        gov = self.load_governance_policies()
        cov_summary = self.describe_coverage()

        cal_payload = [cal.get_entry(d).model_dump(mode="json") for d in self._all_calendar_dates()]
        fingerprint_payload = {
            "schema_version": REFERENCE_DB_SCHEMA_VERSION,
            "calendar": cal_payload,
            "corporate_actions": [a.model_dump(mode="json") for a in actions],
            "constituents": [c.model_dump(mode="json") for c in constituents.latest_records()],
            "coverage_windows": [
                w.model_dump(mode="json") for w in constituents.latest_coverage_windows()
            ],
            "lifecycle_events": [e.model_dump(mode="json") for e in lifecycle],
            "governance": [g.model_dump(mode="json") for g in gov],
        }
        fingerprint = _sha256_canonical(fingerprint_payload)
        snapshot_id = f"refsnap_{fingerprint[:24]}"

        return ReferenceSnapshot(
            snapshot_id=snapshot_id,
            created_at_utc=ts,
            calendar_count=len(cal_payload),
            corporate_action_count=len(actions),
            constituent_record_count=len(constituents.latest_records()),
            lifecycle_event_count=len(lifecycle),
            governance_record_count=len(gov),
            content_fingerprint_sha256=fingerprint,
            contains_synthetic_fixtures=bool(cov_summary["contains_synthetic_fixtures"]),
            authoritative_research_ready=bool(cov_summary["authoritative_research_ready"]),
            blocking_reasons=tuple(str(b) for b in cov_summary["blocking_reasons"]),
        )

    def verify_constituent_snapshot(
        self, snapshot_id: str
    ) -> tuple[ReferenceSnapshot, HistoricalConstituentRegistry]:
        """Bind captured constituent records to the current archived reference identity."""
        expected = self.get_snapshot(snapshot_id)
        if self._snapshot_revision_limit is not None:
            with self._read_conn() as conn:
                for table in (
                    "exchange_calendar_entries",
                    "corporate_actions",
                    "index_constituents",
                    "index_coverage_windows",
                    "instrument_lifecycle_events",
                    "source_governance_policies",
                ):
                    count = conn.execute(
                        f"SELECT COUNT(*) FROM (SELECT 1 FROM {table} LIMIT ?)",  # noqa: S608
                        (self._snapshot_revision_limit + 1,),
                    ).fetchone()
                    if count[0] > self._snapshot_revision_limit:
                        raise ReferenceDataError("Snapshot exceeds the inspection revision budget.")
        constituents = self.load_constituent_registry()
        actual = self._describe_snapshot(expected.created_at_utc, constituents)
        if actual != expected:
            raise ReferenceDataError(
                "Reference repository no longer matches the selected snapshot."
            )
        return expected, constituents

    def get_snapshot(self, snapshot_id: str) -> ReferenceSnapshot:
        """Load an exact historical `ReferenceSnapshot` record by ID."""
        with self._read_conn() as conn:
            row = conn.execute(
                "SELECT snapshot_json FROM reference_snapshots WHERE snapshot_id = ?",
                (snapshot_id,),
            ).fetchone()
        if row is None:
            raise ReferenceDataError(f"Unknown reference snapshot_id: {snapshot_id!r}")
        return ReferenceSnapshot.model_validate_json(str(row["snapshot_json"]))


class ReferenceDataRepository(ReferenceDataReader):
    """Single-host SQLite operational repository for historical reference truths and revisions.

    Design note: Stored in its own `reference_data.sqlite` rather than inside `catalog.sqlite`
    (market-data Parquet manifests) or `ingestion_ops.sqlite` (job leases and rate limits)
    so slow-changing cross-dataset reference truths maintain clean versioning, revision
    histories, and independent snapshot hashes without lock contention with ingestion workers.
    """

    _snapshot_revision_limit = None

    def __init__(
        self,
        db_path: Path,
        *,
        expected_schema_version: str = REFERENCE_DB_SCHEMA_VERSION,
        wal_mode: bool = True,
        busy_timeout_ms: int = 5_000,
        seed_default_governance: bool = True,
    ) -> None:
        if expected_schema_version not in SUPPORTED_REFERENCE_DB_SCHEMA_VERSIONS:
            raise ReferenceDataError(
                f"Unsupported reference DB schema version: {expected_schema_version!r}"
            )
        self._db_path = db_path
        self._schema_version = expected_schema_version
        self._wal_mode = wal_mode
        self._busy_timeout_ms = busy_timeout_ms
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema(seed_default_governance=seed_default_governance)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._db_path,
            timeout=self._busy_timeout_ms / 1000.0,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms}")
        if self._wal_mode:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def _init_schema(self, *, seed_default_governance: bool) -> None:
        now_iso = datetime.now(UTC).isoformat()
        with self._connect() as ddl_conn:
            ddl_conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS reference_schema_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS reference_import_batches (
                    import_id TEXT PRIMARY KEY,
                    source_id TEXT NOT NULL,
                    is_synthetic INTEGER NOT NULL,
                    payload_checksum_sha256 TEXT NOT NULL,
                    schema_version TEXT NOT NULL,
                    imported_at_utc TEXT NOT NULL,
                    source_document TEXT,
                    notes TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS exchange_calendar_entries (
                    trading_date TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    is_trading_day INTEGER NOT NULL,
                    day_status TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    is_synthetic INTEGER NOT NULL,
                    record_checksum_sha256 TEXT NOT NULL,
                    entry_json TEXT NOT NULL,
                    ingested_at_utc TEXT NOT NULL,
                    import_id TEXT NOT NULL REFERENCES reference_import_batches(import_id),
                    PRIMARY KEY (trading_date, revision)
                );

                CREATE TABLE IF NOT EXISTS corporate_actions (
                    action_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    instrument_id TEXT NOT NULL,
                    action_type TEXT NOT NULL,
                    ex_date TEXT NOT NULL,
                    effective_date TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    is_synthetic INTEGER NOT NULL,
                    record_checksum_sha256 TEXT NOT NULL,
                    record_json TEXT NOT NULL,
                    ingested_at_utc TEXT NOT NULL,
                    import_id TEXT NOT NULL REFERENCES reference_import_batches(import_id),
                    PRIMARY KEY (action_id, revision)
                );

                CREATE INDEX IF NOT EXISTS idx_corp_actions_inst_date
                    ON corporate_actions (instrument_id, ex_date);

                CREATE TABLE IF NOT EXISTS index_constituents (
                    record_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    index_id TEXT NOT NULL,
                    instrument_id TEXT NOT NULL,
                    effective_from TEXT NOT NULL,
                    effective_to TEXT,
                    source_id TEXT NOT NULL,
                    is_synthetic INTEGER NOT NULL,
                    record_checksum_sha256 TEXT NOT NULL,
                    record_json TEXT NOT NULL,
                    ingested_at_utc TEXT NOT NULL,
                    import_id TEXT NOT NULL REFERENCES reference_import_batches(import_id),
                    PRIMARY KEY (record_id, revision)
                );

                CREATE INDEX IF NOT EXISTS idx_constituents_index_inst
                    ON index_constituents (index_id, instrument_id);

                CREATE TABLE IF NOT EXISTS index_coverage_windows (
                    coverage_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    index_id TEXT NOT NULL,
                    coverage_from TEXT NOT NULL,
                    coverage_to TEXT NOT NULL,
                    is_complete INTEGER NOT NULL,
                    is_synthetic INTEGER NOT NULL,
                    source_id TEXT NOT NULL,
                    record_checksum_sha256 TEXT NOT NULL,
                    record_json TEXT NOT NULL,
                    ingested_at_utc TEXT NOT NULL,
                    import_id TEXT NOT NULL REFERENCES reference_import_batches(import_id),
                    PRIMARY KEY (coverage_id, revision)
                );

                CREATE TABLE IF NOT EXISTS instrument_lifecycle_events (
                    event_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    instrument_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    effective_date TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    is_synthetic INTEGER NOT NULL,
                    record_checksum_sha256 TEXT NOT NULL,
                    record_json TEXT NOT NULL,
                    ingested_at_utc TEXT NOT NULL,
                    import_id TEXT NOT NULL REFERENCES reference_import_batches(import_id),
                    PRIMARY KEY (event_id, revision)
                );

                CREATE TABLE IF NOT EXISTS source_governance_policies (
                    source_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    verification_status TEXT NOT NULL,
                    record_checksum_sha256 TEXT NOT NULL,
                    record_json TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (source_id, revision)
                );

                CREATE TABLE IF NOT EXISTS reference_snapshots (
                    snapshot_id TEXT PRIMARY KEY,
                    created_at_utc TEXT NOT NULL,
                    content_fingerprint_sha256 TEXT NOT NULL,
                    authoritative_research_ready INTEGER NOT NULL,
                    snapshot_json TEXT NOT NULL
                );
                """
            )
        with self._write_tx() as conn:
            meta = conn.execute(
                "SELECT value FROM reference_schema_meta WHERE key = 'schema_version'"
            ).fetchone()
            if meta is None:
                conn.execute(
                    "INSERT INTO reference_schema_meta (key, value) VALUES ('schema_version', ?)",
                    (self._schema_version,),
                )
            elif str(meta["value"]) != self._schema_version:
                raise ReferenceDataError(
                    f"Reference DB schema mismatch: found {meta['value']!r}, "
                    f"expected {self._schema_version!r}."
                )

            if seed_default_governance:
                existing_gov = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM source_governance_policies"
                ).fetchone()
                if int(existing_gov["cnt"]) == 0:
                    for policy in default_external_source_governance():
                        payload = policy.model_dump(mode="json")
                        checksum = _sha256_canonical(payload)
                        conn.execute(
                            """
                            INSERT INTO source_governance_policies (
                                source_id, revision, verification_status,
                                record_checksum_sha256, record_json, updated_at_utc
                            ) VALUES (?, ?, ?, ?, ?, ?)
                            """,
                            (
                                policy.source_id,
                                1,
                                policy.verification_status.value,
                                checksum,
                                json.dumps(payload, sort_keys=True),
                                now_iso,
                            ),
                        )

    def _upsert_versioned_record(
        self,
        conn: sqlite3.Connection,
        *,
        table: str,
        pk_cols: tuple[str, str],
        pk_vals: tuple[str, int],
        checksum: str,
        insert_sql: str,
        insert_params: tuple[Any, ...],
    ) -> str:
        col_a, col_b = pk_cols
        # Table and PK column names are fixed internal constants only.
        existing = conn.execute(
            f"SELECT record_checksum_sha256 FROM {table} WHERE {col_a} = ? AND {col_b} = ?",  # noqa: S608
            pk_vals,
        ).fetchone()
        if existing is not None:
            if str(existing["record_checksum_sha256"]) == checksum:
                return "skipped"
            raise ReferenceConflictError(
                f"Conflicting revision overwrite blocked in {table} for {pk_vals!r}."
            )
        conn.execute(insert_sql, insert_params)
        return "inserted"

    def import_bundle(
        self,
        bundle: LocalFixtureBundle,
        *,
        import_id: str | None = None,
        imported_at_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Idempotently import a reference fixture bundle with full conflict & coverage checks."""
        now_iso = (imported_at_utc or datetime.now(UTC)).astimezone(UTC).isoformat()
        bundle_payload = bundle.model_dump(mode="json")
        bundle_checksum = _sha256_canonical(bundle_payload)
        resolved_import_id = import_id or f"imp_{bundle_checksum[:24]}"

        with self._write_tx() as conn:
            prev_batch = conn.execute(
                "SELECT payload_checksum_sha256 FROM reference_import_batches WHERE import_id = ?",
                (resolved_import_id,),
            ).fetchone()
            if prev_batch is not None:
                if str(prev_batch["payload_checksum_sha256"]) == bundle_checksum:
                    return {
                        "status": "IDEMPOTENT_NOOP",
                        "import_id": resolved_import_id,
                        "payload_checksum_sha256": bundle_checksum,
                        "inserted": 0,
                        "skipped": 0,
                    }
                raise ReferenceConflictError(
                    f"Import batch {resolved_import_id!r} already exists with different content."
                )

            conn.execute(
                """
                INSERT INTO reference_import_batches (
                    import_id, source_id, is_synthetic, payload_checksum_sha256,
                    schema_version, imported_at_utc, source_document, notes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    resolved_import_id,
                    bundle.provenance.source_id,
                    int(bundle.is_synthetic),
                    bundle_checksum,
                    bundle.schema_version,
                    now_iso,
                    bundle.provenance.source_document,
                    bundle.provenance.notes,
                ),
            )

            inserted = 0
            skipped = 0
            is_synth = int(bundle.is_synthetic)

            for entry in bundle.calendar_entries:
                payload = entry.model_dump(mode="json")
                checksum = _sha256_canonical(payload)
                if entry.day_status is None:  # pragma: no cover - enforced by model validator
                    raise ReferenceDataError("Calendar entry missing required day_status.")
                res = self._upsert_versioned_record(
                    conn,
                    table="exchange_calendar_entries",
                    pk_cols=("trading_date", "revision"),
                    pk_vals=(entry.trading_date.isoformat(), entry.revision),
                    checksum=checksum,
                    insert_sql="""
                        INSERT INTO exchange_calendar_entries (
                            trading_date, revision, is_trading_day, day_status, source_id,
                            is_synthetic, record_checksum_sha256, entry_json,
                            ingested_at_utc, import_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    insert_params=(
                        entry.trading_date.isoformat(),
                        entry.revision,
                        int(entry.is_trading_day),
                        entry.day_status.value,
                        entry.source_id,
                        is_synth,
                        checksum,
                        json.dumps(payload, sort_keys=True),
                        now_iso,
                        resolved_import_id,
                    ),
                )
                inserted += int(res == "inserted")
                skipped += int(res == "skipped")

            for action in bundle.corporate_actions:
                payload = action.model_dump(mode="json")
                checksum = _sha256_canonical(payload)
                res = self._upsert_versioned_record(
                    conn,
                    table="corporate_actions",
                    pk_cols=("action_id", "revision"),
                    pk_vals=(action.action_id, action.revision),
                    checksum=checksum,
                    insert_sql="""
                        INSERT INTO corporate_actions (
                            action_id, revision, instrument_id, action_type, ex_date,
                            effective_date, source_id, is_synthetic, record_checksum_sha256,
                            record_json, ingested_at_utc, import_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    insert_params=(
                        action.action_id,
                        action.revision,
                        action.instrument_id,
                        action.action_type.value,
                        action.ex_date.isoformat(),
                        action.effective_date.isoformat(),
                        action.source_id,
                        is_synth,
                        checksum,
                        json.dumps(payload, sort_keys=True),
                        now_iso,
                        resolved_import_id,
                    ),
                )
                inserted += int(res == "inserted")
                skipped += int(res == "skipped")

            for member in bundle.index_constituents:
                payload = member.model_dump(mode="json")
                checksum = _sha256_canonical(payload)
                res = self._upsert_versioned_record(
                    conn,
                    table="index_constituents",
                    pk_cols=("record_id", "revision"),
                    pk_vals=(member.record_id, member.revision),
                    checksum=checksum,
                    insert_sql="""
                        INSERT INTO index_constituents (
                            record_id, revision, index_id, instrument_id, effective_from,
                            effective_to, source_id, is_synthetic, record_checksum_sha256,
                            record_json, ingested_at_utc, import_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    insert_params=(
                        member.record_id,
                        member.revision,
                        member.index_id,
                        member.instrument_id,
                        member.effective_from.isoformat(),
                        member.effective_to.isoformat() if member.effective_to else None,
                        member.source_id,
                        is_synth,
                        checksum,
                        json.dumps(payload, sort_keys=True),
                        now_iso,
                        resolved_import_id,
                    ),
                )
                inserted += int(res == "inserted")
                skipped += int(res == "skipped")

            for cov in bundle.index_coverage:
                payload = cov.model_dump(mode="json")
                checksum = _sha256_canonical(payload)
                res = self._upsert_versioned_record(
                    conn,
                    table="index_coverage_windows",
                    pk_cols=("coverage_id", "revision"),
                    pk_vals=(cov.coverage_id, cov.revision),
                    checksum=checksum,
                    insert_sql="""
                        INSERT INTO index_coverage_windows (
                            coverage_id, revision, index_id, coverage_from, coverage_to,
                            is_complete, is_synthetic, source_id, record_checksum_sha256,
                            record_json, ingested_at_utc, import_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    insert_params=(
                        cov.coverage_id,
                        cov.revision,
                        cov.index_id,
                        cov.coverage_from.isoformat(),
                        cov.coverage_to.isoformat(),
                        int(cov.is_complete),
                        is_synth,
                        cov.source_id,
                        checksum,
                        json.dumps(payload, sort_keys=True),
                        now_iso,
                        resolved_import_id,
                    ),
                )
                inserted += int(res == "inserted")
                skipped += int(res == "skipped")

            for event in bundle.lifecycle_events:
                payload = event.model_dump(mode="json")
                checksum = _sha256_canonical(payload)
                res = self._upsert_versioned_record(
                    conn,
                    table="instrument_lifecycle_events",
                    pk_cols=("event_id", "revision"),
                    pk_vals=(event.event_id, 1),
                    checksum=checksum,
                    insert_sql="""
                        INSERT INTO instrument_lifecycle_events (
                            event_id, revision, instrument_id, event_type, effective_date,
                            source_id, is_synthetic, record_checksum_sha256,
                            record_json, ingested_at_utc, import_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    insert_params=(
                        event.event_id,
                        1,
                        event.instrument_id,
                        event.event_type.value,
                        event.effective_date.isoformat(),
                        event.source_id,
                        is_synth,
                        checksum,
                        json.dumps(payload, sort_keys=True),
                        now_iso,
                        resolved_import_id,
                    ),
                )
                inserted += int(res == "inserted")
                skipped += int(res == "skipped")

            for gov in bundle.governance_records:
                payload = gov.model_dump(mode="json")
                checksum = _sha256_canonical(payload)
                max_rev_row = conn.execute(
                    "SELECT COALESCE(MAX(revision), 0) AS max_rev "
                    "FROM source_governance_policies WHERE source_id = ?",
                    (gov.source_id,),
                ).fetchone()
                next_rev = int(max_rev_row["max_rev"]) + 1
                if next_rev > 1:
                    prev_gov = conn.execute(
                        "SELECT record_checksum_sha256 FROM source_governance_policies "
                        "WHERE source_id = ? AND revision = ?",
                        (gov.source_id, next_rev - 1),
                    ).fetchone()
                    if prev_gov is not None and str(prev_gov["record_checksum_sha256"]) == checksum:
                        skipped += 1
                        continue
                conn.execute(
                    """
                    INSERT INTO source_governance_policies (
                        source_id, revision, verification_status,
                        record_checksum_sha256, record_json, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        gov.source_id,
                        next_rev,
                        gov.verification_status.value,
                        checksum,
                        json.dumps(payload, sort_keys=True),
                        now_iso,
                    ),
                )
                inserted += 1

            # Verify constituent interval non-contradiction across active records before COMMIT.
            if bundle.index_constituents or bundle.index_coverage:
                member_rows = conn.execute(
                    "SELECT record_json FROM index_constituents ORDER BY record_id, revision"
                ).fetchall()
                cov_rows = conn.execute(
                    "SELECT record_json FROM index_coverage_windows ORDER BY coverage_id, revision"
                ).fetchall()
                HistoricalConstituentRegistry(
                    records=[
                        IndexConstituentRecord.model_validate_json(str(r["record_json"]))
                        for r in member_rows
                    ],
                    coverage_windows=[
                        IndexCoverageWindow.model_validate_json(str(r["record_json"]))
                        for r in cov_rows
                    ],
                )

        return {
            "status": "IMPORTED",
            "import_id": resolved_import_id,
            "payload_checksum_sha256": bundle_checksum,
            "inserted": inserted,
            "skipped": skipped,
        }

    def create_snapshot(self, *, now_utc: datetime | None = None) -> ReferenceSnapshot:
        """Persist and return a reproducible SHA-256 fingerprint of active reference data."""
        ts = (now_utc or datetime.now(UTC)).astimezone(UTC)
        snap = self._describe_snapshot(ts, self.load_constituent_registry())
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO reference_snapshots (
                    snapshot_id, created_at_utc, content_fingerprint_sha256,
                    authoritative_research_ready, snapshot_json
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    snap.snapshot_id,
                    snap.created_at_utc.isoformat(),
                    snap.content_fingerprint_sha256,
                    int(snap.authoritative_research_ready),
                    json.dumps(snap.model_dump(mode="json"), sort_keys=True),
                ),
            )
        return snap
