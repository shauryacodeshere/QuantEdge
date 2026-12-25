# QuantEdge — Project Progress Log

- **Development checkpoint v0.5.0** — Owner-approved synthetic research through Phase 2E. Final integrated verification passed with 171 tests.
- **Last Updated:** 2026-12-11
- **Default Execution Mode:** `research` (`live` execution disabled and blocked)

---

## 1. Completed Work

### Phase 0 & Phase 0.1 *(Tagged `v0.1.0`)*
- Established modular-monolith architecture, governance docs, `quantedge.core` (immutable config, unified loading, recursive log sanitization), minimal CLI, and AST boundary tests.

### Phase 1A & Phase 1A.1 *(Tagged `v0.2.0`)*
- Canonical contracts & registry (`src/quantedge/market_data/`), `Int64 * 10_000` fixed-point encoding (`ADR-012`), `O(N)` session-aware aggregation, vectorized validation, atomic Parquet/DuckDB POC (`src/quantedge/storage/`), and 1M-row benchmarks (`0.9730s` validate, `0.9661s` 5m agg, `0.4111s` 60m agg, `0.3601s` 1d agg).

### Phase 1B (`v0.3.0`): Provider Abstraction, Security Hardening & Bounded FYERS Verification
- **Dependency (`pyproject.toml`, `uv.lock`):** Added `httpx>=0.27,<1.0` for a minimal, strictly typed read-only REST client (`ADR-014`); bumped package metadata to `0.3.0`.
- **Configuration & CLI (`core/config.py`, `cli.py`, `.env.example`):**
  - Added validated FYERS non-secret configuration (`fyers_plan`, `fyers_token_file`, `fyers_api_base_url`, timeouts, retries, max request day limits, optional rate-limit overrides).
  - Updated CLI phase label to `phase-1b-ingestion-foundation` while keeping `health-check` strictly offline (`broker_connectivity_checked: false`, `market_data_verified: false`).
  - Added local auth CLI commands: `fyers-auth-url`, `fyers-exchange-auth` (interactive `getpass` hidden redirect input), and `fyers-auth-status`.
- **Provider-Independent Contracts (`src/quantedge/ingestion/contracts.py`, `exceptions.py`, `http.py`, `rate_limiter.py`):**
  - Defined `HistoricalDataProvider`, `ProviderSymbolResolver` (`RegistrySymbolResolver` with `resolve_provider_symbol_for_range`), `ProviderCapabilities`, `AuthenticationState`, `HistoricalCandleRequest`, `HistoricalCandleResponse`, `RequestProvenance`, `HttpTransport`, and `MultiWindowRateLimiter` (conservative Standard & Prime defaults).
- **FYERS Adapter, Auth Security Patch & Empirical Fixes (`fyers_auth.py`, `fyers_client.py`, `fyers_adapter.py`, `probe.py`, `ADR-015`–`ADR-017`):**
  - Implemented FYERS v3 manual OAuth auth flow (`06:30 IST` daily expiry, `0600` local token storage + `0600` single-use expiring CSRF `state`), read-only `GET /data/history` REST client (`parse_float=Decimal`, backoff + jitter + `Retry-After`, `HTTP 422 / code=-50` -> `InvalidHistoryRequestError`), canonical normalizer (`EQUITY`/`INDEX`, `1m`/`1d`, `AdjustmentStatus.UNVERIFIED`, `1D` midnight-UTC session mapping), and bounded `CoverageProbe` workflow.
- **Phase 1B.2 Cumulative HTTP Attempt Reconciliation (`2026-12-09`):**
  - **Network-enabled live HTTP calls to `api-t1.fyers.in`:** **24 / 24** total (`1` Step 1 `RELIANCE 1m` sanity + `22` Step 2 probe matrix + `1` Step 3 `RELIANCE 1m` 364-day depth check; `0` network retries triggered; `20` returned `200 OK`, `4` returned `HTTP 422 / code=-50`).
  - **Local sandboxed socket-blocked attempts (never reached network):** **25** `ProviderNetworkError: ConnectError` attempts (`1` Step 1 + `23` Step 2 under `max_attempts=23` cap with `max_retries=1` + `1` Step 3).
- **Empirically Verified Findings vs Remaining Assumptions:**
  - *Empirically Verified:* Live auth (`AUTHENTICATED`, `200 OK`) across `NSE:RELIANCE-EQ`, `NSE:TCS-EQ`, `NSE:HDFCBANK-EQ`, `NSE:SBIN-EQ`, `NSE:INFY-EQ`, `NSE:NIFTY50-INDEX`; `1m` bar-open UTC timestamps (`09:15 IST = 03:45 UTC`); Dec 2026 `1m` payloads include `15:30–15:39 IST` post-close bars (`385/day` vs `375` regular; quarantined by `ExchangeCalendar`); Dec 2025 `1m` ended at `15:29 IST` (`375/day`); `1d` midnight-UTC epochs (`00:00:00 UTC`) aligned to NSE session bounds (`ADR-017`); `NIFTY50` zero volume normalized to `None` + `NULL_VOLUME`; Standard `1m` lookback cutoff around `365` days (`200 OK` at `364d`, `422 / -50` at `366d`); `1d` depth >= `3` years (`2023-11-09..12-08`); retroactive `1:1` bonus adjustment (`RELIANCE` `2024-10-28`, `HDFCBANK` `2025-08-26`) rounded to `0.01` INR.
  - *Assumed / Unverified:* Cash-dividend adjustment behavior (`AdjustmentStatus.UNVERIFIED` preserved), unadjusted raw price availability, full-universe >3y `1d` depth, Prime `1m` depth beyond 1 year, illiquid mid/small-cap zero-trade intervals, official NSE holiday & special-session feeds, point-in-time Nifty 50/500 constituents & delistings, and FYERS retention/licensing terms.

### Phase 1C.1: Historical Data Warehouse Architecture, Storage Foundation & Hardening (`2026-12-09`)
- **Configuration & Git Hygiene (`core/config.py`, `.gitignore`, `.env.example`):** Extended `AppSettings` with validated `warehouse_*` settings (`ZSTD`, `100_000` row groups, `16` hash buckets, `WAL` SQLite catalog schema `1.1.0`, `resolved_warehouse_root`), keeping `.env` and `secrets/` untouched and gitignoring `*.sqlite-wal`, `*.sqlite-shm`, and `*.catalog.lock`.
- **Warehouse Contracts & Path Safety (`src/quantedge/storage/contracts.py`, `exceptions.py`):** Implemented `WarehouseLayer` (`BRONZE`, `SILVER`, `GOLD`, `QUARANTINE`, `STAGING`), `DatasetLifecycleState` (`BUILDING`/`SEALED`), `DatasetSnapshot`, `PublicationBatchRecord`, `IntegrityCheckMode` (`CHECKSUM`/`FAST_STAT`), `DatasetIdentity` (`inherits_parent_records=False`), `PartitionKey`, `FileManifest`, `QuarantineRecord`, `GovernanceStatus`, `BronzePayloadSpec`/`BronzeStore` (rejecting sensitive keys), `GoldDatasetSpec`/`GoldStore`, `CandleQuery`/`CandleQueryResult`, `IntegrityReport`, `RecoveryReport`, strict path-traversal containment (`resolve_safe_path`), and deterministic BLAKE2b bucket hashing (`partition_bucket_id`).
- **SQLite Operational Catalog (`src/quantedge/storage/catalog.py`):** Built transactional `sqlite3` catalog (`schema 1.1.0`, `WAL`, `synchronous=FULL`, `foreign_keys=ON`, `BEGIN IMMEDIATE`, local POSIX `flock` single-writer lock) tracking `datasets` (lifecycle, health, buckets, snapshot digest), `partitions`, `publication_batches`, `file_manifests`, `file_instruments`, and `quarantine_events` with zero candle rows stored in SQLite.
- **Safe Parquet Warehouse & DuckDB Reader (`src/quantedge/storage/warehouse.py`, `ADR-018`, `ADR-019`):** Implemented batch-atomic two-phase crash-recoverable publication (`quarantine -> pre-check all partitions -> batch STAGING files + fsync + SHA-256 -> os.replace all -> single atomic SQLite commit`), `seal_dataset()`, logical candle deduplication/conflict rejection (including availability/provenance changes), config-drift rejection, holistic mid-batch recovery, and integrity-aware DuckDB queries (`query_candles`, `iter_candle_batches`).
- **Comparative ~1M-Row Benchmark (`scripts/benchmark_warehouse.py`, M2 `arm64`, `1,012,500` synthetic `1m` rows, 50 instruments, 54 days):**
  - *Large Batch (1 batch):* `4.1036s` publish+seal, `42` files (`24.40 MiB` ZSTD, `594.79 KiB` avg, `6.73x` vs `164.27 MiB` Polars), catalog reg `0.0725s` (`184.0 KiB` SQLite), heap `222.87 MiB`, RSS `1197.56 MiB`, single-inst query `0.0979s` (`3` files), 10-inst 1m query `0.0375s` (`5` files), `verify_integrity()` `0.0259s`.
  - *Incremental Daily Writes (54 batches):* `10.4884s` publish+seal, `756` files (`30.49 MiB` ZSTD, `41.30 KiB` avg, `5.39x`), catalog reg `1.2554s` (`1616.0 KiB` SQLite), heap `7.96 MiB`, RSS `873.23 MiB`, single-inst query `0.0437s` (`54` files), 10-inst 1m query `0.0757s` (`100` files), `verify_integrity()` `0.1721s`.
- **Verification:** `56` unit/integration tests passing (including lifecycle sealing, mid-batch fault injection, integrity-aware query failures & corruption checks), Ruff lint/format clean, strict `mypy` clean (`40` source files).

### Phase 1C.2: Resumable Historical Ingestion Orchestration (`2026-12-09`)
- **Configuration & Operational DB Separation (`core/config.py`, `.env.example`, `ingestion/ops_db.py`, `ADR-020`):**
  - Added non-secret `ingestion_*` configuration fields (`resolved_ingestion_ops_db_path`, `ingestion_default_max_attempts=3`, `ingestion_job_lease_seconds=300`, `ingestion_allow_real_provider_archival=False`, `ingestion_allow_real_provider_execution=False`) and updated `warehouse_catalog_schema_version` default to `1.2.0`.
  - Separated `ingestion_ops.sqlite` (`WAL`, `BEGIN IMMEDIATE`, schema `1.1.0` migrated non-destructively from `1.0.0`) from `catalog.sqlite` (`1.2.0` non-destructively migrated from `1.1.0`) so rate-limit reservations and worker leases never block Parquet storage locks.
- **Deterministic Planner & Persistent Job Store (`ingestion/planner.py`, `jobs.py`, `job_store.py`):**
  - Implemented `IngestionPlanner` (half-open UTC `[start, end)`, unfinished candle cutoffs, symbol-change boundary splitting, non-overlapping provider epochs, `max_window_days`/`max_jobs` bounds, and `coverage_verified=False`).
  - Implemented `SQLiteJobStore` enforcing `ALLOWED_JOB_TRANSITIONS` across `9` states (`PENDING`..`CANCELLED`), monotonic `lease_token` fencing, active lease expiry checks, durable `record_attempt_dispatched()` + `checkpoint_pre_publish()`, `recover_abandoned_jobs()`, `resume_auth_blocked_jobs()`, and non-destructive cancellations.
- **Cross-Process Persistent Rate Limiter (`ingestion/rate_limiter.py`):**
  - Defined `RateLimiter` `Protocol` and `PersistentSQLiteRateLimiter` wired into `FyersRestClient` at the HTTP transport boundary (`CONFIRMED_RESPONSE`, `AMBIGUOUS_NETWORK_ERROR`, `RESERVED_INFLIGHT`), retaining conservative Standard (`4/s`, `40/m`, `4,000/d`) and Prime (`8/s`, `400/m`, `400,000/d`) defaults, persisted `Retry-After` cooldowns, and `clock_watermark` rollback protection.
- **Secret-Free Revision-Preserving Bronze Archival (`storage/contracts.py`, `catalog.py`, `warehouse.py`):**
  - Implemented `archive_bronze_payload`, `read_bronze_payload`, `verify_bronze_artifact`, `1.1.0 -> 1.2.0` in-place catalog migration + `quarantine_events.write_idempotency_key`, recursive secret/header checks & float-cell rejection (`CANONICAL_SANITIZED_DECIMAL_JSON` fidelity), SHA-256 tamper detection, idempotent reuse vs revision separation via `(request_key, payload_sha256)`, `publication_batches.bronze_artifact_id` linkage, and fail-closed real-archival governance blocking.
- **Resumable Orchestrator & Offline CLI (`ingestion/orchestrator.py`, `cli.py`, `ADR-021`):**
  - Implemented `IngestionOrchestrator` enforcing single-attempt HTTP (`max_retries == 0`), structural `HttpxTransport` governance blocking (cannot be spoofed via `provider_is_mocked=True`), quality-preserving Silver/Quarantine reconciliation (`PARTIAL_OR_QUALITY_BLOCKED` vs `COMPLETED`), `AUTH_BLOCKED` pauses, fenced `checkpoint_pre_publish()`, and `BUILDING` Silver publication without auto-sealing.
  - Added offline CLI commands: `ingestion-plan`, `ingestion-status`, `ingestion-quota`, `ingestion-recover`, and governance-blocked `ingestion-execute` (`exit 2`).
- **Bounded Synthetic Orchestration Benchmark (`scripts/benchmark_ingestion.py`, M2 `arm64`, 10 instruments, 20 days, 5d windows -> 40 jobs / `75,000` `1m` rows):**
  - Planning `0.0035s`, job persist `0.006s`, 40 claim+transition cycles `0.1003s`, 50 persistent quota reservations `0.1254s` (`2.508 ms/slot`), end-to-end mocked ingestion throughput `18.2218s` (`2.20 jobs/s`, `4,116.0 rows/s`), restart & recovery `0.2951s`, artifacts `40` Silver Parquet + `40` Bronze JSON (`212.0 KiB` catalog, `156.0 KiB` ops DB), peak Python heap `6.00 MiB`, peak RSS `175.09 MiB`.
- **Verification:** `72` unit & integration tests passing (including Phase 1C.2 final audit hardening regressions for partial-quarantine recovery, `lease_token` fencing, pre-dispatch crash budgets, one-attempt HTTP enforcement, and Bronze fidelity/governance resistance), Ruff lint/format clean, strict `mypy` clean (`45` source files).

### Phase 1C.3: Historical Reference Data, Point-in-Time Integrity & Lease Boundary Hardening (`2026-12-10`)
- **Reference Data Package & Operational Repository (`src/quantedge/reference_data/`, `core/config.py`, `storage/contracts.py`, `ADR-022`, `ADR-023`):**
  - Added cohesive `reference_data` module (`contracts.py`, `exceptions.py`, `corporate_actions.py`, `constituents.py`, `governance.py`, `repository.py`, `fixtures.py`) enforcing AST boundary isolation from `storage`, `ingestion`, `execution`, `risk`, and external broker SDKs.
  - Built dedicated `reference_data.sqlite` (`WAL`, `BEGIN IMMEDIATE`, schema `1.0.0`, SHA-256 checksums, idempotent `LocalFixtureBundle` imports, revision histories, conflict rejection, and reproducible `ReferenceSnapshot` fingerprints linked into `GovernanceStatus.reference_snapshot_id`).
- **Session Calendar, Lifecycle & FYERS Session Policy (`market_data/sessions.py`, `instruments.py`, `registry.py`, `candles.py`, `validation.py`, `ingestion/fyers_adapter.py`, `ingestion/planner.py`, `ADR-025`):**
  - Extended `ExchangeCalendar` with multi-segment `ExchangeSessionSegment` schedules, calendar revisions (`from_revision_log`), and explicit `CalendarDayStatus` (`KNOWN_CLOSED_*` vs `MISSING_CALENDAR_COVERAGE`), rejecting intraday bars inside multi-segment gaps.
  - Extended `Instrument` (schema `1.1.0`) with `InstrumentLifecycleEvent` (`LISTING`, `SYMBOL_CHANGE`, `TEMPORARY_SUSPENSION`, `RESUMPTION`, `DELISTING`, `MERGER_SUCCESSOR`) and `InstrumentTradingStatus`, preserving merger lineage (`resolve_successor_chain`) without merging series and enforcing termination/suspension + optional `require_verified_calendar` checks in `IngestionPlanner`.
  - Gated FYERS `1d` silent session fallback behind `allow_unverified_daily_fallback=False` (failing loudly on unverified dates or closed holidays) while preserving raw `15:30–15:39 IST` post-close `1m` records with `POST_CLOSE_SESSION` quality flags and exposing `filter_regular_session_candles()`.
- **Point-in-Time Corporate Actions, Constituents & Governance (`corporate_actions.py`, `constituents.py`, `governance.py`):**
  - Implemented `CorporateActionLedger` using exact `Fraction`/`Decimal` split/reverse-split/bonus factors, rejecting invented formulas for rights/mergers/demergers, isolating cash dividends in `TOTAL_RETURN_RESEARCH`, and blocking auto-adjustment on `AdjustmentStatus.UNVERIFIED` or double adjustment.
  - Implemented `HistoricalConstituentRegistry` separating effective vs `availability_time_utc` knowledge (`constituents_known_as_of`), rejecting overlapping contradictions, and blocking queries across missing coverage intervals.
  - Seeded default unapproved `SourceGovernanceRecord` entries (`VerificationStatus.UNVERIFIED`, all permission flags `False`) and a 5-item `SourceAcquisitionChecklistItem` suite across NSE calendars, corporate actions, constituents, instrument lifecycle/delistings, and FYERS retention/licensing terms.
- **Section 11 Audit Fix — Pre-Publish Lease Fencing (`ingestion/orchestrator.py`, `job_store.py`, `storage/warehouse.py`, `ADR-024`):**
  - Added `renew_lease_for_publication()`, `assert_lease_active()`, `pre_publish_fence` callback verification inside `catalog.writer_lock()` immediately before Silver file moves (`os.replace`) and catalog commit, and single-host `fcntl.flock` worker serialization (`enforce_single_worker_lock=True`). Verified via deterministic fault-injection regression that a stale worker stalled in `after_staging_write` aborts with `InvalidJobTransitionError` before any Parquet move or batch commit.
- **Offline CLI (`cli.py`):** Added `ref-sessions`, `ref-actions`, `ref-constituents`, `ref-coverage`, `ref-import-fixture` (synthetic JSON only), and `ref-governance`.
- **Verification:** `81` unit & integration tests passing (`72` baseline + `9` Phase 1C.3 tests), Ruff lint & format clean across `90` files, strict `mypy` clean across `53` source files, offline CLI & fail-closed live/real-execution blocks verified.

### Phase 1C.4: Data Quality, Coverage Reconciliation & Research Readiness (`2026-12-10`)
- **Audit Fixes Resolved (`ADR-027`, `ingestion/planner.py`, `reference_data/corporate_actions.py`, `constituents.py`, `market_data/sessions.py`):**
  - Updated `IngestionPlanner` to default to `SuspensionPolicy.EXCLUDE`, splitting contiguous trading windows around temporary suspensions into `SuspendedIntervalExclusion` records while rejecting permanent exits and wholly suspended spans.
  - Added point-in-time revision selectors (`records_known_as_of`, `ExchangeCalendar.describe_date_as_of` / `calendar_as_of`, and `action_id` deduplication in `compute_cumulative_price_factor`) so later revisions never overwrite or hide valid earlier `known_as_of_utc` history.
- **Quality Contracts, Expected Coverage & Reconciliation Engine (`src/quantedge/quality/`, `storage/catalog.py`, `ADR-026`):**
  - Implemented `expected_coverage.py` calculating calendar- and lifecycle-aware expected bar counts (`total_expected_bars=None` when calendar dates are unverified; multi-segment, shortened, & active-session `as_of_utc` clipping).
  - Implemented bounded-memory DuckDB reconciliation (`reconcile_dataset_coverage`, `SET memory_limit = '512MB'`) combining Silver manifests, `WarehouseCatalog.get_dataset_governance()`, quarantine Parquet/catalog diagnostics (excluding `POST_CLOSE_SESSION` from regular-session shortfalls to eliminate double-counting), and `SQLiteJobStore` (`NO_DATA`, failed, completed) records into non-overlapping `IntervalClassification` totals and `MissingIntervalDiagnostic` ranges.
  - Implemented strict 5-tier `ResearchReadinessAssessment` (`EXPLORATORY_ANALYSIS`, `REPRODUCIBLE_BACKTESTING`, `POINT_IN_TIME_STRATEGY_RESEARCH`, `EXECUTION_PRICE_SIMULATION`, `TOTAL_RETURN_RESEARCH`) failing closed on synthetic, unsealed, missing-availability, unverified-adjustment, or unapproved-governance datasets.
  - Added `QualityReportStore` (`warehouse_root/gold/quality_reports/<dataset_id>/<dataset_version>/`) persisting immutable SHA-256-verified report JSON revisions without adding a 4th SQLite database, plus `prioritized_acquisition_roadmap()` separating recent-pilot from long-term research prerequisites.
- **Offline CLI (`cli.py`):** Added `quality-expected-coverage`, `quality-reconcile`, `quality-missing`, `quality-report`, and `quality-readiness`, plus `prioritized_roadmap` in `ref-governance`.
- **1M-Row Benchmark (`scripts/benchmark_quality_reconciliation.py`, `arm64 / macOS-26.1`):**
  - `997,574` input rows across `52` symbols / `52` sessions (with unverified calendar gap, holiday, shortened special session, temporary suspension, `50` missing bars, duplicates, invalid OHLCV, & `POST_CLOSE_SESSION`): Silver publish `4.1692s`, exact-interval DuckDB reconciliation `8.8048s`, peak Python heap (`tracemalloc`) `14.18 MiB` (process `ru_maxrss` `1274.55 MiB` dominated by prior 1M-row Polars build), persisted report JSON `111.05 KiB`, `valid=997,194`, `expected=None` (`verified_expected=997,245`), `missing=51`, `duplicates=2`, `invalid_ohlcv=1`, `oos=376`, `quarantined=3`, `rejected=2`.
- **Phase 1C.4 Final Correctness Audit (`2026-12-10`):**
  - Upgraded `reconciler.py` from per-session count comparison to exact `(bar_open_us, bar_close_us)` DuckDB interval alignment + `COUNT(DISTINCT)` deduplication and targeted gap-island expansion + quarantine interval matching; decomposed `readiness.py` (`READINESS_POLICY_VERSION = "1.1.0"`) into shared reproducibility + shared PIT + non-contradictory per-purpose adjustment gates; froze `ingestion_evidence` (`IngestionJobEvidenceRecord` + SHA-256) and policy/as-of metadata inside `DatasetReconciliationReport` (`1.1.0`).
- **Verification:** `89` unit & integration tests passing (`86` baseline + `3` Phase 1C.4 audit regressions for equal-count timestamp mismatch, 5-purpose satisfiability/non-contradiction, and job-mutation freeze), Ruff lint/format clean across `100` files, strict `mypy` clean across `60` source files.

### Phase 1C.5A: Parquet Compaction & Controlled Pilot Preparation (`2026-12-10`)
- **Bounded-Memory Compaction & Equivalence (`src/quantedge/storage/compaction.py`, `ADR-029`):**
  - Implemented deterministic `plan_dataset_compaction()`, `compact_sealed_dataset()`, and `verify_logical_equivalence()`.
  - Groups manifests strictly within compatible `(timeframe, adjustment_status, period, bucket_id)` partitions under configurable `target_file_size_bytes`, `min_eligible_file_count`, `max_input_batch_bytes`, `max_input_file_count`, and `max_memory_budget_bytes`; carries singleton partitions forward unchanged (`CARRY_FORWARD`) so destination versions stay 100% self-contained (`inherits_parent_records=False`, `parent_version=source_version`).
  - Pre-verifies `SEALED` & `HEALTHY` source integrity via SHA-256 before reading, writes batches through existing two-phase staging & idempotent recovery (`recover_interrupted_writes`), preserves `GovernanceStatus` & `reference_snapshot_id`, verifies schema + uniqueness + order-independent DuckDB per-instrument digests + exact `EXCEPT ALL` multiset equality (`multiset_diff_row_count == 0`), and only then seals the destination version.
- **FYERS Governance Checklist & Controlled 20-Day Pilot (`configs/pilot_fyers_standard.toml`, `src/quantedge/ingestion/pilot.py`, `src/quantedge/quality/pilot_rehearsal.py`, `ADR-030`):**
  - Modeled all 8 written FYERS clarification items (`FyersGovernanceChecklistItem`, strictly `verified=False` without `written_reference_id` + `verified_at_utc`) mapped cleanly into `GovernanceStatus` and `SourceGovernanceRecord`.
  - Created declarative pilot config targeting `NSE:EQ:RELIANCE`, `NSE:EQ:TCS`, `NSE:EQ:HDFCBANK`, `NSE:EQ:SBIN`, `NSE:EQ:INFY`, and `NSE:IDX:NIFTY50` over 20 verified trading sessions (`1m` & `1d`, Standard `4/s, 40/m, 4,000/d`, `max_http_attempts=200`, explicit `PilotAbortConditions`, real execution & archival strictly locked).
  - Implemented strictly mocked offline end-to-end rehearsal (`rehearse_controlled_pilot`) spanning planning -> persistent SQLite jobs & quota -> mock transport (`1m` + `1d` + post-close `15:30 IST` quarantine + null index volume) -> `v1` seal + quality reports -> `v1 -> v1_compacted` compaction -> fresh `QualityReportStore` reports linked to `v1_compacted`.
- **Offline CLI (`src/quantedge/cli.py`):** Added `warehouse-compact-plan`, `warehouse-compact-run`, `warehouse-compact-status`, `warehouse-compact-verify`, `pilot-plan`, `pilot-rehearse`, and `pilot-governance-checklist` (all offline, `network_contacted=false`).
- **1M-Row Benchmark (`scripts/benchmark_compaction.py`, `macOS-26.1-arm64`, Python `3.12.14`):**
  - `1,012,500` synthetic `1m` rows (`50` symbols × `54` sessions written in `27` incremental batches): reduced `464 -> 48` Parquet files and `13,257,347 -> 9,757,360` bytes (`-26.4%`) in `11.068s` (`tracemalloc` peak `15.39 MiB`; OS `ru_maxrss` `573.89 -> 897.14 MiB`); single-instrument query `0.0271s -> 0.0165s`; 10-instrument query `0.1313s -> 0.0586s`; per-version SHA-256 scan `0.0817s -> 0.0123s`; `multiset_diff_row_count = 0`.
- **Verification:** `96` unit & integration tests passing (`89` baseline + `7` Phase 1C.5A unit/integration tests covering compaction planning, memory budgets, logical diffs, crash recovery, idempotency, conflict/corruption rejection, CLI, governance defaults, & mocked pilot rehearsal), Ruff lint/format clean across `106` files, strict `mypy` clean across `63` source files.

### Phase 2A: Backtesting Foundation & Deterministic Market Replay (`2026-12-11`)
- **Strategy & Proposal Contracts (`src/quantedge/strategies/`, `src/quantedge/portfolio/contracts.py`, `ADR-032`):**
  - Defined pure provider-independent `Strategy` / `StrategyContext` / `StrategyState`, `TradingSignal` / `SignalLeg`, `@dataclass(frozen=True, slots=True)` `CandleObservation` (`Int64 * 10_000` with `.open_decimal()`..`.close_decimal()`), and `ObservationBatch`, strictly depending only on `core` and `market_data`.
  - Added test-only verification strategies (`BarCountProbeStrategy`, `MultiTimeframeProbeStrategy`) and isolated pure `OrderIntent` / `OrderIntentLeg` contracts in `portfolio.contracts` (zero Phase 2B fills/accounting/cost math implemented yet), plus `"portfolio"` AST boundary checks in `tests/unit/test_architecture_boundaries.py`.
- **Monotonic Clock, Streaming Replay & Reproducibility (`src/quantedge/backtesting/`, `ADR-031`):**
  - Implemented `SimulationClock` distinguishing `bar_open_time`, `bar_close_time`, `event_time`, `availability_time`, `decision_time`, and `earliest_executable_time` (`assert_signal_not_executable_before`), blocking backward ticks, duplicate ticks, and same-bar-open fills of close signals.
  - Implemented `TimeBoundedStrategyContext` (capped per-`(instrument_id, timeframe)` `deque` buffers), fail-closed `UNKNOWN` & `OBSERVED_ONLY` availability enforcement, `SEALED` & `HEALTHY` snapshot integrity validation (`CHECKSUM` / `FAST_STAT`), synthetic vs `AUTHORITATIVE_BACKTEST` guards, bounded DuckDB streaming replay (`SET memory_limit = '512MB'`, simultaneous grouping across Arrow chunk splits, regular/special/post-close session filtering, non-fabricated missing-gap counters), `BacktestRunStore` (SHA-256 verified JSON runs), and `ReproducibilityManifest` separating unique `run_id` from deterministic `result_fingerprint_sha256`.
- **Offline CLI (`src/quantedge/cli.py`):** Added `backtest-validate-config`, `backtest-replay-synthetic`, `backtest-inspect-run`, and `backtest-diagnostics` (all offline, `network_contacted=false`).
- **1M-Row Replay Benchmark (`scripts/benchmark_backtest_replay.py`, `macOS-26.1-arm64`, Python `3.12.14`):**
  - `1,012,500` synthetic `1m` candles across `50` symbols × `54` trading days (`20,250` ticks, `375` warmup, `replay_batch_size=50,000`, `max_history_window=500`, `peak_history_buffer_items=25,000`): runtime `142.21s` (`7,119.8` candles/s with `tracemalloc` active), Python `tracemalloc` peak `82.07 MiB`, process `ru_maxrss` `538.58 -> 776.31 MiB`, and identical deterministic `result_fingerprint_sha256` across independent runs.
- **Verification:** `103` unit & integration tests passing (`96` baseline + `7` Phase 2A unit/integration tests), Ruff lint/format clean across `118` files, strict `mypy` clean across `72` source files, version `0.3.0`, live execution & real ingestion remain blocked.
- **Phase 2A Final Correctness Audit (`2026-12-11`, `ADR-033`):**
  - Hardened `AUTHORITATIVE_BACKTEST` in both `BacktestConfig` and runtime `validate_replay_dataset_and_files` / `iter_chronological_batches` / `_resolve_quality_report_ref` against diagnostic bypasses (`ALLOW_UNVERIFIED_CALENDAR`, `exclude_post_close=False`, `FAST_STAT`, `allow_unknown_availability=True`, `model_construct`), missing/stale/unready `QualityReportStore` reports, and dirty Git working trees.
  - Added `SourceIdentityRecord` (`resolve_source_identity`: Git commit SHA, dirty status scoped to code/config/lockfile, `source_code_sha256`, `lockfile_sha256`, excluding `.env`/secrets/datasets/personal files) so `ReproducibilityManifest` never reports misleading bare commit SHAs on dirty trees.
  - Fixed `TimeBoundedStrategyContext.get_history(..., limit=0)` slice bug (`limit <= 0 -> ()`), tightened `OrderIntent` causality (`earliest_executable_time_utc >= processing_time_utc >= event_time_utc`), verified subsecond `09:16:00.250` -> `09:16:00.000` fill blocking, documented in-process plugin trust boundaries, and documented vectorized screening as a future Phase 3 exploratory filter only.
  - **Audit Verification:** `105` unit & integration tests passing (`103` baseline + `2` multi-scenario Phase 2A audit regressions), Ruff lint/format clean across `118` files, strict `mypy` clean across `72` source files.

### Phase 2B (`v0.3.0`): Order Lifecycle and Causal OHLC Execution Simulation *(2026-12-11, Synthetic Data Only)*
- **Order Contracts & Lifecycle State Machine (`portfolio/contracts.py`, `backtesting/orders.py`, `ADR-034`):**
  - Extended `OrderType` with `STOP_MARKET` and `OrderIntentLeg.stop_price` (`Decimal`) while retaining `portfolio`'s `core`+`market_data`-only dependency boundary.
  - Built fail-closed `OrderStateMachine` and immutable `SimulatedOrder`, `FillRecord`, `OrderAuditEvent`, `ExecutionDiagnostics`, and `ExecutionReport` contracts enforcing terminal immutability (`FILLED`, `CANCELLED`, `REJECTED`, `EXPIRED`), duplicate `fill_id` rejection, overfill bounds, lot-size checks, causal `fill_time_utc >= earliest_executable_time_utc`, partial-fill preservation on cancel/expire, and rejection of non-`BACKTEST` execution, unsupported multi-leg `ExecutionAtomicity`, `INDEX`/non-`EQUITY` instruments, suspended dates, tick/lot mismatches, and naked short selling.
- **Exact Decimal Slippage & Shared Bar Liquidity (`backtesting/slippage.py`, `backtesting/liquidity.py`):**
  - Implemented `ZeroSlippageModel`, `FixedBpsSlippageModel`, and `TickBasedSlippageModel` using exact `Decimal` adverse tick alignment (`ROUND_CEILING` for `BUY`, `ROUND_FLOOR` for `SELL`) clamped strictly inside `limit_price` bounds.
  - Implemented `LiquidityPolicy` and `BarLiquidityAllocator` (`floor(bar.volume * max_volume_participation)`, strictly `0` for `None`/`0`/incomplete bars) sharing per-`(instrument_id, bar)` capacity across FIFO competing orders without double-counting volume or claiming L2 queue accuracy.
- **Causal OHLC Simulator & Offline CLI (`backtesting/execution_sim.py`, `cli.py`):**
  - Implemented `OhlcExecutionSimulator` enforcing `STRICT_FULL_BAR_AFTER_ELIGIBILITY` (`bar_open >= earliest_executable_time_utc`, blocking e.g. `09:16:00.250 -> 09:16:00.000` bar-open fills), strict cross vs opt-in touch limits, opening gaps through limits/stops/stop-limits, explicit `AmbiguousIntrabarPolicy` handling (`CONSERVATIVE_ADVERSE_FIRST`, `SKIP_AMBIGUOUS`, `OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC`) for stop-vs-target, same-bar stop-limit deferral, and same-bar entry/exit round-trips, verified session/post-close/special-session/zero-volume filtering, `DAY`/`IOC` expiry/cancellation, and offline `backtest-simulate-orders` CLI command.
- **Verification:** `116` unit & integration tests passing (`105` baseline + `11` Phase 2B unit/integration tests covering state machine, causal blocking, gaps, ambiguity modes, FIFO liquidity rationing, `DAY`/`IOC`, and CLI), Ruff lint/format clean across `124` files, strict `mypy` clean across `76` source files.
- **Phase 2B Final Correctness and Integration Audit (`2026-12-11`, `ADR-035`):**
  - **Inventory & Protective Exit Safeguards:** Added live group/standalone sell inventory reservations (`reserved_sell_for`, `available_to_sell_for`) releasing unused shares on `cancel`/`expire` and consuming on `fill`, fill-time holding caps preventing overselling even across unreserved competing sells, `submit_protective_exit_pair()` strictly for single-instrument long `EQUITY` stop+target pairs with explicit cancellation of exhausted remainders when holdings reach `0` (rejecting unsupported OCO shapes cleanly), and guards preventing `existing_long_positions` / `seed_position` from shrinking below active reservations.
  - **Causal Visibility & Execution Safeguards:** Added `recognized_at_utc` (`>= max(effective_availability, fill_time)`) and `is_outside_bar_range` on `FillRecord`, `visible_fills_as_of()`/`visible_events_as_of()`, strict `execution_timeframe` filtering, O(1) per-instrument active order lookup + monotonic per-`(instrument_id, timeframe)` duplicate-bar rejection (`duplicate_bar_skips`), `effective_earliest >= accepted_at_utc` anti-retroactive-activation guard, same-day `DAY` rollover expiry (`created_date <= close_date`), and explicit `OutOfRangeFillPricePolicy` (`ALLOW_AND_RECORD`, `CLAMP_TO_BAR_RANGE`, `REJECT_FILL`).
  - **Chronological Replay Integration & Governance:** Wired `SimulationExecutionPolicy`, `OrderIntentProposer` (`FixedLotSyntheticIntentProposer` synthetic test adapter), `ExecutionReport`, `execution_policy_digest`, and `execution_fingerprint_sha256` into `BacktestConfig`, `ReproducibilityManifest`, `BacktestReplayResult`, `run_backtest_replay()`, and `result_fingerprint_sha256` (evaluating pre-existing orders strictly before strategy tick callbacks), while failing closed in `AUTHORITATIVE_BACKTEST` on optimistic diagnostic modes (`OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC`, `allow_limit_touch_fill`, `allow_post_close_execution`, unverified calendars, disabled sell reservations).
  - **1M-Candle Benchmark (`scripts/benchmark_phase2b_execution.py`, `macOS-26.1-arm64`, Python `3.12.14`, `1,012,500` `1m` bars × `50` symbols × `54` days):**
    - *Profiled Replay-Only:* `143.169s` (`7,072.1` candles/s, `82.01 MiB` heap).
    - *Profiled Replay + Execution (`66` orders submitted/accepted, `48` fills / `10,400` shares, `40` filled, `26` EOD expired, `8` liquidity partials):* `167.074s` (`6,060.2` candles/s, `83.43 MiB` heap).
    - *Unprofiled Replay + Execution:* `11.147s` (`90,827.9` candles/s), `846.91 MiB` peak process RSS, matching `execution_fingerprint_sha256` (`213316d580dfed19de2ce4603df488578613fb16e193d744550c7cc3f5589f2a`) and `result_fingerprint_sha256` (`3b7f9b42201f138fe634f216657945ede83900f972dd194d6f7a313fdfba615d`).
  - **Audit Verification:** `121` unit & integration tests passing (`116` baseline + `5` multi-scenario Phase 2B audit regressions), Ruff lint/format clean across `126` files, strict `mypy` clean across `76` source files, version `0.3.0`.

### Phase 2C (`v0.3.0`): Portfolio Accounting, Transaction Costs & Causal Replay Integration *(2026-12-11, Synthetic Data Only)*
- **Portfolio Accounting Contracts, Ledgers & Atomic Fills (`src/quantedge/portfolio/`, `ADR-036`):**
  - Implemented `contracts.py` (`INR_CURRENCY`, `INR_PAISE_QUANTUM = Decimal("0.01")`, `round_inr` `ROUND_HALF_UP`, `ProductType`, `HoldingIntent`, `SaleProceedsAvailabilityMode`, `CashOverrunFillPolicy`, `IntradayEodPolicy`, `StaleValuationPolicy`, `SizingMethod`, `OrderIntent.product_type`, `UnsupportedCorporateActionError`), `fees.py` (effective-dated `FeeScheduleRegistry` + `TransactionCostEngine` enforcing incremental per-order brokerage caps, once-per-instrument-sell-day DP charges, GST excluding STT/stamp duty, snapshot/restore rollback, `VERIFIED` gating, and explicit `SYNTHETIC_TEST` NSE test schedules), `cash_ledger.py` (pre-trade cash reservations, T+1/80%/immediate sale-proceeds restrictions, zero negative free cash/overdrafts, exact cash reconciliation), `position_ledger.py` (long-only weighted-average cost basis, immutable `AcquisitionLot`s preserved for future FIFO/tax, pro-rata buy fee allocation with zero residual on full liquidation), and `accounting.py` (`PortfolioAccountant.apply_fill_atomically()`, `REDUCE_QUANTITY_TO_AVAILABLE`/`REJECT_FILL` overrun handling, MTM valuation with stale/missing flagging & future-quote rejection, intraday EOD reconciliation, and synthetic `PositionSizingPolicy` helpers).
- **Replay, Execution, Strategy View & Offline CLI (`strategies/contracts.py`, `backtesting/`, `cli.py`):**
  - Added read-only `PortfolioView` (`as_of_utc <= current_time_utc`) on `StrategyContext.portfolio_snapshot`; wired `OhlcExecutionSimulator(accountant=...)` as single position/sell-reservation authority with `BarLiquidityAllocator` rollback; implemented exact Section 11 8-step causal replay order + held-position unsupported corporate-action `ex_date` blocking; restricted `AUTHORITATIVE_BACKTEST` to `AdjustmentStatus.RAW`, `FeeSourceStatus.VERIFIED`, and restricted/partial sale proceeds; integrated `AccountingPolicy`, `PositionSizingPolicy`, `FeeScheduleRegistry`, `AccountingReport`, and `accounting_fingerprint_sha256` into `ReproducibilityManifest` + `result_fingerprint_sha256`; and added offline `portfolio-simulate`, `portfolio-cash-ledger`, `portfolio-positions`, `portfolio-costs`, `portfolio-equity`, and `portfolio-reconcile` CLI commands.
- **1M-Candle Benchmark (`scripts/benchmark_phase2b_vs_phase2c.py`, `macOS-26.1-arm64`, Python `3.12.14`, `1,012,500` `1m` bars × `50` symbols × `54` days, `993` signals, `986` orders, `973` fills / `59,260` shares):**
  - *Profiled Replay + Execution:* `180.589s` (`5,606.6` candles/s, `91.16 MiB` heap).
  - *Profiled Replay + Execution + Accounting (`20,252` MTM snapshots, `2,991` cash entries, `1,470` position entries, `974` reconciliation checks, `139,652.71` INR synthetic costs, `49,925.31` INR slippage attribution):* `206.238s` (`4,909.4` candles/s, `105.2 MiB` heap).
  - *Unprofiled Replay + Execution + Accounting:* `15.975s` (`63,379.4` candles/s), `709.97 MiB` peak process RSS, identical `accounting_fingerprint_sha256` (`2a71ad1f04e6e3063323b342db9be23792989b7c200f81e5c3bc33d976ffccc7`) and `result_fingerprint_sha256` (`4b17888c9d707d32ef46e9638ec9341c95f8f64ddde157a445304f06b653c43d`).
- **Verification:** `129` unit & integration tests passing (`121` baseline + `8` multi-scenario Phase 2C unit, fuzz, governance, corporate-action, replay & CLI tests), Ruff lint/format clean across `133` files, strict `mypy` clean across `80` source files, version `0.3.0`.

---

## 2. Pending Tasks

- **Phase 1C.5B & 1C.5C *(Open — Pending Owner Approval, External Reference Data & Written FYERS Clarifications)*:**
  - Resolve outstanding FYERS questions listed in `pilot-governance-checklist`. The 11 December 2026 response established scoped personal-use permissions.
  - Acquire and verify authoritative external NSE holiday circulars (`2021: NSE/CMTR/46623`, `2022: NSE/CMTR/50560`, `2023: NSE/CMTR/54757`, `2024: NSE/CMTR/59722`, `2025: NSE/CMTR/65587` — noting annual circulars alone are insufficient without amendments, Muhurat sessions, and exceptional closures/special Saturday sessions), corporate actions, constituents, and delisting records.
- **Phase 2D and 2E** are complete. Phase 5 production risk controls remain pending.

---

## 3. Outstanding Limitations & External Requirements

1. **Pending FYERS Written Governance Confirmations & Open 1C.5B/C:** Real ingestion, archival, and live trading remain locked (`authoritative_research_ready=False`). Candidate NSE annual holiday circulars listed above have **not** been downloaded or imported and remain insufficient without amendment/exceptional-session supplements.
2. **Phase 2C Accounting & Regulatory Simplifications:** Fee schedules use synthetic preset rates (`FeeSourceStatus.SYNTHETIC_TEST`) — real NSE statutory/brokerage rates must be loaded and marked `VERIFIED` before authoritative runs. `CashLedger` models simplified research delivery/intraday proceeds timing rather than full broker ledger margin/pledge/MTF interest rules; FIFO/tax lot exhaustion & corporate-action share/cash adjustments remain deferred (held-position crossings raise `UnsupportedCorporateActionError`); equity-only long-only spot constraints remain enforced (`no short selling`, `no leverage`, `no F&O`).
3. **Numerical Risk Thresholds:** All `[OWNER_APPROVAL_REQUIRED]` limits in `docs/RISK_POLICY.md` remain pending; Phase 2C sizing parameters are synthetic/diagnostic only.

---

## Next phase

Phase 2D uses persisted equity history for performance analytics. Phase 1C.5B still requires licensing and reference-data acquisition. Phase 1C.5C still requires authorization for the real ingestion pilot.

## Phase 2C final synthetic audit — owner approved

The two failing tests now exercise the fill transaction and causal square-off paths. The audit corrected exception propagation, reservation ownership, settlement retries, product-specific overnight enforcement, corporate-action gaps and synthetic fee verification. Persisted histories have a bounded-memory stream and schema, row-count and digest verification. ADR-037 records the scope and limitations.

Final offline verification passed with 138 tests, Ruff lint and formatting (134 files), Mypy (81 source files), version 0.3.0 and research-mode health-check. Real ingestion, archival and live execution remain blocked. External licensing and reference-data acquisition remain pending.

Benchmark verification
The comparable profiling run began during the audit on macOS arm64 and Python 3.12.14. The final code then ran the same synthetic accounting workload with persistence enabled. Timings are single observations.
1,012,500 synthetic candles, 50 instruments, 54 sessions, 993 signals, 986 submitted orders, 973 fills, 59,260 shares, zero partials, zero rejections and 13 expirations. There were 2,991 cash entries, 1,470 position entries and 973 cost records. All 974 reconciliation checks passed. Fees totaled INR 139,652.71 and slippage attribution INR 49,925.31. Final cash INR 4,712,391.14 included INR 888,841.11 unsettled, leaving INR 3,823,550.03 available. Final equity was INR 4,810,561.72.
Execution plus accounting took 216.832 s profiled (4,669.5 candles/s, 112.54 MiB peak Python heap) and 16.270 s unprofiled (62,229.3 candles/s). Peak process RSS was 718.16 MiB. The previous unprofiled baseline was 15.975 s. Execution-only profiling took 181.672 s.
The final persisted replay took 16.042 s (63,116.5 candles/s, 948.30 MiB process peak RSS). Reload and digest verification after timing recovered all 20,252 rows from 485,236 bytes. Arrow's CPU-cache hardware probes were restricted by the sandbox.
The profiled and unprofiled runs on one sealed dataset produced identical accounting and result fingerprints. The separate persisted run regenerated the warehouse. Its accounting fingerprint matched both earlier runs. Its result fingerprint differed as expected because each warehouse seal includes newly assigned file IDs. A final integration test also checked persistence on and off against the same sealed dataset.
Original benchmark result SHA-256 0ca7df88a0eee895154f3925c9234536ebb211853f7d17fd44d4f83712e151d5
Separately sealed persisted result SHA-256 4ee7d709dac3d22a2c5520762accbd5ffb67627207e2b364195589d8181fe282
Accounting SHA-256 e47ef6f13d84e9533eb2c5f094749eee6f8b8361dfc92773558a2c8d25ef12da
Equity history logical SHA-256 c63d4d23d9414e1ed67dd1d3a0190747f4a63a7b1d4fe7aed7fb5687091b4b57

## Phase 2D implementation — owner-approved

The offline evaluator reads verified complete equity histories and persisted execution/accounting evidence. It publishes schema 1.0 performance reports with methodology 2D.1. ADR-038 covers the additive evidence saved for new runs. Existing runs with insufficient attribution evidence return explicit availability statuses.

Final verification passed on Python 3.12.14 with 152 tests (138 baseline plus 14 Phase 2D cases), Ruff lint and formatting across 143 files, Mypy across 87 source files, version 0.4.0, research-mode health check and clean diff whitespace. The three-session synthetic demonstration, optional index evaluation and report reload were exercised offline.

On the comparable 54-session synthetic replay, the evaluator verified 20,252 observations and aligned 54 daily returns with 55 synthetic index levels. It attributed 973 fills across 483 completed episodes and one open episode. Net P&L was −189,438.28 INR on initial capital of 5,000,000 INR. There were 104 valid and nine unavailable numeric metrics. Profiled load/verify, computation and persistence took 6.652 s, 4.159 s and 0.008 s respectively. Peak traced heap was 51.03 MiB and analytics process peak RSS was 194.75 MiB. The 17,447-byte envelope reloaded identically. Repeating evaluation produced logical SHA-256 `1527e3f766016374bfb20ae1dbd20eaa64583fee6ae66b820d6d189a582e77c7`.

A separate 1,000,000-observation synthetic Parquet artifact used 10,770,450 bytes. Verified reading and drawdown evaluation took 65.961 s. This measurement covers the isolated large-history path. Benchmark generation and replay are outside the analytics timings. External reference data, licensing and the real pilot remain pending.

## Phase 2E.2A targeted analytics corrections — owner-approved

Report schema 1.1 uses replay-attributed closing valuations and nominal close-to-close intervals for session risk and benchmark alignment. Performance retains initial and partial-period movements. Both annualization frequencies and effective factors are persisted, together with performance, risk and aligned benchmark counts. Short extrapolations and small statistical samples have separate warnings.

Eleven focused regression cases passed, including observed and estimated delays, unrelated and cross-session marks, a missing close and chain recovery, mid-session starts, independent factors and legacy serialization. The full suite passed all 163 cases. Ruff lint and format passed (143 files), Mypy passed (87 source files), and git diff --check passed. The package remains at 0.4.0. Remaining independent audit findings are outside Phase 2E.2A. The earlier Phase 2D benchmark numbers above describe the earlier methodology.

## Phase 2E.2B remaining audit corrections — owner-approved

Analytics schema 1.2 records implementation provenance and explicit replay integrity status. New persisted replays bind trade and session attribution to the verified logical fingerprints. Reports reconcile net realized P&L and charges for closed and still-open episodes. The mixed-session replay regression confirms that a delayed prior-day candle receives its execution opportunity before the DAY-order expiry associated with rollover.

Twelve focused cases and the full 171-test suite passed. Ruff lint and format passed across 144 files, Mypy passed across 88 source files, and git diff --check passed. The package remains at 0.4.0.

## Phase 2E.3 final integrated verification

The fresh synthetic replay processed 1,012,500 candles across 54 sessions. It reconciled 973 fills, 20,252 equity rows, 483 closed episodes and one open episode. All 54 session closes were attributed, providing 53 standardized close-to-close observations with 53 aligned benchmark intervals. Persisted artifacts and repeated analytics agreed. The mixed-day probe verified eligible execution, single DAY expiry and rejection of cross-date accounting before ledger mutation.

The full suite passed all 171 tests. Offline lock and environment checks, Ruff, Mypy and git diff --check passed. Research health check and fail-closed safety gates passed. Evidence is under ignored `reports/phase2e3/`. The owner approved the synthetic milestone for the v0.5.0 checkpoint. Licensing, external reference data and real historical ingestion remain pending.

## v0.5.0 synthetic research checkpoint

Offline performance analytics, causal session-close attribution, statistical reliability warnings, replay fingerprint verification, open-episode P&L and fee attribution, and mixed-session execution ordering are complete. Integrated verification reconciled 1,012,500 candles, 973 fills and 20,252 equity observations. Report reload and repeated evaluation matched. External FYERS licensing and usage clarification, authoritative reference-data acquisition (Phase 1C.5B), and the real historical pilot (Phase 1C.5C) remain pending.

## Phase 1C.5B.1 FYERS written clarification

Recorded the owner-supplied written response from Rupesh Kumar Jha on 11 December 2026. Scoped personal offline research is confirmed. Paper and virtual trading are prohibited. Advertised Standard and Prime depth is recorded separately from instrument-level verification. New FYERS equity OHLCV uses the provider-adjusted convention. Older datasets retain their labels. Documented CAS windows and instrument eligibility drive classification. Unresolved auction candidates remain quarantined.

The offline suite passed all 176 tests. Focused regressions, Ruff lint and formatting, Mypy and git diff --check passed. Private VPS storage, post-subscription retention, exact adjustment calculations and retroactive revisions, real-time paper scope, cross-broker signals, external reference data and independent raw execution prices remain unresolved. Operational real ingestion, archival and live execution gates remain closed.

## Phase 3A point-in-time feature infrastructure — pending owner review

Added versioned specifications and provenance, a bounded rolling kernel shared by historical batches and replay, a decision-scoped strategy feature view and a long-form Polars schema. The synthetic warehouse probe checked delayed availability, warm-up and stable persisted replay fingerprints. A future calendar revision left earlier outputs invariant. Phase 1C.5B.1 restrictions remain in force.

The final unprofiled synthetic feature pass consumed 1,012,500 candles across 50 instruments and 54 sessions. Four specifications produced 4,050,000 rows, with 3,931,200 valid values. Generation and feature evaluation took 13.737 seconds (73,709 candles/s) with 115.17 MiB peak process RSS. The rolling buffers reached their 1,400-pair limit. This measurement covers generated observations and the feature kernel. It excludes warehouse decoding, execution and feature-table export.

All 183 tests passed, including seven Phase 3A tests. Ruff lint and format checks passed across 149 files, Mypy passed across 91 source files, and git diff --check passed. Package version remains 0.5.0.

## Phase 3B.1 core financial indicators — pending owner review

Added EMA, Wilder RSI, MACD with signal and histogram, ROC, true range and Wilder ATR, Bollinger bands, per-timeframe sample return volatility and rolling Z-score to the existing feature streams. SMA retains methodology 1.0. Independent Decimal fixtures verified recursive seeding and smoothing. Tests covered constant and directional prices, delayed data, invalid OHLC, gap resets and verified overnight carry. ADR-042 and the methodology record the conventions.

The unprofiled Phase 3B.1 pass evaluated 1,012,500 synthetic OHLC candles across 50 instruments and 54 sessions with 16 scalar specifications. It emitted 16,200,000 rows, including 15,514,200 valid values, in 40.833 seconds (24,796 candles/s) with 115.97 MiB peak process RSS. It reached 2,250 retained samples and used 350 fixed-size recursive nodes. This workload includes synthetic observation generation and feature calculation. Phase 3A measured four specs, so candle throughput cannot measure the performance change of an identical workload.

All 190 tests passed. Ruff lint and format passed across 151 files, Mypy checked 92 source files, and git diff --check passed. Version remains 0.5.0. Provider adjustment limitations and operational safety gates remain in force.

## Phase 3B.2 advanced indicators and causal alignment — pending owner review

Added approximate candle session VWAP, trailing and same-slot relative volume, OBV, MFI, Wilder directional indicators and ADX, paired-return correlation and beta, arithmetic and geometric benchmark-relative returns, opening gaps and session progress. The same replay and historical feature engine now resolves explicit backward availability joins across timeframes and instruments. Tests cover equal-close staging, delayed or missing inputs, stale values, zero and missing volume, action and calendar evidence, future-data invariance and batch/incremental parity. Existing operational gates remain in force.

The unprofiled synthetic pass evaluated 1,012,500 one-minute OHLCV observations and 4,050 synthetic five-minute dependency observations across 50 instruments and 54 sessions. Fifteen output specifications emitted 15,187,500 rows, including 13,438,150 valid values. Generation and feature evaluation took 67.575 seconds (15,043 input candles/s and 224,749 output rows/s) with 167.52 MiB peak process RSS. The engine retained 377,954 samples at the end against a capacity of 1,442,954, plus 200 fixed-size smoothing nodes. The capacity allows all local slots and the retained-sample measure excludes immutable source evidence and output chunks. The run uses mixed timeframes, variable synthetic volume and dependency joins. Earlier phases measured four or 16 different specs on one-minute inputs, so throughput does not measure an equivalent workload. This pass excludes warehouse I/O, strategy execution and feature-table export.

The 23 focused feature tests and full 200-test suite passed. Ruff lint and formatting passed across 155 files, Mypy checked 94 source files and git diff --check passed. Package version remains 0.5.0.

## Phase 3C deterministic market regimes — pending owner review

Added independent direction, strength and volatility labels, per-dimension evidence, hysteresis and consecutive confirmation. Regimes consume registered native EMA, ADX and normalized ATR or return volatility. The versioned registrations are bound to the feature manifest. Instrument and benchmark scopes remain distinct in the strategy's decision view. ADR-044 records the native-cadence and prior-window conventions.

One synthetic pass processed 1,012,500 one-minute candles across 50 instruments and 54 sessions, using EMA(12), EMA(26), ADX(14) and normalized ATR(14). It produced 4,050,000 numeric values and 1,032,750 regime observations, including a separate benchmark scope. Runtime was 28.520 seconds (35,501 candles/s) and peak process RSS was 121.02 MiB on arm64 with Python 3.12.14. Timers within the same pass measured 18.819 seconds for feature updates and staging and 6.462 seconds for the regime kernel. The remaining time includes synthetic generation, input validation, view construction and tallying. The 51 regime streams retained 5,100 of 5,100 reference samples, stored in FIFO and sorted representations, plus three transition trackers each. The feature engine retained 100 of 100 samples and 350 fixed-size smoothing nodes. The workload measures feature and regime evaluation without warehouse I/O or execution simulation.

The 33 focused tests passed, including a delayed warehouse replay with persisted manifest verification. The full suite passed all 209 tests. Ruff lint and format passed across 159 files, Mypy checked 96 source files, and git diff --check passed. Package version remains 0.5.0 and the operational gates remain in force.

## Phase 3D.1 baseline intraday strategies — pending owner review

Implemented independent opening range breakout, VWAP trend following and statistical mean reversion plugins. Added a managed replay path for IOC entries, recognized-fill protection, configurable stop-distance sizing, and causal liquidation. ADR-045 records the simulator boundary. Baselines remain exploratory raw-price research only. Open operational and external data gates remain in force.

The combined synthetic benchmark ran three persisted replays over 35 one-minute candles per session, 12 instruments and 20 sessions per strategy. It processed 25,200 candle observations in 2.901 seconds including fixture creation, persistence and analytics (8,687 candles/s), with 278.75 MiB peak process RSS. The cases use repeating programmed price paths and shortened indicator windows.

| Strategy | Closed trades | Gross P&L (INR) | Net P&L (INR) | Charges (INR) | Max drawdown (INR) | Result SHA-256 prefix |
|---|---:|---:|---:|---:|---:|---|
| Opening range breakout | 240 | −69,120.00 | −70,264.80 | 1,144.80 | 70,264.80 | ccd07e509f6f |
| VWAP trend following | 240 | −16,560.00 | −17,246.40 | 686.40 | 17,246.40 | b2b543d25918 |
| Statistical mean reversion | 240 | 20,640.00 | 19,646.40 | 993.60 | 49.68 | e75dc7079d85 |

All three reports reconciled. Repeated integrations on the same sealed fixtures matched result, accounting, execution and analytics fingerprints. The 20 focused cases and all 229 full-suite tests passed. Ruff lint and formatting passed across 165 files, Mypy checked 98 source files, and git diff --check passed. Package version remains 0.5.0.

## Phase 3D.2 swing strategies and passive baselines — pending owner review

Implemented daily EMA trend following, benchmark-relative top-K momentum, an equal-budget buy-and-hold basket and zero-interest cash. The delivery path uses the existing cash, fee, inventory and restricted settlement ledgers. It supports inventory-reserved synthetic carry exits and monotonic post-observation trailing stops. ADR-046 records the shared replay boundary and explicit corporate-action, universe and terminal-mark requirements.

The combined benchmark ran four persisted replays on the same sealed synthetic dataset, with 12 equities, one analytical index and 36 sessions. Each replay processed 6,084 daily and minute observations. All 24,336 replay observations, fixture creation and analytics took 1.196 seconds (20,344 observations/s), with 213.27 MiB peak process RSS. All four analytics reports reconciled. The workload uses programmed prices and shortened indicator windows.

| Strategy | Gross return | Net return | Charges (INR) | Max drawdown | Closed trades | Open episodes | Terminal exposure (INR) | Result SHA-256 prefix |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| EMA trend following | 7.374% | 3.269% | 821.01 | 14.186% | 34 | 2 | 7,116.00 | 5560d06db4b3 |
| Relative-strength momentum | 3.750% | 1.576% | 434.78 | 0.930% | 18 | 2 | 3,870.00 | bcab0cf16513 |
| Buy-and-hold | 13.920% | 13.762% | 31.57 | 12.236% | 0 | 12 | 22,022.00 | c3c99706232f |
| Cash-only | 0.000% | 0.000% | 0.00 | 0.000% | 0 | 0 | 0.00 | 54d3349852e6 |

The 18 focused delivery cases and 20 retained intraday cases passed. Repeated same-snapshot integrations verified deterministic result, accounting, execution and analytics fingerprints. The full offline suite passed all 247 tests. Ruff lint and formatting passed across 171 files, Mypy checked 101 source files, and git diff --check passed. Package version remains 0.5.0. Entry-candle exposure and the synthetic carry convention remain in scope for Phase 3D.3 integrated review. Operational and external data gates remain in force.

## Phase 3D.3A execution correctness and universe provenance — pending owner review

Reviewed all five active plugins through the shared execution path. Fixed managed stop/target ordering when an opening target precedes an inferred intrabar stop, kept a triggered partial stop marketable while cancelling its competing limit, and released outstanding intraday IOC cash on replay termination. Overnight carry, causal trail eligibility, partial sizing and session liquidation remain covered by the focused suite.

The execution report now fingerprints bounded protection statistics and the latest 16 initial intervals. A delayed fixture filled 48 shares at INR 103, recognized them after 90 seconds and reached the first eligible stop candle after 120 seconds. The entry low of INR 98 against a planned INR 100.95 stop was ambiguous. The subsequent fully exposed candle's INR 99 low confirmed the breach. Confirmed and possible per-share excursions were INR 4 and INR 5. Position exposure on the entry candle remains unresolved without finer market evidence.

Authoritative replay now requires a complete fixed as-of universe matched to the dataset's reference snapshot. Future coverage and membership revisions are excluded from the selection digest. Managed synthetic and declared exploratory universes are labelled. Active baseline strategies remain exploratory only.

All 46 focused cases and all 254 full-suite tests passed offline. Ruff lint and formatting passed across 175 files, Mypy checked 103 source files, and git diff --check passed. Package version remains 0.5.0. Operational gates remain in force.

## v0.6.0 — Verified Synthetic Strategy Research Checkpoint

This checkpoint includes the causal feature engine, deterministic regime classifier, five exploratory active strategies and two passive baselines, fingerprinted execution and protection diagnostics, and snapshot-bound as-of universe safeguards.

All seven plugins ran on one sealed synthetic dataset with 49 eligible equities and one analytical index over 54 sessions. Each replay processed 1,012,500 minute and 2,700 daily candles. The seven runs processed 7,106,400 observations cumulatively in 163.70 seconds (43,411 observations/s) with 659.27 MiB peak process RSS on macOS arm64 and Python 3.12.14. Fixture generation took 7.75 seconds, replay and persistence 146.91 seconds, and analytics, integrity checks and report round-trips 9.04 seconds. Replay dominated the measured wall time. Feature-intensive VWAP and mean-reversion replay took 34.36 and 30.97 seconds. Replay retained at most 800 history items and 64 equity preview snapshots per run. The full equity history was streamed to disk. Protection retained at most 16 recent intervals per run.

The comparison uses INR 1,000,000 initial capital, ten warm-up sessions included as flat cash in analytics, 2 bp adverse slippage and common synthetic fee schedules, lot rules and exposure bounds. It preserves intraday square-off and restricted delivery settlement. Every run reconciled and aligned the same 53 daily price-return benchmark intervals. Full implementation, result, accounting, execution and analytics evidence is in the comparison JSON. The original synthetic seal and persisted reports are retained separately from Git. Re-sealing the fixture can change snapshot identities.

| Strategy | Gross return | Net return | Charges (INR) | Max drawdown | Closed/open |
|---|---:|---:|---:|---:|---:|
| Opening range breakout | −8.226% | −8.455% | 2,286.42 | 8.455% | 44/0 |
| VWAP trend following | −2.063% | −2.179% | 1,160.21 | 2.179% | 44/0 |
| Statistical mean reversion | 2.226% | 2.038% | 1,880.37 | 0.008% | 44/0 |
| EMA trend following | −2.591% | −3.268% | 6,770.09 | 4.562% | 89/11 |
| Relative-strength momentum | −1.066% | −1.187% | 1,209.29 | 1.329% | 19/2 |
| Buy-and-hold | 1.634% | 1.489% | 1,453.08 | 6.816% | 0/47 |
| Cash-only | 0.000% | 0.000% | 0.00 | 0.000% | 0/0 |

Recognition lag reached 60 seconds. Initial uncovered intervals reached 120 seconds for four active strategies and 180 seconds for VWAP. All 44 VWAP entries closed before the first eligible initial stop on this path. Opening range breakout recorded 44 confirmed uncovered breach candles. The benchmark recorded zero ambiguous breach candles and zero ambiguous execution events. Gap-through stop activations were 44 for opening range breakout, 17 for EMA trend following and two for relative-strength momentum. Paired confirmed and possible excursion measurements, quantities and per-run execution diagnostics are preserved in the comparison. The targeted Phase 3D.3A fixtures continue to cover ambiguous entry extrema and conflicting exit paths independently of this benchmark.

Planned Phase 4 now separates quantitative models, authorized news acquisition, point-in-time sentiment and event features, and combined-model ablations. The owner approved Phase 3D.3B for synthetic research release only. The benchmark demonstrates the implemented replay and accounting behavior under observed OHLC assumptions. Its programmed outcomes and extrapolated risk metrics provide no evidence of real-market alpha. Real-market and operational gates remain in force.

The compact integration repeated all seven strategies on the same 6-instrument, 14-session seal and matched result, accounting, execution and analytics fingerprints. The full suite passed all 255 tests. Ruff lint and formatting passed across 177 files, Mypy checked 103 source files, and git diff --check passed. The v0.6.0 CLI identifies this phase as phase-3d3b-verified-synthetic-strategy-research.

### External readiness after the synthetic strategy checkpoint

The next major priority is Phase 1C.5B and 1C.5C. Resolve the remaining FYERS retention and use permissions (see the Phase 3E.1 follow-up below), authorize a raw historical execution-price source, and identify a separately authorized paper-trading data source. FYERS has explicitly denied paper and virtual trading usage. Provider-adjusted OHLCV retains retrospective adjustment and revision limitations. It cannot supply raw execution or authoritative cash and fee evidence.

Verify exchange calendars and revisions, instrument lifecycle and delistings, corporate actions, and historical constituents. Build point-in-time reference snapshots with source identities and coverage proof. Obtain owner authorization for the bounded real historical ingestion pilot and reconcile its completeness, availability and execution-price eligibility before substantive strategy optimization. Include historical news licensing, archive availability and revision evidence in the external dependency review. Protection latency, unknown intrabar paths and available liquidity remain real-market validation requirements.

## Phase 3E.1 experiment infrastructure — pending owner review

Added immutable discrete search contracts, seeded without-replacement and grid traversal, a transactional local SQLite registry, replay-backed trial verification, and deterministic Pareto fronts. Trials share pinned market, reference, implementation and replay evidence. The registry preserves rejected configurations, infeasible evaluations and interrupted attempts. The synthetic integration tested replay, completion reuse and corruption rejection without selecting strategy parameters. All 262 offline tests, Ruff lint and formatting, Mypy and git diff --check passed. The v0.6.0 baseline and operational restrictions remain in force.

### Phase 3E.1 verification follow-up

The offline experiment CLI now supports plan, run, status, resume and constraint/Pareto inspection for bounded synthetic EMA bundles. Search reports simultaneous budget completion and eligible-space exhaustion when established, with a bounded probe and an explicit unknown state for larger constrained tails. Regression coverage confirms failed and infeasible trial persistence, missing and unreliable metrics, stable Pareto layers, and resume from a durable replay ID without replaying that trial.

The CLI smoke run planned and completed two exploratory trials in an eight-session fixture. Both passed the minimum one closed-trade constraint. Resume returned identical result references without creating another run. The authoritative research, real pilot, paper and live restrictions remain in force.

FYERS confirmed scoped Prime retention after expiry and the possibility of retrospective revisions to adjusted OHLCV. Private real-time simulation and forward-testing fall under the paper prohibition. Direct cross-broker trading use is prohibited. Private VPS permission, exact adjustment methodology and cross-broker use of derived models remain unresolved. Upstox and NSE enquiries are pending. Automatic orphan discovery and uniform random subset sampling require review before large-scale real-data optimization.

Verification passed with 266 offline tests, Ruff lint and formatting, Mypy across 109 source files, and `git diff --check`. The package remains v0.6.0.

## Phase 3F.1 — synthetic walk-forward validation

Added versioned trading-session fold planning, outcome-interval purging, causal session warm-up, Pareto selection with a deterministic tie-break, durable pre-test parameter freezing, and separate replay and analytics evidence for training and test. The SQLite extension retains fold attempts and resumes through existing trial claims. The new CLI provides plan, run, status, resume and results. Combined results stream normalized equity only across complete contiguous test coverage.

The synthetic EMA smoke run completed two expanding folds with two candidates each. The selected holding caps were two and four calendar days. Training returns were 1.29980% and 3.76735%. Test returns were 0.21775% and 0%, with INR 1.45 in total charges and zero closed test episodes. Compounded test return was 0.21775% and combined path drawdown was 0%. Test risk ratios had insufficient observations. The initial run took 0.95 s with peak process RSS of 149.3 MiB. Completed resume took 0.16 s and produced identical artifact references. Perturbing only test prices changed the first test return to 0% while preserving its training metrics and selected parameters.

The workflow remains exploratory. Phase 3E.2 and Phase 3F.2, real-data acquisition and licensing, execution realism and protection latency, uniform random subset sampling review, and orphaned artifact reconciliation remain pending. Operational research, ingestion, paper and live gates remain in force.

Verification passed with 272 offline tests, including 20 focused tests across walk-forward, experiment and operational gates. Ruff lint and formatting, Mypy across 113 source files, and `git diff --check` passed. v0.6.0 remains unchanged.

## Phase 4A.1A — point-in-time ML datasets and financial labels

Implemented offline synthetic dataset planning, causal feature assembly, financial labels, chronological purging and checksummed partitioned Parquet. Development feature and training-target readers remain separate. Holdout target values and distributions are withheld from the normal CLI. A forward price perturbation changed test features without changing either training artifact's rows. Rebuilding the same pinned inputs reproduced the complete dataset fingerprint and artifact checksums.

The smoke fixture used two candidate instruments and one benchmark over 16 sessions, with five features and four label definitions. Of 32 scheduled instrument decisions, six fell in separation gaps. The 22 development candidates included 18 feature-eligible rows and six with all four labels eligible. Two warm-up and two missing-feature observations were excluded. Across development partitions, 32 label instances were purged and their targets redacted. Four final holdout candidates were reserved. The build took 0.140 s with 146.1 MiB peak process RSS, excluding fixture preparation.

Phase 4A.1B preprocessing and training, 4A.1C registry and inference, and 4A.2 quantitative ML research remain pending. So do real-data licensing and acquisition, authoritative out-of-sample validation, execution realism and protection latency, uniform random subset review, and orphaned experiment artifact reconciliation. This milestone remains synthetic and exploratory.

Verification passed with 288 offline tests, including 19 focused label, dataset and operational-gate tests. Ruff lint and formatting, Mypy across 119 source files, and `git diff --check` passed. Authoritative research, real ingestion and archival, paper and live gates remain enforced. The package remains v0.6.0.

## Phase 4A.1B — bounded synthetic preprocessing, training and evaluation

Added target-specific development readers, train-only scikit-learn preprocessing, dummy/linear/histogram candidates, chronological validation selection and a frozen checksummed local model artifact. Winner evaluation opens only the selected configuration's test partition. The development workflow does not open holdout label files or deserialize model artifacts.

The 96-session synthetic fixture used two candidate instruments, one benchmark and five inputs. Eligible train/validation/test counts were 90/36/34 for regression and 92/38/36 for three-class classification. Dummy, linear and nonlinear validation MAE were 0.058229, 0.042269 and 0.011724. Their validation balanced accuracies were 0.3333, 0.6213 and 1.0000. The selected nonlinear test MAE was 0.012411 and its test balanced accuracy was 1.0000 in the classification run. These scores reflect the programmed fixture. Regression and classification runs took 0.223 and 0.167 seconds with process high-water RSS about 282 MiB. Repeats reproduced exact artifact identities on the same pinned stack. Validation-price and test-price perturbations preserved candidate fitted checksums, and the test perturbation preserved the winner.

Added scikit-learn 1.8.0 and threadpoolctl through uv. Package-registry access was limited to dependency resolution and installation. The model registry, inference, stronger holdout controls, intraday or eventful datasets, execution-aware targets, calibration, ML walk-forward, approved real data and replay-based financial evaluation remain pending.

Verification passed with 294 offline tests, including nine focused training, metric and gate tests. Ruff lint and formatting, Mypy across 125 source files, offline lock consistency and `git diff --check` passed. Joblib emitted one host physical-core detection warning. Native training remained limited to one thread. Existing authoritative research, ingestion and archival, paper and live gates remain enforced. The package remains v0.6.0.

## Phase 4A.1C — research model registry and point-in-time inference

Added an append-only SQLite model registry with owner-attested local intake, pinned checksums, exact dependency checks and terminal rejected and retired states. Inference takes only verified test features, checks decision, training, validation and simulated availability cutoffs, applies the frozen preprocessing pipeline, and writes checksummed synthetic prediction artifacts. Pickle loading remains restricted to explicitly trusted local artifacts under the registry root. The global allowlist and type checks are defense in depth. Unknown pickles remain unsafe.

Registered the existing synthetic regression and three-class artifacts and predicted 38 rows with each. For EQ00 at 09:23 IST on 9 April 2025, the regression returned 0.00767658 and the sorted bearish, bullish and neutral probabilities were 0.00516995, 0.98313786 and 0.01169219. Both outputs matched individual and batch inference. The fixture's historical eligibility began after validation closed on 7 April. Actual creation time was unavailable in the legacy artifacts and was recorded as unknown. Repeated batches reproduced their fingerprints. Inference including artifact writing took 0.153 s for regression and 0.069 s for classification, with process peak RSS about 219 MiB. These are synthetic infrastructure measurements.

No dependency, version or operational gate changes. Production promotion, live integration, non-executable model interchange, approved market data, intraday and eventful corporate-action support, execution-aware labels, walk-forward ML, probability calibration, stronger holdout controls, monitoring and retraining, replay-based financial evaluation, news and independent risk controls remain pending.

Verification passed with 302 offline tests, including 11 focused registry, inference and gate tests. Ruff lint and formatting, Mypy across 130 source files, offline lock consistency and `git diff --check` passed. Joblib emitted the existing physical-core detection warning. Prediction native threads were limited to one. Authoritative research, real ingestion and archival, paper restrictions and live execution remain gated. QuantEdge remains v0.6.0.

## v0.7.0 — Quantitative Research and ML Infrastructure

The `phase-4a1-verified-synthetic-ml-research` checkpoint includes Phase 3E.1 experiment tracking and parameter search, Phase 3F.1 walk-forward validation, Phase 4A.1A point-in-time datasets and financial labels, Phase 4A.1B preprocessing and model evaluation, and Phase 4A.1C model registration and feature-only inference.

All quantitative research and ML verification for this checkpoint used synthetic data. Real-market predictive performance and profitability are unverified. Pickle loading is restricted to explicitly trusted local research artifacts. It remains executable and requires operator trust in the artifact, its source and the local environment.

FYERS permits scoped Prime retention for personal offline research under its terms, prohibits paper and virtual trading including private real-time forward-testing, and prohibits using its data to facilitate trading through another broker. VPS permission, exact adjustment methodology and cross-broker use of derived models remain unresolved. Upstox and NSE enquiries remain pending. Authoritative research, real ingestion and archival, paper trading and live execution remain gated.

Outstanding roadmap requirements include approved real data and reference evidence, intraday and corporate-action-aware ML datasets, execution-aware labels, authoritative walk-forward evaluation, probability calibration, stronger holdout controls, model monitoring and retraining, replay-based financial evaluation, news and sentiment integration, and independent risk controls.

Release verification passed with 302 offline tests, five focused operational-gate regressions, an offline dependency lock and sync, Ruff lint and formatting, Mypy across 130 source files, and Git diff checks. The version command reported v0.7.0 and the research-mode health check reported real execution and archival disabled. The health check contacted no broker or market-data feed. The suite emitted the existing Joblib physical-core detection warning.

## Phase 1C.5D — real-data readiness and provider sample validation

Real-market validation, post-cost profitability research and capital preservation now take priority over additional synthetic strategy or ML development. The readiness audit ranks licensed raw data, dated reference evidence, modelable execution assumptions and permission gates as critical. The structured provider matrix retains scoped FYERS evidence and marks other unsupported claims unknown. Upstox and NSE enquiries remain pending.

The offline sample inspector supports explicitly mapped CSV, JSON and Parquet datasets. It reuses canonical candle validation, observed session buckets and existing corporate-action records. It reports quality defects, unresolved evidence and price/volume differences without writing to the warehouse. The provider-neutral pilot checklist specifies five equities, Nifty50, 20 verified sessions and 1m/1d candles while leaving actual dates and operations unapproved.

The synthetic CLI comparison matched one candle with one unmatched interval on each side. The matched close differed by ₹1 or 1% and volume by 50 shares. The split fixture reported a verified 1/2 expected factor and 2× observed volume. The two-file CLI comparison took 0.036 seconds and process peak RSS across the smoke run was about 158 MiB. See [Provider Readiness](PROVIDER_READINESS.md) for commands, configuration and conditional onboarding effort.

Verification passed with 311 offline tests and 14 focused sample and gate tests. Ruff lint and formatting, Mypy across 133 source files, offline lock consistency and Git diff checks passed. Joblib emitted its existing physical-core detection warning during the full suite. Real-ingestion and archival locks, authoritative research prerequisites, FYERS paper restrictions and live-execution gates remain enforced.

## Post-Phase 1C.5D research decisions

Documented the acquisition sequence, chronological partitions, strategy stability screens, provisional risk controls and ML/news evidence requirements. Recorded the owner-reported Global Datafeeds paper-trading restriction. FYERS restrictions, pending Upstox and NSE enquiries, raw-price access and point-in-time reference evidence remain relevant to pilot readiness. The documented thresholds apply to research. Existing operational gates remain in force. The offline test baseline is 311.

## Phase 5A.1 — independent pre-trade validation

Existing portfolio sizing, fee/slippage estimates, settlement-aware available cash and long-inventory reservations remain the accounting authority. The simulator already enforces dated instrument rules, lot and tick alignment, working-order lifecycle, coordinated exits, causal fills and rechecks against current reservations.

The independent evaluator now fingerprints immutable policies, portfolio proposals, decision-scoped inputs and verdicts. It validates supported single-leg backtest orders, causal account evidence, fresh observed raw entry prices, planned protection and portfolio reservation capacity. Backed exits can use verified unreserved shares without an entry quote, with optional whole-lot quantity reduction. In the synthetic checks, ₹1,100 available cash covered a ₹1,002 reserve. ₹1,001.99 failed the same check. A 30-share protective sell reduced to 20 eligible shares in the opt-in simulation.

The opt-in simulator path builds a current snapshot and delegates to ordinary submission after the independent check. Existing concentration caps can still reject a risk-approved order. The adapter scans accounting and order history to reject retroactive snapshots. Existing strategy, managed and paired order paths have their original admission behavior. Carrying approvals across a time boundary, durable idempotency, concurrent admission, fill-driven revalidation and full exposure and sizing policies remain open. This work adopts no live risk thresholds.

A synthetic loop of 10,000 pure decisions took 0.577 seconds, about 58 microseconds per decision. This measures evaluation and fingerprinting on fixed validated inputs. Snapshot capture and execution were outside the timed loop.

Verification passed with 333 offline tests, including a focused run of 28 risk, architecture and operational-gate tests. Ruff lint and formatting, Mypy across 135 source files, offline lock consistency and Git diff checks passed. The full suite emitted the existing Joblib physical-core detection warning. Real ingestion and archival, authoritative research, paper-use restrictions and live execution remain gated.

## Phase 5A.2 — independent position sizing and exposure

Policy schema `1.1.0` adds explicit research limits for planned trade risk, instrument and gross exposure, and combined risk. The evaluator sizes down to whole lots using current raw marks, checked stop plans, remaining buy shares and settlement-aware cash. It quotes existing accountant fees and slippage for the exact candidate quantities and fingerprints the sizing inputs and outcomes. The opt-in simulator passes the allowed quantity into ordinary admission and retains the earlier accounting safeguards.

For ₹10,000 equity and ₹120 planned trade risk, a buffered entry of ₹100.25 and ₹95 stop reduce a requested 43 shares to 20 in five-share lots. A partial fill can leave ₹1,000 of holdings and ₹1,002.50 of pending consideration. Both consume exposure headroom, while the cash reserve is counted once in spendable cash. With a synthetic ₹2 fee, free cash of ₹1,001.99 funds five shares at ₹100 in five-share lots. ₹501.99 funds none.

The focused risk, accounting, architecture and operational checks passed 73 tests. Two fixed synthetic loops of 10,000 independent evaluations with fingerprinting took 1.027 seconds for risk-limited sizing and 1.065 seconds for cash-limited sizing. Snapshot capture, actual fee-engine work and simulator submission were outside the timed loops. Existing strategy replay stays on its current path. Stop activation, stale approvals, concurrent submissions, partial-fill revalidation and mandatory risk integration remain open.

Full verification passed with 351 offline tests and the existing Joblib physical-core detection warning. Ruff lint and formatting, Mypy across 136 source files, offline lock consistency and Git whitespace checks passed. Authoritative research, real ingestion and archival, paper restrictions and live execution remain gated. The package remains v0.7.0.

## Phase 5B.1 — portfolio concentration and correlated risk

Explicit research policy `1.2.0` adds point-in-time sector concentration and direct positive Pearson exposure limits to opt-in pre-trade admission. The evaluator combines reconciled holdings and pending buy remainders, matches observed returns on both endpoints and applies the strictest whole-lot limit before the accountant reserves cash. Unusable evidence blocks new exposure. Inventory-backed exits keep their existing checks.

In the fixture with ₹10,000 equity, ₹500 already held in the target and ₹1,500 held or pending in a positively correlated sector peer, both groups start at ₹2,000. At ₹100 per share in five-share lots, the 30% sector limit allows ten more shares and the 25% correlation limit allows five. The final decision authorizes five. A negatively correlated ₹1,000 holding contributes no offset.

The focused suite passed 58 tests including the architecture boundary. With 60 intervals per instrument, a 50-instrument context held 3,000 rows and evaluated 49 pairs. Context construction took 1.28 ms and median decision time including fingerprinting over ten evaluations was 7.26 ms. A single bounded 500-instrument assessment held 30,000 rows and evaluated 499 pairs. Context construction took 13.57 ms and the decision took 113.07 ms. Whole-process peak RSS was 130.5 MiB and 187.0 MiB respectively, including interpreter, test imports and fixture storage. The timings exclude evidence acquisition and execution admission.

Correlation estimates provide no assurance of future diversification. The simulator still needs eligible caller-supplied classifications and returns. Protection activation, stale approval, concurrent admission, partial-fill revalidation and mandatory integration remain open.

Full verification passed with 367 offline tests in 55.14 seconds and the existing Joblib physical-core detection warning. Ruff lint and formatting, Mypy across 137 source files, offline lock consistency and Git whitespace checks passed. Operational gates remain in force. Package version remains v0.7.0.

## Phase 5B.2 — strategy capital and planned-risk allocation

Research policy `1.3.0` applies strategy and product-group limits and a minimum settled cash reserve through the existing independent evaluator. The simulator joins surviving acquisition lots to their originating buy orders and attributes pending buys through order identity and ledger reservations. The deterministic same-cutoff batch gives each intent the account left by earlier submissions. It orders exits first, then uses numeric priority and stable strategy and intent identifiers. Existing portfolio limits and execution reservations remain in force.

On ₹10,000 equity, a strategy with a 15% capital ceiling and ₹500 already used has ₹1,000 headroom. At ₹100 a share, a ₹2 fee and five-share lots, it can add five shares. A peer's ₹1,002 pending reserve counts toward their shared group and leaves ₹1,098 headroom under a 21% group capital ceiling, enough for ten more shares on those terms. A 95% settled cash floor leaves ₹500 for entry, which cannot fund the smallest ₹502 order.

The 103 focused tests covered risk, accounting, attribution, ordering and existing operational gates. A bounded batch processed 100 intents from five strategies across 50 synthetic instruments in 0.1091 seconds, including simulator reservations and decision fingerprints. It approved 63, reduced five and rejected 32, with 68 orders admitted. Reconciled reservations were ₹649,781.48 and settled cash remaining was ₹350,218.52. Whole-process peak RSS was 129.7 MiB, including interpreter and fixtures. This benchmark did not execute fills.

Unknown ownership blocks new allocated exposures. Inventory-backed exits retain the existing account-level rules. Protection activation, stale approvals, concurrent admission, partial-fill revalidation and mandatory execution-path integration remain open.

Full verification passed with 381 offline tests in 57.49 seconds and the existing Joblib physical-core detection warning. Ruff lint and formatting across 222 files, Mypy across 138 source files, offline lock consistency and Git whitespace checks passed. Operational gates remain in force. Package version remains v0.7.0.

## Phase 5C.1 — portfolio loss limits and kill switch

Research policy `1.4.0` adds daily and weekly loss halts, drawdown warnings and review, and a latched emergency halt. The monitor uses verified calendar boundaries, accounting equity, and a separate durable journal. New buys require the same-cutoff loss evidence on the opt-in simulator route. Cancelling buy remainders is explicit and preserves inventory-backed protective exits. Reset requires an authorized operator, recovered fresh equity, cleared period latches and no pending buys, and preserves the high-water mark.

In the two-session accounting fixture, opening equity of ₹11,000 fell by ₹160 plus actual sale fees by the first close. The next opening mark reduced equity by another ₹115. The 2% weekly limit halted new exposure while the daily loss stayed below 2%. The threshold fixture also verified that a decline from ₹10,000 to ₹9,000 triggered the 10% hard halt on the exact boundary.

The 119 focused checks passed. A bounded five-session benchmark committed 1,005 observations with checkpoint fingerprints in 0.612 seconds, about 1,642 observations per second. Restore took 0.38 ms. The journal occupied 2.52 MiB and whole-process peak RSS was 101.5 MiB. The benchmark timed loss monitoring, SQLite commits and decision evidence without submitting orders.

The caller still supplies valuation cadence and executes the separate cancellation action. Protection activation, stale approvals, concurrent admission, partial-fill revalidation, strategy ownership and mandatory execution-path integration remain open.

Full verification passed with 397 offline tests in 55.15 seconds and the existing Joblib physical-core detection warning. Ruff lint and formatting across 224 files, Mypy across 139 source files, offline lock consistency and Git whitespace checks passed. Operational gates remain enforced. The package remains v0.7.0.

## Phase 5C.2 — governed synthetic execution

The synthetic governed replay binds sizing, concentration, allocation and loss controls to one simulator. It serializes approval through reservation, checks outstanding IOC entries again before matching, and cancels invalidated or unfilled quantities. A recognized partial fill receives a stop for its actual quantity at recognition. The simulator rejects foreign owner exits and unprotected direct cancellation. An observed halt cancels outstanding buys through the simulator lifecycle and keeps stops eligible. The [execution matrix](RISK_EXECUTION_MATRIX.md) documents the audited paths, enforcement, legacy isolation and remaining blockers.

The repeated two-strategy crash fixture processed 254 batches and 508 candles in 0.242 and 0.244 seconds. The first pass handled about 2,099 candles per second. Whole-process peak RSS was 130.0 MiB. One intent was approved, one was reduced by the correlation cap and one was rejected for an unconfigured strategy. The simulator cancelled one IOC remainder and one competing entry whose approval became stale after the first fill changed the account. Peak sampled exposure was ₹2,506.25 and peak sampled planned risk was ₹131.25.

Five shares entered at ₹100 with a ₹95 stop and exited after an overnight gap at ₹40. The gross loss was ₹300 against ₹25 of planned stop-distance loss at the actual entry price. ₹18.98 in charges brought net realized loss to ₹318.98 and triggered a hard drawdown halt. Recognition and initial stop eligibility each took 60 seconds from the fill. A ₹9 per-share adverse excursion in the uncovered candle was possible and none was confirmed. A separate delayed-observation test measured 120 seconds to initial eligibility. The repeated benchmark fingerprint was `2c7be59573dbc0b1a79d701de31601c0a60df75a6e864544294509e9cce370e0`.

All 409 offline tests passed in 55.12 seconds, including 131 focused checks. Ruff lint and formatting across 227 files, Mypy across 140 source files, offline lock consistency and Git whitespace checks passed. The full suite emitted the existing Joblib physical-core detection warning.

The governed profile supports single-owner delivery positions. It preserves historical managed, coordinated and intraday replay as separate paths. Governed mixed-owner holdings require owner-selective lot accounting. Broker acknowledgments, order and position recovery, higher-resolution protection evidence, and mandatory integration into the warehouse replay and managed intraday paths remain open. Operational gates remain enforced and the package remains v0.7.0.

## Phase 5D.1A — risk enforcement boundary remediation

Reproduced F1 with a custom proposer on a verified warehouse replay fixture. Before remediation the proposer ran and an authoritative execution result was persisted. Reproduced F5 with a loss-only simulator. It accepted a direct buy under a recorded emergency halt and filled a pending DAY buy after that halt became known.

Authoritative warehouse execution now fails before replay or persistence. Verified signal-only replay and explicitly labelled exploratory execution remain available. Experiment and walk-forward consumers reject authoritative execution and reuse. Reports identify legacy exploratory, partial-risk and fully governed execution, and interpret earlier artifacts without rewriting their provenance. The simulator blocks monitored buys when it cannot verify the loss checkpoint and attempts lifecycle cancellation of pending buys. An injected cancellation failure preserved the working buy and its reserve while an inventory-backed stop filled correctly. Risk-aware entry paths reject hypothetical stop claims unless the order, ledger and market evidence support them.

Three prior opt-in test expectations accepted hypothetical protection as execution evidence. Their replacements preserve the sizing and allocation assertions but require rejection when protection cannot be verified. Separate tests cover acceptance with matching stop and reservation evidence. The analytics diagnostics fixtures explicitly clear profile metadata when discarding execution evidence.

Full governed warehouse execution remains a release blocker. Findings F2, F3, F4, F6, F7, F8 and F9 remain open. See the [execution matrix](RISK_EXECUTION_MATRIX.md).

Verification passed with 418 offline tests in 59.06 seconds, including 149 focused checks. Ruff lint and formatting across 228 files, Mypy across 140 source files, offline lock consistency and tracked and untracked Git whitespace checks passed. The full suite emitted the existing Joblib physical-core detection warning. Operational and licensing gates remain enforced. The working version is v0.7.0 at checkpoint 75733cd with local changes.

## Phase 5D.1B — co-batched order revalidation

Reproduced F2 on the Phase 5D.1A checkout. The crash fixture authorized two buys, filled the first and cancelled the peer as invalid loss evidence. The loss checkpoint comparison and exact economic-state equality treated recognized cash, fees and positions from an authorized sibling as unexpected changes. Instrument sorting determined who got that first opportunity.

The governed matcher now verifies the opening book, tracks simulator-controlled changes, and rechecks the complete policy at each candidate. It excludes the candidate from pending exposure, restores its own reserve once in the evaluation view and still restricts actual settlement to that reserve. Previously available marks support the recognition-time projection. Chronological modeled times take priority, followed by risk-reducing exits and admission sequence. Risk limits can still bind after an earlier fill. At a 15% correlation cap on ₹10,000 equity, the first five shares and the second ten fit before fees. The first fill's charges lower the basis enough to reduce the second to five shares.

The repeated 254-batch and 508-candle crash scenario took 0.278 and 0.297 seconds, about 1,829 candles per second on the first run, at 127.7 MiB peak process RSS. One buy intent was approved, one was reduced and one was rejected before creating an order. Four orders were admitted, including stops for both positions. The peer filled ten shares and retained its active stop. The original entry filled five shares, cancelled its IOC remainder, and later exited all five after the gap. Net realized P&L was −₹318.98, net unrealized P&L was ₹198.61, charges were ₹20.37 and terminal equity was ₹9,879.63. Peak sampled exposure was ₹2,506.25 and peak planned risk was ₹250 as the peer's mark rose above its stop. The portfolio moved from normal to drawdown review. The same gap realized the original loss, while the filled peer's unrealized gain changed the portfolio-level outcome from the baseline hard halt. Repeat fingerprint was `d8b86f44035c51eaf1663e63a8a7f0dc8ba8bb8f982ebf49766f0d4d83d83291`.

The governed subset and legacy boundaries remain scoped as documented in the [execution matrix](RISK_EXECUTION_MATRIX.md). F3, F4, F6, F7, F8 and F9 remain open. The benchmark is evidence for this F2 scenario and does not close F7.

Verification passed with 427 offline tests in 56.74 seconds, including 130 focused checks. Ruff lint and formatting across 228 files, Mypy across 140 source files, offline lock consistency and Git whitespace checks passed. The full suite emitted the existing Joblib physical-core detection warning. The package remains v0.7.0 at checkpoint 75733cd with local changes.

## Phase 5D.1C — protective order failure and exposure recovery

Reproduced F3 with an internal stop-installation exception and a genuine stop rejection after a committed fill. Both raised out of matching despite the retained BUY fill, inventory and charges. A same-session suspension learned at recognition could also suppress the earlier fill. The governed matcher now evaluates instrument status at each causal boundary and reports failed protection against the committed fill. It halts new entries, journals the emergency and attempts lifecycle cancellation of pending buys. Failed cancellations preserve their reserves and require explicit retry.

The bounded recovery path can prepare one owner-scoped market exit for uncovered, unreserved shares following a later eligible observation. Subsequent matching uses normal liquidity, lot and inventory rules. Existing stops survive and can continue to protect their reserved quantity. Inventory left by insufficient liquidity, suspension or a failed transaction stays visible. Recovery never resets the emergency halt.

The six-candle fixture committed five shares at ₹100, cancelled the entry remainder and failed to install the ₹95 stop. Coverage at recognition was zero of five shares. One recovery exit was submitted on a later cutoff, could not match on a zero-volume candle and ultimately sold five at ₹93. The position was uncovered for 180 seconds from modeled entry to modeled exit, and for 180 seconds from failed protection to exit recognition. Confirmed maximum adverse excursion was ₹7 per share. The entry-candle low implied a possible ₹9 excursion with unknown intrabar ordering. Net realized P&L was −₹54.09 after ₹19.09 in charges on a ₹35 gross loss. Terminal equity was ₹9,945.91, with ₹447.11 in unsettled sale proceeds and zero terminal shares. The loss state moved from normal to emergency halt and stayed there after the exit.

Two runs took 0.0157 and 0.0113 seconds with 133.0 MiB peak whole-process RSS. Replay fingerprint was `4d74db7804435afa4862fa6851ff70d6af3bba7f582e64094d86eaec92f8adfc` on both runs. Execution and accounting fingerprints also matched. The benchmark is a local synthetic failure fixture.

See the [execution matrix](RISK_EXECUTION_MATRIX.md). F4, F6, F7, F8 and F9 remain open. Broker-native protection, persisted order and inventory recovery, authoritative execution and higher-resolution sequencing remain out of scope.

Verification passed with 140 focused checks and 442 offline tests in 57.35 seconds. Ruff lint and formatting across 229 files, Mypy across 140 source files, offline lock consistency and Git whitespace checks passed. The full suite emitted the existing Joblib physical-core detection warning. The package remains v0.7.0 at checkpoint 75733cd.

## Phase 5D.1D — strategy ownership and benchmark evidence

Reproduced F4 in the legacy exploratory path. Two strategies bought five shares each at ₹100. The second strategy's SELL consumed the first strategy's FIFO lot. At a ₹95 planned stop, the retained attribution incorrectly removed ₹500 capital and ₹25 planned risk from the first strategy and left the same amounts on the selling strategy. Governed delivery now reconciles active reservations and recognized acquisitions to one owner before admission and matching. It blocks foreign exits and retains backed same-owner protection and recovery. The existing flat-entry rule continues to block governed scale-ins.

Reproduced F7 on the pre-change checkout. The four-batch default took 344 minutes of modeled time to the first observed eligible stop bar. The 254-batch run took one minute. Earlier populated-run fingerprints and measurements did not describe the sparse fixture. The [benchmark evidence](GOVERNED_EXECUTION_BENCHMARK.md) supersedes those comparisons and records four explicitly named two-run scenarios with matched replay, execution and accounting fingerprints.

The sparse, intermediate and delayed crash scenarios each ended at ₹9,879.63 equity and retained the peer's protected ten shares. The delayed scenario first observed an eligible bar 240 seconds after modeled entry, with the bar opening at 120 seconds. The protection-failure scenario liquidated the five uncovered shares and ended at ₹9,945.91 with the emergency halt still active. Peak process RSS across the eight runs was 133.2 MiB.

F6, F8 and F9 remain open. Phase 5D.2B retains owner-selective accounting. See the [execution matrix](RISK_EXECUTION_MATRIX.md) for the local governed scope and the outstanding execution restrictions.

Verification passed with 151 focused checks and 453 offline tests in 57.63 seconds. Ruff lint and formatting across 232 files, Mypy across 140 source files, offline lock consistency and Git whitespace checks passed. The full suite emitted the existing Joblib physical-core detection warning. The package remains v0.7.0 at checkpoint 75733cd.

## v0.8.0 — Verified Synthetic Risk and Governed Delivery Research

The `phase-5d1-verified-synthetic-risk-governance` checkpoint covers independent pretrade evaluation, position sizing and portfolio exposure limits, sector and correlation concentration controls, strategy capital and risk allocation, and persistent loss controls. Governed synthetic delivery adds reservation-aware simultaneous order revalidation, protection failure handling with conservative recovery and verified single-owner instrument restrictions. The four governed benchmark fixtures retain their original evidence and fingerprints. [Benchmark results](GOVERNED_EXECUTION_BENCHMARK.md)

Phase 5D.1E gave a **conditional go** for the scoped synthetic release. The independent audit passed 453 offline tests, 142 focused unit tests and 30 focused integration tests, reproduced all four benchmark scenarios and found zero Critical or High release blockers in the scoped governed simulator. It verified F1, F2, F3 and F7 as fixed and F4 and F5 as safely contained.

F6 covers delayed closing observations and session handling. F8 covers persistent recovery and integration limitations. F9 covers protection activation latency and intrabar uncertainty. All three remain open. Non-IOC reservation surplus is tracked separately. Phase 5D.2B retains owner-selective accounting. The partial-risk profile retains raw admission, DAY gap-up fills without the governed entry cap, and caller-driven valuation. Profile evidence cannot promote partial-risk execution to the fully governed or authoritative scope. [Execution matrix](RISK_EXECUTION_MATRIX.md)

The release covers research with synthetic data. Authoritative real-data execution, real ingestion and archival, paper trading and live trading remain gated.

Release verification passed with 453 offline tests in 57.28 seconds and 12 focused operational-gate checks. Ruff lint and formatting across 233 files, Mypy across 140 source files, offline lock verification and installation, and Git whitespace checks passed. The full suite emitted the existing Joblib core-detection warning. The CLI reported v0.8.0 and the expected phase. Local health-check confirmed research mode with real ingestion and archival disabled. The release review covered 53 files, including the existing audit work. Credentials and local artifacts are excluded, and the Git index is empty at `75733cd`.

## Phase 1C.5E — Global Datafeeds provider evaluation

Located both original owner-supplied spot-index archives and reproduced 2,069 minute rows and 510,107 tick observations. The existing candle inspector matched all 1,875 regular-session slots under an explicit diagnostic timestamp and calendar assumption. Actual session evidence and first availability remain open. The tick scan found 89,137 exact repeats and 382,804 observations beyond the first per timestamp. All price and quantity fields for bid and ask were zero. The samples support index diagnostics and leave tradable-equity and licensing claims unverified.

The comparison records vendor-reported split and bonus adjustments, bulk retention, private ML and VPS use, conditional independent-broker use, paper-trading restrictions, and announcements coverage. At the quoted Nifty50 spot-index minute rate, the undiscounted totals with GST are ₹35,400 for five years, ₹70,800 for ten and ₹113,280 for sixteen. Equity reference and quote samples, formal usage terms and separate equity prices are pending. Phase 1C.5F remains a separate feasibility study with independent raw controls and point-in-time action evidence. [Provider assessment](PROVIDER_READINESS.md)

Offline verification passed with 29 focused tests covering provider evaluation, configuration gates and mocked FYERS integration. The provider capabilities CLI validated the updated matrix, and quote arithmetic and Git whitespace checks passed. The phase changed documentation and matrix configuration only.

## Phase 1C.5F.1 — FYERS reconstruction feasibility and evidence design

Documented conditional split and bonus invertibility, alternative dividend and volume models, and information loss from quantization and complex events. A synthetic quarter-factor example yielded four possible raw ticks for one rounded adjusted price despite a zero adjusted-space round-trip error. The Phase 1B.2 bonus observations support a hypothesis to test. They leave the FYERS factor chain, rounding, dividend formulas and minute-level recoverability unresolved.

A bounded Phase 1C.5F.2 pilot is justified once usage rights, independently licensed raw NSE/BSE equity controls and verified point-in-time corporate actions are available. The design separates daily and minute acceptance and includes execution sensitivity, preserved ambiguous outcomes and independent approval before any raw execution classification. The provider comparison remains open and the current operational gates remain in force. [Feasibility and pilot design](FYERS_RECONSTRUCTION_FEASIBILITY.md)

Offline verification passed with 33 focused tests across corporate-action and reference logic, canonical candle encoding, provider diagnostics, readiness and mocked FYERS behavior. Bounded synthetic arithmetic verified the factors, inverse candidates and round-trip examples. Documentation links and tracked and untracked Git whitespace checks passed.

## Phase 5D.2A — causal session handling and protection latency

Reproduced F6 on the v0.8.0 path. A final minute with a one-second arrival delay produced missing closing evidence and a session-gap entry halt the next day. The opt-in local governed path now carries the verified economic close forward only after timely and complete evidence is processed. It journals staggered marks and conflicts, preserves accepted closes and loss latches, and keeps working protective exits available when new entries are blocked. A late closing candle cannot match orders after the session has closed.

Reproduced the full-bar effect under F9. With a one-second processing offset, a stop submitted 61 seconds after modeled entry first saw an eligible full bar at 120 seconds. The sparse fixture saw its first opportunity at 20,640 seconds despite eligibility at 60 seconds. The simulator records first opportunity availability and processing, respects pending activation in new-entry checks and leaves structural minute-bar and intrabar uncertainty open.

All six benchmark pairs reproduced replay, execution and accounting fingerprints. A timely one-second closing delay preserved the next-day risk baseline. A six-second delay under five seconds of grace blocked the same next-day BUY, while the overnight stop could still execute. Terminal equity was ₹9,879.63 in both cases. Historical v0.8.0 benchmark fixtures and digests remain intact. [Phase 5D.2A benchmark](GOVERNED_EXECUTION_BENCHMARK_5D2A.md)

F6 is fixed within the new governed policy. F9 is partially addressed and F8 remains open. Phase 5D.2B can be scoped separately for owner-selective lots. It still depends on independent review of the governed lifecycle and has no authorization to expand operational trading modes.

Final verification passed with 21 new tests, 103 focused checks and 474 offline tests in 61.31 seconds. Ruff lint and formatting, Mypy across 140 files, offline lock consistency and Git whitespace checks passed. The full suite emitted the existing Joblib core-detection warning. The CLI remains v0.8.0. The health check reported research mode with real ingestion and archival disabled. Paper, live and authoritative execution gates passed regression coverage.

## Phase 5D.2B — owner-selective lot accounting

Reproduced F4 with five legacy shares from A at ₹100 and five from B at ₹120. B's sale of five at ₹130 consumed A's FIFO lot while account-average basis produced ₹100 gross and ₹95.50 net realized P&L. Owner-selective accounting attributes ₹50 gross and ₹45 net to B in that fixture and retains A's ₹500 acquisition basis.

The opt-in local causal delivery path binds orders, acquisitions, sell reservations and charges to the owner. Per-owner FIFO reconciles partial quantities and basis to the portfolio. Different strategies may hold the same instrument and retain separate protection and recovery. Same-owner scale-ins stay gated. Portfolio caps aggregate exposure, while strategy budgets use the verified owner stops. System recovery exits only the owner of the failed protection.

The partial-exit benchmark retained A's five backed shares, exited B in two slices and reconciled terminal equity to ₹10,042.17. The failure-and-recovery case exited B's ten shares while preserving A's stop and the portfolio emergency halt. It reconciled to ₹10,063.16. Replay, execution and accounting fingerprints repeated in both cases. All v0.8.0 and Phase 5D.2A benchmark fingerprints were verified. [Benchmark evidence](GOVERNED_EXECUTION_BENCHMARK_5D2B.md)

Verification passed with nine new tests, 183 focused checks and 483 offline tests in 59.81 seconds. Ruff lint and formatting, Mypy, offline lock consistency, Git whitespace checks, the version command and the research health check passed. The full suite emitted the existing Joblib core-detection warning. F4 is fixed within the verified opt-in scope. F8 and residual F9 remain open. Phase 5D.2C can be reviewed separately for cross-owner emergency coordination. Version remains v0.8.0 and operational gates remain in force.

## Phase 5D.2C — governed intraday execution and coordinated risk reduction

Reproduced the delivery-only governed admission guard and the separate allocation mismatch with a delivery strategy requesting intraday. The opt-in profile now verifies intraday allocation, calendar-relative cutoffs and explicit owner and product reservations. Owners in both products can hold the same instrument under common portfolio exposure limits. Same-owner scale-ins stay gated.

Square-off and authorized emergency commands use owner-specific market exits. They preserve existing marketable reservations and locally roll back failed stop handoffs. Partial fills retain exact owner basis and reservations. Missing or delayed liquidity can leave unresolved holdings, which stop rollover and latch the halt. Phase 5D.2A closing-grace valuation stays separate from executable liquidity.

All six new benchmark pairs reproduced their replay, execution and accounting fingerprints. The unresolved-liquidity case retained five intraday shares and reconciled ₹9,499.41 cash plus ₹510.00 market value to ₹10,009.41 equity. The mixed case retained the delivery owner's backed five-share stop and reconciled to ₹10,008.00. All twelve historical scenarios reproduced their published fingerprints. [Benchmark evidence](GOVERNED_EXECUTION_BENCHMARK_5D2C.md)

Verification completed with 22 new tests, 91 focused checks and 505 offline tests in 58.00 seconds. Ruff lint and formatting, Mypy, offline lock consistency, Git whitespace checks, CLI version and research health checks passed. The existing Joblib core-detection warning remained. F8 and residual F9 remain open. Phase 5D.2D awaits owner review. Version remains v0.8.0 and operational gates remain active.

## Phase 5D.2D — governed warehouse replay and research integration

Reproduced F1 by passing a custom order proposer to authoritative warehouse replay. Rejection occurred before the proposer ran or the result store changed. The experiment and walk-forward authoritative gates also passed. The explicit synthetic research runner now joins verified warehouse and reference inputs to the existing governed simulator and emits a separately versioned result. Signal adapters are bound to current owner, product, instrument, side and cutoff. The simulator retains independent risk admission, matching-time revalidation and owner-specific accounting and execution safeguards.

Verified delivery, intraday and mixed ownership, scoped emergency orders, recovery after failed protection, causal closing grace, inventory-backed strategy exits and terminal failure reporting. The incomplete-valuation and unresolved-exposure outcomes stay visible. Legacy managed strategies, experiment and walk-forward execution cannot use the new governed artifact. The scoped rollout uses stable synthetic cash-equity specifications, zero extra entry-clock delay, verified full sessions, and synthetic fee, settlement and corporate-action coverage evidence.

All nine evaluated benchmark pairs reproduced their complete results. The spoofed-owner case was blocked twice. All 18 earlier scenarios reproduced their three published fingerprints. The mixed-owner case reconciled INR 9,498.40 cash plus INR 500.00 in delivery inventory to INR 9,998.40 equity, with INR 1.60 charges. The delivery case matched an equivalent direct local run's fills, owner positions, reserves and financial balances. [Benchmark evidence](GOVERNED_WAREHOUSE_BENCHMARK_5D2D.md)

Final verification passed with 30 new regressions, 124 focused tests and 535 offline tests in 59.81 seconds. Ruff lint and formatting, Mypy, offline lock checks, Git whitespace, CLI version and research-mode health checks passed. The existing Joblib core-detection warning remained. Package version remains v0.8.0. Authoritative execution, real ingestion and archival, paper and live trading remain gated. F8 remains open for durable execution recovery and broker reconciliation. F9 remains partial for minute-bar latency and sequencing. Ready for independent Phase 5D.3 audit of the synthetic scope.

## Phase 5D.4 — independent audit remediation

Reproduced M1 on independently built two-equity seals. Physical identifiers changed risk context, replay and outer report hashes while execution and accounting matched. The complete verified candle stream now supplies the logical dataset identity. Version 1.1.0 preserves physical custody separately and version 1.0.0 retains its original full-artifact hash.

Reproduced M2 with a one-second-late closing candle in the loss journal and only 13 of 14 eligible warehouse minutes. The bound grace and valuation-age rule now supplies both the simulator and research consumers. Exact-boundary and staggered marks are covered, and matching remains limited to eligible regular-session observations. Reproduced M3 with a future delisting date visible before its announcement. Strategy callbacks now use the observed decision-scoped projection.

Eight independently sealed benchmark pairs reproduced their semantic replay, execution, accounting and result fingerprints. The mixed-product example reconciled INR 9,498.40 cash plus INR 500.00 inventory to INR 9,998.40 equity after INR 1.60 in charges. All 18 published local cases reproduced. The nine Phase 5D.2D executions retained their original execution and accounting fingerprints and the spoofed proposer stayed blocked. The migration explains their replay and result fingerprint changes. [Phase 5D.4 benchmark](GOVERNED_WAREHOUSE_BENCHMARK_5D4.md)

Final verification passed with 21 new regressions, 190 focused tests and 556 offline tests in 68.98 seconds. Ruff lint and formatting, Mypy, offline lock consistency, Git whitespace checks, CLI version and the research health check passed. The existing Joblib core-detection warning remained. L1 and L2 retain their documented behavior. F8 remains open and F9 remains partial. The synthetic scope is ready for targeted independent re-audit. Version remains v0.8.0, with operational and governed research integration gates still enforced.

## Phase 1C.5G — Global Datafeeds local sample foundation

Added authorized local CSV and ZIP decoding for NSE equity minute samples, explicit clock and adjustment provenance, stable instrument mapping and canonical candle candidates. Declared-unadjusted prices remain `UNVERIFIED`. Provider-adjusted prices carry their separate class. Diagnostic reports bind physical source bytes and sorted normalized content. A bounded disk index excludes duplicate keys, records missing verified-grid minutes and compares paired OHLCV factors without holding the sample in memory. The inspection, planning and comparison commands remain outside warehouse publication.

Benchmark 1C.5G.1 matched 112,500 candles per side across 100 synthetic equities and three sessions. All volumes matched. Each symbol had one change from factor 4 to factor 2, with no within-candle inconsistencies or missing intervals. Normalization took 11.18 seconds and comparison took 0.91 seconds, with 259.8 MiB peak process RSS. The fixture exercised 225,000 source rows at about 18,607 rows per second including comparison. Multi-year throughput and licensed equity authenticity remain unverified. [Provider readiness and CLI](PROVIDER_READINESS.md)

Verification passed with 18 new regressions, 38 focused tests and 574 offline tests in 65.62 seconds. Ruff lint and formatting, Mypy and Git whitespace checks passed. The existing Joblib core-detection warning remained. Authoritative execution, real ingestion and archival, paper trading and live execution remain gated. The Phase 5D work remains unstaged alongside this phase.

## Phase 1C.5H.1 — Decision-scoped split and bonus research adjustments

Added an independent research view over the existing corporate-action ledger and immutable raw candles. The view requires verified RAW source evidence, observed candle timing and a verified point-in-time inventory of corporate-action revisions. It withholds conflicting, missing, unverified and unsupported evidence. Valid revisions produce exact cumulative price and reciprocal share-volume factors. Original traded prices and observed volume remain in the raw candle. Local manifests pin the methodology, cutoff, sources, revision evidence and candle fingerprints.

The synthetic RELIANCE-equivalent fixture returned price multipliers of 1/4 before the 2017 bonus, 1/2 between the 2017 and 2024 bonuses, and 1 after the 2024 bonus. A 1-for-3 reverse split returned a price multiplier of 3 and an exact share-volume multiplier of 1/3. Later publication, receipt and revisions retained the earlier manifest fingerprint. Vendor-declared unadjusted samples remain unverified.

The bounded benchmark covered 37,500 synthetic minute candles across 100 sessions for one instrument and two bonus events. Adjustment and fingerprinting took 0.77 seconds at about 48,604 candles per second. End-to-end time was 1.11 seconds with 171.7 MiB peak process RSS. The 2,834-byte manifest round-tripped and its fingerprint reproduced across the benchmark runs. [Benchmark script](../scripts/benchmark_phase1c5h1.py)

This phase provides a one-instrument batch research API. Bulk materialization, fractional-volume feature integration, archival reconstruction of missing receipt evidence, unsupported adjustment methodologies and real reference-data verification remain open. Authoritative publication, real ingestion and archival, paper trading and live execution remain gated. Existing execution prices, portfolio accounting and Phase 5D and 1C.5G work are preserved.

Verification passed with 23 new regressions, 52 focused tests and 597 offline tests in 67.44 seconds. Ruff lint and formatting, Mypy across 146 source files and Git whitespace checks passed. The existing Joblib core-detection warning remained.

## Phase 1C.5I.1 — Independent historical equity reconciliation

Added `provider-sample-reconcile` over the existing bounded local sample inspector and session aggregator. The workflow compares compatible OHLCV observations on exact shared intervals, records missing and unresolved intervals separately, and reports corporate-action evidence discrepancies. Complete daily aggregates and native daily candles have their own comparison. Source checksums, explicit conventions and caller-supplied review evidence retain their provenance.

A synthetic minute had a high of ₹106 and a low of ₹94 in one source, versus ₹104 and ₹96 in the other. A ₹105 target and ₹95 stop are both touched in the first source and neither is touched in the second. The daily prices agreed because another minute set both session extrema. This checks threshold reach only. Execution and intrabar ordering remain outside the diagnostic.

The bounded benchmark reconciled 30,000 source minute candles across eight instruments and five sessions. It matched 15,000 minute intervals and 40 daily intervals. Reconciliation and serialization took 0.58 seconds, about 51,428 source candles per second. End-to-end time was 1.54 seconds. Peak RSS including the repeatability check was 300.5 MiB. The deterministic JSON report was 21,965 bytes. [Benchmark script](../scripts/benchmark_phase1c5i1.py)

Independent acquisition and historical reference completeness still need external evidence. The workflow does not approve providers or establish minute accuracy from daily data. It remains bounded to local sample inspection. Phase 1C.5G bulk normalization and all operational gates retain their existing paths.

Verification passed with four new regressions, 31 focused tests and 601 offline tests in 68.46 seconds. Ruff lint and formatting, Mypy across 147 source files and Git whitespace checks passed. The existing Joblib core-detection warning remained.

## Phase 5D.5 — Targeted execution and research integrity verification

The existing Phase 5D.4 corrections for M1–M3 reproduced on the current working tree. No production code changes were required. Two focused regressions cover persisted quality-report custody across different warehouse layouts and decision-scoped suspension and resumption. Phase 1C.5G, 1C.5H.1 and 1C.5I.1 work was preserved.

All 18 historical local benchmark cases reproduced their published replay, execution and accounting fingerprints. All nine original Phase 5D.2D version 1.0.0 artifacts reloaded and matched their stored full-artifact hashes. Current runs for those nine cases matched the published execution and accounting hashes and retained the documented replay-hash migration. The out-of-scope proposer remained blocked. All eight Phase 5D.4 pairs reproduced within the current source identity. Their logical dataset, replay, execution and accounting hashes matched the saved Phase 5D.4 evidence. The semantic hash change relative to that evidence was accounted for by the updated source identity.

The mixed-product case reconciled ₹9,498.40 cash plus ₹500.00 held value to ₹9,998.40 equity. Owner-level net realized and unrealized P&L summed to −₹1.60, equal to transaction charges in the fixture. Delayed close parity retained fills, owner inventory, reservations and terminal equity. Operational gates and the existing accounting logic were preserved.

Scoped v0.9.0 readiness is limited to verified synthetic governed research. F8 durable order and inventory recovery, broker reconciliation and wider research integration remain open. F9 activation and full-bar evidence remain limited by minute-bar sequencing and liquidity uncertainty. Existing L1, L2 and non-IOC reservation limitations continue to apply. [Execution matrix](RISK_EXECUTION_MATRIX.md)

Final verification passed with 143 focused tests and 603 offline tests in 74.68 seconds. Ruff lint and formatting, Mypy across 147 source files, offline lock consistency and Git whitespace checks passed. The existing Joblib core-detection warning remained. The package remains v0.8.0 and the staging index is empty.

## v0.9.0 — Verified Synthetic Research and Governed Execution

The CLI phase is `phase-5d5-verified-synthetic-research-governed-execution`. This checkpoint packages the owner-approved Phase 5D.5 evidence and reviewed development since v0.8.0. It includes synthetic governed warehouse and intraday replay, owner-selective accounting, reservation-aware risk checks and the M1–M3 audit corrections. The local Global Datafeeds CSV and ZIP adapter, independent point-in-time split and bonus research views and cross-source historical OHLCV reconciliation retain their original provenance and verification boundaries.

Phase 5D.5 verified historical benchmark compatibility, logical versus physical warehouse custody, causal final-candle valuation and lifecycle visibility. Historical benchmark records retain their original versions and hashes. The released execution scope is synthetic. Real-market profitability, predictive performance and production readiness remain unverified.

F8 leaves durable order, fill, reserve and owner-inventory recovery, broker reconciliation and wider research-runner integration open. F9 retains exposure before protection activates, unavailable intrabar ordering and uncertain executable liquidity. L1 retains the zero extra warehouse entry delay constraint. L2 retains first-qualifying-seller DP fee attribution. Non-IOC reservation surplus remains separately deferred. [Risk and execution matrix](RISK_EXECUTION_MATRIX.md)

External prerequisites include licensed independent RAW historical equity observations, explicit retention and processing rights, and verified calendars, instrument lifecycle records, corporate actions and historical constituents. FYERS adjusted history and restrictions on paper trading, private forward-testing and direct cross-broker use remain in force. Global Datafeeds claims and local sample consistency leave formal licensing and independently verified equity authenticity open. Upstox and NSE enquiries remain pending. Authoritative execution, real ingestion and archival, paper trading and live execution remain gated. [Provider readiness](PROVIDER_READINESS.md)

Release verification passed with 603 offline tests in 75.67 seconds and 25 focused safety checks. Ruff lint and formatting, Mypy across 147 source files, offline lock validation and installation, and Git whitespace checks passed. The existing Joblib core-detection warning remained. The CLI reported v0.9.0. A local health check confirmed research mode with real ingestion and archival disabled. The release review covers 71 project files and excludes credentials, vendor datasets, generated artifacts and runtime state.

## Phase 5D.6A — Durable synthetic execution journal

Implemented an opt-in SQLite execution journal from the published v0.9.0 checkpoint at `0f51bfb`. A committed event binds the typed command, deterministic receipt, prior digest and durable head. Recovery uses fresh governed execution, accounting and loss-monitor projections. It verifies commands and receipts throughout the committed prefix and reconciles working reservations against the cash and position ledgers. Earlier replay artifacts and their fingerprints retain their existing contracts.

Process-exit tests cover both sides of commit. A failed pre-commit write restores the prior reservation and allows the exact synthetic event to be processed once. An exit after commit restores the partial fill, charge and five-share protective reservation and reuses the durable receipt on retry. The focused cases also verify a partial protective exit, exact fill-notification deduplication, contradictory evidence, truncated journals, stale writers and emergency recovery. A committed uncertain-submission identity stays unresolved under an emergency halt. Existing protective exits remain eligible through the simulator. The journal supplies no broker dispatch, fill ingestion or resend path.

The bounded benchmark recovered 250 committed events with one open five-share position and its backed stop. Persistence took 0.51 seconds and verified recovery took 0.33 seconds, about 765 events per second. Peak process RSS was 131.5 MiB. The checkpointed SQLite file was 1,097,728 bytes after the exit. A resumed protective exit produced a second fill and terminal equity of ₹9,955.91. A second recovery and retry reproduced the committed result. [Benchmark script](../scripts/benchmark_phase5d6a.py)

F8 remains open for broker acknowledgments and reconciliation, external fill handling, recovery integration in other runners, and checkpointing for long journals. The local integrity chain requires an intact SQLite file and provides no external exactly-once guarantee. F9 and operational gates retain their existing scope. [Risk and execution matrix](RISK_EXECUTION_MATRIX.md)

Final verification passed with 14 new journal regressions, 66 focused tests and 617 offline tests in 73.80 seconds. Ruff lint and formatting, Mypy across 149 source files and Git whitespace checks passed. The existing Joblib core-count warning remained. Package version remains v0.9.0.

## Phase 5D.6B — Broker-independent reconciliation foundation

Added provider-independent broker order, fill, position and funds evidence to the opt-in durable synthetic journal. Complete account snapshots bind identity, history, cutoffs and pagination. Reports distinguish verified matches, timing differences, unknown orders, missed and duplicate fills, and inconsistent inventory or balances. The persisted synthetic submission marker survives a lost acknowledgment and carries no resend capability.

A recovery trial takes retained causal observations and reconstructs the fills through governed matching. Verified execution and accounting receipts commit together. A conflicting cash balance rolls back the trial and leaves the prior gate closed. The synthetic lost-acknowledgment and partial-fill scenarios reproduce uninterrupted cash, inventory, reservations, fees and equity. Stale snapshots, missing pages, unknown orders and contradictory evidence block new exposure. Existing protective stops and the emergency halt remain effective.

The bounded benchmark reconciled a two-page synthetic snapshot and recovered two fills across 100 retained observations. Snapshot assessment took 1.33 ms, verified recovery and commit took 106 ms, and reopening and re-verifying took 119 ms. Peak process RSS was 137.6 MiB and the local journal was 147,456 bytes. Terminal equity was ₹9,955.91. [Benchmark](../scripts/benchmark_phase5d6b.py)

F8 remains open for real adapter authentication and acknowledgment handling, broker clearing and correction semantics, operator reconciliation, and integration with other runners. This phase needs full synthetic history and retained market observations, and cannot repair fills for already-consumed cutoffs. No broker connectivity, paper or live execution, position repair, or external exactly-once guarantee is enabled. [Execution matrix](RISK_EXECUTION_MATRIX.md)

Final verification passed with 13 new broker reconciliation regressions, 72 focused tests and 630 offline tests in 77.62 seconds. Ruff lint and formatting, Mypy across 151 source files and Git whitespace checks passed. The existing Joblib core-count warning remained. The package version is v0.9.0 and the staging index is unchanged.

## Phase 5D.6C — Durable governed warehouse recovery

Added opt-in decision journaling to the sealed synthetic governed warehouse runner. The journal binds the exact physical seal, logical dataset, configuration, strategy, reference and execution inputs. It records processed cutoffs, intent identities, feature and signal digests, strategy diagnostics and financial execution receipts. Recovery recreates the committed prefix in a disposable projection, verifies each receipt, reconciles independently supplied synthetic broker evidence at the recovered cutoff, then advances under the existing risk and order lifecycle. A process lease prevents concurrent ownership. Completed results retain their existing artifact format.

Eight forced process exits covered strategy processing, entry reservation, partial fills, stop installation, both sides of a transaction commit, session rollover and an emergency halt. Recovered and uninterrupted results matched including orders, fills, owner inventory, reserves, fees, equity, feature and strategy evidence, and replay, execution, accounting and result fingerprints. The recovery path rejected changed configuration, strategy or physical seals, a truncated journal, a rehashed contradictory receipt, incomplete broker pages, mismatched funds and concurrent access.

The bounded benchmark used six synthetic sessions, 84 candles and 90 decision cutoffs. The uninterrupted journaled run took 0.48 seconds. Recovery and continuation took 0.35 seconds, with 177.0 MiB peak process RSS across the workload and a 454,656-byte checkpointed SQLite journal. The recovered five-share partial entry and subsequent authorized emergency exit reconciled to ₹9,979.90 terminal equity after ₹20.10 in charges. [Benchmark](../scripts/benchmark_phase5d6c.py)

This scope requires trusted deterministic signal strategies, built-in intent routing, local POSIX storage and the original physical seal. It rejects broker discrepancies requiring correction. Recovery replays the committed prefix. Long-journal checkpointing, actual broker connectivity, managed and other research-runner integration and paper or live operation remain outside this phase. [Risk and execution matrix](RISK_EXECUTION_MATRIX.md)

Final verification passed with 16 new warehouse recovery regressions and 646 offline tests in 83.41 seconds. Ruff lint and formatting, Mypy across 153 source files, and Git whitespace checks passed. The existing Joblib core-count warning remained. The package stays at v0.9.0 and the staging index is unchanged.

## Phase 5D.6D — Verified durable execution checkpoints

Added additive, transactional checkpoints for the synthetic local journal and opt-in governed warehouse runner. Local recovery restores typed economic and execution state, verifies the original event chain, and replays the committed suffix. The warehouse runner reconstructs strategy and feature state from the original sealed input and verifies the regenerated state at the checkpoint. Both paths preserve the original receipts and halt, accounting and reservation rules. Broker evidence remains mandatory at the respective resume boundaries. No historical replay artifact migration is needed.

The bounded local benchmark used separate recovery workers and eight suffix events per journal. Both paths matched accounting and execution fingerprints, reserved five shares for protection and recovered ₹9,998.80 equity at each size. Checkpoint size below is the JSON payload. Peak RSS includes process imports and final fingerprint verification.

| Journal events | Full recovery | Checkpoint recovery | Checkpoint creation | Payload | Peak RSS full / checkpoint |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 30 | 43.1 ms | 18.8 ms | 1.45 ms | 19,639 B | 138.3 / 138.3 MiB |
| 120 | 154.2 ms | 19.4 ms | 1.50 ms | 19,641 B | 138.9 / 138.8 MiB |
| 300 | 432.3 ms | 21.7 ms | 1.44 ms | 19,641 B | 140.1 / 139.8 MiB |

The benchmark used one open position with stable repeated marks. More fills or changed equity observations can increase checkpoint size and creation cost. Local recovery still reads the original chain. Warehouse restoration still reprocesses all committed observations and the local timings do not quantify warehouse recovery. No pruning, real broker connectivity or wider research-runner integration was introduced. F8 and F9 retain their remaining restrictions. [Benchmark](../scripts/benchmark_phase5d6d.py) · [Risk and execution matrix](RISK_EXECUTION_MATRIX.md)

Verification passed with 663 offline tests, including 17 new checkpoint cases. The tests reproduced checkpoint and full-history accounting, recovery after process exits on either side of each checkpoint commit, and fail-closed behavior for contradictory checkpoints and missing original events. Broker reconciliation, paper and live restrictions, and existing authoritative research, ingestion and archival gates remained enforced. Ruff lint and formatting, Mypy across 154 source files, offline lock consistency, and tracked and untracked Git whitespace checks passed. The existing Joblib core-count warning remained. Package version remains v0.9.0, HEAD remains `0f51bfb` and the staging index is empty.

## Phase 5D.8 — Independent recovery audit remediation

Reproduced a same-cutoff emergency identity collision, a regressing broker observation accepted after checkpoint restore, an open order with an executed quantity, and a fill from an unknown order listed as a missed fill. A re-sealed checkpoint with its daily fee accrual removed charged a second ₹15 for the same instrument and day. Local recovery also accepted a journal switched to rollback mode or reached through a hardlinked database. A completed warehouse journal returned its result while ignoring a supplied resume snapshot.

M1 now binds liquidation and scope while retaining exact legacy retries. M2 enforces both source clocks and prevents a cached response from renewing freshness. M3 separates unrecognized fills from recoverable entries and their causally linked protective stops. LM1 validates historical accounting deltas and rebuilds fee accruals before checkpoint use. A full-chain mode compares all saved checkpoints with recomputed state. L1 enforces WAL and file or lease ownership checks. L3 adds defining-module provenance with imported helpers and closure values still outside that binding. L4 explicitly rejects resume snapshots for completed journals.

Independent two-sale fixtures reproduced identical execution and accounting under uninterrupted, checkpointed and full-chain paths. The first delivery sale charged ₹15 DP and the second charged ₹0. Four fills left ₹9,929.52 cash and equity, with ₹931.92 unsettled, ₹8,997.60 available and ₹20.48 in charges. A re-sealed checkpoint with the DP accrual removed and a checkpoint with a modified historical ledger entry were rejected.

All four synthetic recovery benchmarks completed. The 250-event local journal recovered in 315 ms and ended at ₹9,955.91. The 100-bar broker case recovered two fills and committed in 99 ms, with the same final equity. The six-session warehouse case recovered and continued in 329 ms across 90 decision cutoffs, with ₹20.10 charges and ₹9,979.90 equity. Peak process RSS was 139.7, 139.0 and 182.6 MiB respectively.

| Local journal events | Full-chain audit | Checkpoint recovery | Creation | Peak RSS full / checkpoint |
| ---: | ---: | ---: | ---: | ---: |
| 30 | 49.9 ms | 20.7 ms | 2.34 ms | 138.7 / 138.6 MiB |
| 120 | 157.1 ms | 28.0 ms | 1.54 ms | 139.1 / 138.9 MiB |
| 300 | 372.7 ms | 42.9 ms | 1.47 ms | 139.9 / 139.9 MiB |

The local benchmark compared the same synthetic histories and verified identical fingerprints under both modes. Each checkpoint had eight suffix events and a payload of about 19.6 kB. The full-chain column includes checkpoint verification. Warehouse recovery retains its strategy and feature replay cost. [Benchmark](../scripts/benchmark_phase5d6d.py) · [Risk and execution matrix](RISK_EXECUTION_MATRIX.md)


Verification passed with 680 offline tests in 91.97 seconds, including 17 new audit regressions. The 37-test remediation and warehouse run and the 67-test configuration, CLI, governed warehouse and historical compatibility run passed. Ruff lint and formatting, Mypy across 154 source files, offline lock consistency, and tracked and untracked Git whitespace checks passed. The existing Joblib physical-core warning remained. Package version remains v0.9.0 at HEAD `0f51bfb` with an empty staging index.

## Phase 5D.9 — Independent durable recovery audit

The project owner supplied the independent read-only audit verdict of **GO for the scoped synthetic checkpoint**. M1, M2, M3, LM1, L1 and L4 were independently verified fixed. L3 was verified bounded. Imported external helpers and runtime closure values remain outside strategy provenance binding.

The audit passed 680 offline tests, including 77 focused recovery tests. Ruff lint and formatting, Mypy, offline lock consistency and Git checks passed. The corrected DP charge scenario reproduced ₹20.48 in total charges and ₹9,929.52 terminal equity. At 300 journal events, full-chain recovery took 442.30 ms and checkpoint recovery took 47.47 ms with identical financial fingerprints. HEAD stayed at `0f51bfb` with an empty staging index.

The audit retained **NO-GO** for real-broker reconciliation, authoritative historical execution, paper trading and live trading.

## v0.10.0 — Verified Synthetic Durable Execution Recovery

The CLI phase is `phase-5d9-verified-synthetic-durable-execution-recovery`. The release packages the local SQLite execution journal, synthetic broker reconciliation, governed warehouse resume and verified checkpoint and full-chain replay work. The Phase 5D.7 findings M1–M3, LM1, L1, L3 and L4 are recorded with their Phase 5D.8 dispositions and regression evidence above. L3 retains imported external helper and runtime closure provenance limitations.

F8 remains open for real-broker acknowledgment and clearing semantics, authenticated evidence and operator workflows, distributed recovery and broader runner adoption. F9 retains protection activation latency, minute-bar ordering and uncertain venue liquidity. Licensed independent execution prices, verified historical reference data and provider-specific retention and processing permissions remain external prerequisites. Review the governing terms before acquisition or any planned use. Authoritative execution, real ingestion and archival, paper trading and live execution remain gated. [Provider readiness](PROVIDER_READINESS.md) · [Execution matrix](RISK_EXECUTION_MATRIX.md)

Release preparation passed all 680 offline tests in 93.71 seconds and 22 targeted operational safety tests. The existing Joblib physical-core warning remained. Ruff lint and formatting, Mypy across 154 source files, offline lock consistency and installation, CLI version and local research-mode health checks passed. The reviewed release includes 34 files. Credential pattern checks and staged whitespace checks passed. No provider or broker was contacted.

## Phase 6A.1 — Offline operational health foundation

Phase 6A.1 is the offline first step of the roadmap's existing Phase 6 paper trading, broker adapter and monitoring work. It adds deterministic healthy, degraded, critical and unknown assessments for data freshness, broker connectivity, execution heartbeat, reconciliation, persistence and loss risk. It reuses existing calendar, reconciliation and loss contracts and distinguishes verified exchange closures from missing coverage. Verified emergency halts remain critical, and a newly verified recovery input can restore health. Reports recommend blocking new exposure without changing any independent exit authorization or operational gate.

Run the synthetic demonstration from the project root.

```bash
fixture_dir=$(mktemp -d)
uv run --offline --locked python -m scripts.benchmark_phase6a1 --write-fixture "$fixture_dir/health.json"
uv run --offline --locked quantedge health-inspect --evidence "$fixture_dir/health.json"
```

The benchmark evaluated 482 observations 300 times in 0.760 seconds, about 395 evaluations or 190,304 observation visits per second. Peak process RSS was 135.1 MiB including imports and synthetic setup. The benchmark and offline CLI reproduced the same evaluation fingerprint. This benchmark measures in-process evaluation of retained synthetic inputs. Collection, notification delivery, external authentication and operational enforcement remain outside this phase.

Verification passed with 699 offline tests in 86.90 seconds, including 19 new operational health cases. The 35-test focused health, CLI and configuration run passed. Ruff lint and formatting, Mypy across 156 source files, offline lock consistency and Git whitespace checks passed. The offline CLI reported unknown when the supplied connectivity evidence was unverified and recommended blocking new exposure. The existing Joblib physical-core warning remained. Version stays at v0.10.0, HEAD stays at `3d7bcc5`, and staging is empty.

## Phase 6A.2 — Persistent synthetic operational alerts

Added local incidents and an auditable notification outbox driven by Phase 6A.1 health checks, loss evidence and reconciliation discrepancies. Stable episode IDs, exact duplicate suppression, sticky severity, escalation, notification cooldowns and retry identities persist across restart. Acknowledgment leaves the incident active. Only a newer verified check can resolve it. Critical incidents and attempt evidence remain durable when a synthetic sink fails or is interrupted. Stored and delivered records exclude raw account, credential and sink error data.

Use a local Phase 6A.1 synthetic health JSON file to record an evaluation and inspect active incidents or recent history.

```bash
uv run --offline --locked quantedge alerts-record --store /tmp/qe-alerts.sqlite --evidence health.json
uv run --offline --locked quantedge alerts-inspect --store /tmp/qe-alerts.sqlite
uv run --offline --locked quantedge alerts-inspect --store /tmp/qe-alerts.sqlite --history
```

The Python API exposes `AlertStore.acknowledge`, `AlertStore.resolve` and `AlertStore.deliver_next`. The bounded benchmark ran 300 health evaluations across 30 episodes, committed 420 lifecycle events and delivered 120 synthetic notifications in 0.645 seconds. Reopening and reading history took 1.5 ms. The database used 299,008 bytes and peak process RSS was 134.9 MiB. External notifications, continuous collection and distributed delivery remain outside this phase. [Benchmark script](../scripts/benchmark_phase6a2.py)

Verification passed with 705 offline tests in 90.27 seconds, including six new alert cases. All 30 focused alert, health and CLI tests passed. Ruff lint and formatting, Mypy across 157 source files, offline lock consistency and Git whitespace checks passed. The existing Joblib physical-core warning remained. Version stays at v0.10.0, HEAD stays at `3d7bcc5`, and the staging index is empty.

## Phase 6A.3 — Integrated synthetic operational safeguards

Opt-in durable warehouse replay now generates causal health evaluations and checks readiness before pending BUY matching and new BUY admission. It validates explicitly supplied synthetic heartbeat and broker tapes against the processing cutoff, uses eligible observed M1 marks for the complete required universe and reuses journal verification, reconciliation and independent loss state. A blocked pending BUY is cancelled through the existing lifecycle. Protective and emergency exits retain independent execution rules. Recovery must verify its committed prefix and broker evidence before new exposure, and a notification failure cannot open admission.

Both operational reports are written into committed decisions and projected into the persistent alert store. Restart can reconstruct the projection. Journal custody faults stop continuation and are recorded separately when the alert store is available. The synthetic status command reads the last projected decision and active incidents with `uv run --offline --locked quantedge operational-status --store PATH`.

The four-session benchmark processed 56 candles and 60 cutoffs. Baseline replay with snapshot capture took 0.365 seconds and safeguarded replay took 0.423 seconds. Peak process RSS across both runs was 181.8 MiB, the safeguarded journal used 540,672 bytes and the alert database used 49,152 bytes. The offline status read took 0.52 ms. Both runs produced the same execution and accounting fingerprints, one fill, ₹1.20 charges and ₹9,998.80 equity. This bounded comparison includes baseline snapshot collection and secondary projection overhead. [Benchmark script](../scripts/benchmark_phase6a3.py)

The mode requires the durable synthetic warehouse runner, matching sealed inputs and a fixed independently observed evidence tape. It does not add a collector for real brokers, actual notifications or authorization for real data or trading. The offline status is a projection and can lag when its store is unavailable. Minute-bar and production recovery limitations remain open.

Verification completed during Phase 6A.3 handover passed 713 offline tests in 1m39s (including 33 focused Phase 6A tests: 19 health, 6 alert, 8 warehouse operations). Ruff lint and formatting (287 files), Mypy (158 source files), offline lock consistency (35 packages), tracked and untracked whitespace checks, CLI version (`0.10.0`) and offline research-mode health-check passed. Handover benchmark reproduction matched identical execution (`2a5d9072...`) and accounting (`6ea726e3...`) fingerprints (`0.317s` baseline, `0.459s` guarded, `0.61 ms` status read, `174.5 MiB` RSS, `540,672 B` journal, `49,152 B` alert DB, 1 fill, ₹1.20 charges, ₹9,998.80 equity). Version remains v0.10.0, HEAD remains `3d7bcc5` and the staging index is empty.

## Phase 6A.3B — Alert projection recovery remediation

Reproduced the defect with an injected SQLite write failure at sequence 2. Before the fix, sequence 3 advanced the cursor and restart left the critical alert absent. The projector now requires a contiguous committed journal prefix and commits alert state, outbox entries and progress together. Resume and completion records advance progress without raising health alerts. Restart repairs a failed projection in order, and repeated recovery leaves incident and notification identities stable. Delivery or acknowledgment at a later time no longer prevents backfill. The primary execution journal and independent risk gates remain outside the secondary write boundary.

The regressions cover temporary storage failure, interruption on either side of the cursor update, interruption after the primary commit, successful subsequent projections, acknowledgment and delivery while projection is behind, and repeated recovery. Earlier alert stores with an unproven cursor are flagged for rebuild and their history is retained.

The 60-decision synthetic benchmark reproduced execution fingerprint `2a5d9072…` and accounting fingerprint `6ea726e3…`, with one fill, ₹1.20 charges and ₹9,998.80 equity. Projection reached journal sequence 61, including the completion marker. Baseline replay took 0.278 seconds and safeguarded replay took 0.400 seconds. Peak process RSS across both runs was 174.7 MiB.

Verification passed with 719 offline tests in 90.86 seconds, including six new regressions. All 39 focused monitoring tests and 22 operational-gate checks passed. Ruff lint and formatting, Mypy across 158 source files, offline lock consistency and tracked and untracked Git whitespace checks passed. The existing Joblib physical-core warning remained. A corrupt secondary cursor could not authorize an unsafe BUY. Version remains v0.10.0 at `3d7bcc5`, and the staging index is empty.

## v0.11.0 — Verified Synthetic Operational Monitoring and Safeguards

The owner approved the independent Phase 6A.4 GO verdict for synthetic Phase 6A.1–6A.3B. The audit passed 719 offline tests and 39 focused tests with zero Critical, High or Medium findings. The CLI phase is `phase-6a4-verified-synthetic-operational-monitoring-and-safeguards`.

Release preparation reproduced the Low hardlink finding and added startup and projection-time checks for alert database custody, plus targeted regressions. The alert store retains a contiguous transactional cursor. An unverifiable legacy cursor is flagged for rebuild into a fresh alert store from the verified primary journal with a compatible implementation. Existing alert history stays in the original store.

A heartbeat conflict stays visible until a pulse advances both the accepted anchor's sequence and event time with valid receipt chronology. A verified fresh replacement must still satisfy ordinary readiness checks, independent reconciliation and risk controls. Real broker connectivity, external notifications, authoritative execution, paper trading and live trading remain disabled. Real ingestion and archival remain gated. [Architecture](ARCHITECTURE.md) · [Execution matrix](RISK_EXECUTION_MATRIX.md)

Release verification passed 722 offline tests in 92.49 seconds, including three new hardlink regressions, plus 47 focused monitoring and CLI tests and 22 operational-gate checks. Ruff lint and formatting, Mypy across 158 source files, offline lock consistency and installation, and staged whitespace and credential-pattern checks passed. The existing Joblib physical-core warning remained. CLI version and the offline research-mode health check passed. The 60-decision benchmark retained execution fingerprint `2a5d9072…` and accounting fingerprint `6ea726e3…`, with ₹1.20 in charges and ₹9,998.80 equity. All 28 reviewed release files exclude credential files, datasets, operational databases and generated artifacts.

## Phase 8A.1 — Minimal Read-Only API Foundation

Added the optional `api` extra, the loopback-only `quantedge api-serve` command and four versioned GET endpoints for system status, projected operational status, active alerts and alert history. The application uses validated research settings and the existing synthetic alert reader. Status reports the latest projected cutoff, age, evidence digest, reason codes and contiguous cursor. Numeric projection lag remains unknown until the primary journal head can be verified by an approved read boundary. Older projection cursors require a rebuild and their alert history remains inspectable.

The API has no store initialization, migration or alert mutation path. Local requests pass peer, Host and Origin checks, and cross-origin access, proxy headers and WebSockets are disabled. Responses use bounded pages and fixed error codes without raw configuration, source paths or provider payloads. Dependency tests verify that importing the application does not load execution runners, ingestion or model registry code. The existing real-data, execution and connectivity gates still apply.

Verification passed 755 offline tests in 95.16 seconds with the API extra installed, including the 722-test baseline and 33 additional API and architecture cases. Ruff lint and formatting, Mypy across 161 source files, offline installation and lock consistency, Git whitespace checks, CLI version and research health-check passed. The existing Joblib physical-core warning remained. An actual loopback smoke test returned HTTP 200 for system status, HTTP 503 for a missing store and HTTP 403 for a foreign Host. The package and release phase remain v0.11.0 and `phase-6a4-verified-synthetic-operational-monitoring-and-safeguards`. The frontend, PostgreSQL, Docker, remote deployment and operator controls remain deferred. [Local startup](../README.md#local-read-only-api) · [Roadmap](ROADMAP.md)

## Phase 8A.2 — Read-Only Historical Data API

Added 20 loopback GET routes for warehouse versions, governance and provenance, manifests, quarantine, candles, quality revisions and reconciliation, reference coverage and verification, and ingestion plans, jobs and attempts. The API uses the existing configuration and read-only domain capabilities. Successful responses identify their provenance. Recorded catalog flags, synthetic or diagnostic scope, verified snapshot evidence and research-readiness decisions remain distinct. Missing, corrupt, superseded or unbound evidence cannot establish current readiness.

Candle requests return at most 2,000 rows with exact decimal OHLC strings. Each query uses a 256 MB DuckDB memory setting, one thread, no disk spilling and bounded manifest selection. Catalog, operational and reference readers use read-only SQLite connections without initialization or migration. Integration tests compared the SQLite source databases and evidence artifacts byte for byte across requests. SQLite WAL coordination sidecars may still be used. Traversal, symlink, pagination, time cutoff, schema compatibility and sensitive-field regressions passed.

The bounded synthetic benchmark used 30,000 minute candles across four instruments and 20 sessions, with two committed Parquet files. Over six warm requests, median latency was 2.39 ms for the dataset list, 4.72 ms for complete manifest verification and 37.99 ms for a 2,000-candle response. The first candle request took 40.47 ms, the warm maximum was 51.68 ms and the response was 645,238 bytes. Peak process RSS was 264.6 MiB including fixture construction and the in-process HTTP client. [Benchmark](../scripts/benchmark_phase8a2.py)

Verification passed 770 offline tests in 98.78 seconds including the 755-test Phase 8A.1 baseline, 29 focused API and architecture cases and 12 separately selected operational-gate cases. Ruff lint and formatting, Mypy across 165 source files, offline lock and environment consistency, and tracked and untracked Git whitespace checks passed. The existing Joblib physical-core warning remained. Package version remains v0.11.0 and the staging index is empty. Authorized vendor acquisition, real-market validation, the frontend, remote deployment, PostgreSQL and trading remain outside this phase. [API usage](../README.md#inspect-locally-acquired-historical-data) · [Contracts](DATA_CONTRACTS.md#phase-8a2-historical-inspection-api-100)

## Phase 8A.3 — Read-Only Backtesting, Analytics, Research and Model Inspection API

Added 18 loopback GET routes exposing persisted backtest runs, streamed equity/drawdown history, trades and INR transaction costs, execution/protection diagnostics, analytics performance reports and benchmark comparisons, optimization experiments, trials and Pareto fronts, walk-forward folds and parameter stability, and registered synthetic ML model metadata and non-executing checksum verification.

Added strictly read-only capabilities (`BacktestRunReader`, `ReportReader`, `ExperimentRegistryReader`, `WalkRegistryReader`, `ModelRegistryReader`) with no directory creation, migrations, or advisory locks. SQLite readers enforce `mode=ro`, `query_only=ON`, and `trusted_schema=OFF`. `ModelRegistryReader` checks byte bounds, private ownership, and SHA-256 checksums for `selection.json`, `result.json`, and `model.pkl` without importing `pickle`, `sklearn`, `joblib`, `trainer`, or `inference`. `api.app` imports research and reader modules lazily so app startup loads zero research, ML, engine, or execution-simulator code.

All routes remain GET-only on loopback with sanitized errors, exact `Decimal` string precision, explicit undefined/insufficient metric statuses, synthetic vs. authoritative provenance, holdout withholding, and bounded pagination (`limit <= 100` metadata, `limit <= 2000` equity series, `offset <= 10,000`). Optional `--experiment-registry` and `--model-registry` flags were added to `quantedge api-serve` without breaking existing CLI usage.

The bounded synthetic benchmark ([benchmark_phase8a3.py](../scripts/benchmark_phase8a3.py)) measured `295.8 MiB` peak process RSS (including fixture replays, ML training, registration, and HTTP client). Warm median latencies over six repeats were `8.95 ms` (`backtests_list`, `5,558 B`), `7.40 ms` (`backtest_equity`, `31,873 B`), `2.54 ms` (`analytics_report`, `10,011 B`), `4.48 ms` (`experiment_pareto`, `1,125 B`), `4.17 ms` (`walk_stability`, `3,070 B`), and `6.71 ms` (`model_verify`, `425 B`).

Verification passed 808 offline tests in 1m47s (770 baseline + 38 new Phase 8A.3 tests; 58 passed across architecture, API boundary, and end-to-end integration suites), verifying byte-for-byte preservation across warehouse, research, and model stores. Ruff lint and formatting (`307 files`), strict Mypy (`170 source files`), offline lock consistency (`41 packages`), whitespace checks, CLI version (`0.11.0`), and offline research-mode health-check passed. One existing Starlette `httpx`/`httpx2` deprecation warning appeared from `TestClient`. Frontend, external data acquisition, execution, PostgreSQL, Docker, and remote deployment remain outside this phase. [Contracts](DATA_CONTRACTS.md#phase-8a3-research-and-model-inspection-api-100)

## Phase 8A.4 — QuantEdge Local Read-Only Dashboard

Implemented the standalone React 19 + TypeScript (strict) + Vite + TanStack Query + Tailwind CSS v4 + Lightweight Charts v5 dashboard under `dashboard/` consuming all 42 `GET`-only API endpoints via OpenAPI-generated TypeScript contracts (`dashboard/openapi.json` → `dashboard/src/api/schema.d.ts`, `dashboard/package-lock.json` retained unstaged in the working tree).

- **Architecture & Safety:** Dark neutral quantitative terminal with compact mobile-collapsible sidebar, persistent read-only loopback banner, zero external CDN dependencies, zero trading/execution/mutation controls, and strict loopback Vite proxy (`127.0.0.1:5173` → `http://127.0.0.1:8000`, `changeOrigin: true`, stripping `Origin` header to preserve FastAPI's `loopback_only` middleware without CORS relaxation). Exact string-encoded `Decimal` formatting (`dashboard/src/lib/format.ts`) avoids IEEE-754 float math; `toChartNumber` is isolated strictly to chart coordinate plotting. ML artifact checksum verification stays strictly on-demand (`enabled: false`, `staleTime: Infinity`).
- **Views Implemented:** Overview (system gates, readiness & blocking reasons, latest backtests, active alerts), Data Explorer (datasets/provenance/governance, manifests, quarantine, explicit-submit bounded candlestick+volume chart, quality revisions/readiness/invalid/missing, reference calendar/actions/constituent coverage, ingestion plans/jobs/attempts), Backtesting & Analytics (run comparison, equity & drawdown charts, exact INR costs, benchmark comparison, fills ledger, execution/protection diagnostics, corrupt-report banner), Strategy Research (experiments, Pareto front SVG scatter + exact objective table, trials, walk-forward folds/stability/limitations), ML Models (metadata, holdout-withheld badge, non-executing verification), and Monitoring (health, freshness distinguishing `stale`/`unknown`/`rebuild_required`/`critical`, projection lag notice, active & historical alerts).
- **Frontend Verification:**
  - `npm --prefix dashboard run typecheck` (`tsc --noEmit`): clean (0 errors).
  - `npm --prefix dashboard run lint` (ESLint): 0 errors, 3 `react-refresh/only-export-components` warnings (`src/App.tsx`, `src/components/ui.tsx`).
  - `npm --prefix dashboard test` (Vitest): **16 / 16 passed** (`format.test.ts` 5, `client.test.ts` 5, `dashboard.test.tsx` 6) in `1.56s` (jsdom emits non-fatal `HTMLCanvasElement.prototype.getContext` stderr warnings on chart unmount).
  - `npm --prefix dashboard run build` (Vite `6.4.6`): built in `2.03s` — `index.html` `0.65 kB` (`0.38 kB` gz), `index.css` `22.61 kB` (`4.94 kB` gz), `query.js` `47.48 kB` (`14.76 kB` gz), `charts.js` `178.18 kB` (`57.61 kB` gz), `index.js` `328.77 kB` (`91.76 kB` gz); total `~577.69 kB` raw / `~169.45 kB` gzipped.
- **Live Loopback Proxy Smoke Test:** Verified real synthetic fixtures served via `127.0.0.1:8010` and proxied through Vite `127.0.0.1:5174` with `Origin: http://127.0.0.1:5174`: `200 OK` across HTML shell, system status (`v0.11.0`, `research`), monitoring (`stale`/`critical`, 2 active alerts, 3 history events), warehouse datasets (1), backtests (8), equity/trades/diagnostics, analytics reports (8), experiments (5) + Pareto, walk-forwards (1) + folds/stability, and models (1) + on-demand verification (`verified: true`); unconfigured optional stores (`reference`, `ingestion`) returned sanitized `503 {"error":"source_missing"}`. Temporary demo servers and `/tmp/qe_dashboard_smoke` were cleaned up.
- **Backend Offline Verification:** Full `uv run --offline --no-sync pytest -q` exited `0` (`808` collected dots / `100%` in `1m47s`, 1 existing `StarletteDeprecationWarning`); Ruff lint/format (`307 files`), strict Mypy (`170 source files`), `uv lock --check --offline` (`41 packages`), `git diff --check`, CLI `version` (`0.11.0`), and offline `health-check` passed.
- **Open Limitations:** Chrome remote debugging (`DevToolsActivePort`) was unavailable, so automated visual screenshots and desktop/mobile browser click-through remain pending manual inspection. Remote authentication, PostgreSQL, Docker, authorized vendor acquisition, and paper/live execution remain outside Phase 8A.4. Package version remains `v0.11.0`; staging index is empty. [Startup instructions](../README.md#local-read-only-dashboard-phase-8a4)

## Phase 8A.5A — API and Dashboard Audit Remediation

Remediated all Phase 8A.5 independent audit findings (`H1`–`H3`, `M1`–`M4`, `L1`–`L4`) offline without bumping versions, widening execution scope, or acquiring external data:

- **H1 & H2 (Proxy & Browser-Origin Security):** Added `dashboard/proxySecurity.ts` and pre-proxy Vite middleware (`cors: false`, `followRedirects: false`, dynamic listening port) rejecting invalid/foreign/`null` `Origin`, conflicting headers, non-loopback `Host`, and `Sec-Fetch-Site` outside `{"same-origin", "none"}` before proxying; validated `QUANTEDGE_API_URL` strictly to `http://` loopback targets (`127.0.0.1`, `[::1]`, `localhost`) without credentials, paths, queries, or fragments. Added matching `Sec-Fetch-Site` rejection inside FastAPI `loopback_only`. Live adversarial test confirmed `evil_origin`, `null_origin`, `cross_site_no_origin`, `same_site_other_port`, and `foreign_host` all returned `403` with zero backend hits.
- **H3 (Streaming Model Verification):** Replaced full-buffer `stream.read(limit + 1)` with fixed `64 KiB` chunked SHA-256 hashing (`_stream_sha256_bounded`) and chunked bounded metadata reads in `model_registry/reader.py`. Peak `tracemalloc` dropped from **`65,723.3 KiB` (`64.2 MiB`)** to **`692.5 KiB` (`0.68 MiB`)** (**94.9× reduction**) while preserving size limits, custody/symlink checks, and `artifact_deserialized=False`.
- **M1 (Equity Pagination):** Added column-pruned `read_equity_history_page()` in `portfolio/equity_history.py` + `BacktestRunReader.read_equity_page()`, raised equity offset cap to `1,000,000`, and exposed `has_more`, `truncated`, `file_sha256_verified`, `content_digest_verified`, and `integrity_check` (`full_file_and_content_sha256` on full single-page reads, `file_sha256_only` on partial slices). Deep pagination (`15,000` rows, `limit=500`): `offset=9500` improved `692.54 ms → 47.80 ms` (**14.5× faster**), `offset=10000` improved `728.16 ms → 48.63 ms` (`has_more=True`, `next=10500`), and `offset=14500` succeeded in `51.31 ms` (`has_more=False`) with exact cross-page running peak/drawdown preserved.
- **M2 (Bounded Admission Control & Caps):** Added shared non-blocking `HeavyOpLimiter` (`src/quantedge/api/admission.py`, `max_concurrent=2`, `finally` release, `503 server_busy`) guarding `/candles`, dataset/governance checks, `/readiness`, `/equity`, `/pareto`, `/stability`, and `/models/{id}/verification`. Added fail-closed caps `MAX_PARETO_TRIALS=500` and `MAX_WALK_FOLDS=200` (`422` when exceeded; never returning partial fronts/stability). Under 8 concurrent workers (`16` requests): `wall_ms` dropped `9,584.6 → 109.4 ms` (`2× 200`, `14× 503`), `/api/v1/system/status` returned `200`, RSS delta `+2.4 MiB`.
- **M3 (Corrupt Run Isolation):** Permitted `integrity_status: "corrupt"` with optional metadata in `BacktestRunListItem`, isolated corrupt runs per item in `list_runs()`, kept `/backtests/{corrupt_id}` failing closed (`503`), and disabled corrupt run selection in `BacktestingView.tsx`.
- **M4 (Dependency Security):** Upgraded dev-only `vitest` (`3.2.7 → 5.1.2`, removing `tinypool` and patching `@vitest/mocker`) and `jsdom` (`26.1.0 → 29.1.1`, patching `parse5`) cleanly with no `--force` or overrides. `npm --prefix dashboard audit --json`: **0 vulnerabilities** (`0` critical, `0` high, `0` moderate, `0` low across all `362` packages).
- **L1–L4 (Scope, UI Accuracy & OpenAPI):** Derived walk-forward `/folds` envelope `scope` from persisted record (`synthetic` vs `diagnostic`); showed `5+` for truncated active alerts on `OverviewView`; added bounded multi-page `useAnalyticsReportIndex(5)` + exact `formatExactPercent()` formatting on `Total Return`, `CAGR`, and `Max Drawdown` in `BacktestingView`; regenerated `dashboard/openapi.json` (trailing newline, **0-byte diff**) and `dashboard/src/api/schema.d.ts` (`0` diff lines).
- **Verification:** Frontend `typecheck` (`0` errors), ESLint (`0` errors, `0` warnings across `src`, `tests`, `vite.config.ts`, `proxySecurity.ts`), Vitest (**43 / 43 passed** in `1.60s`, zero stderr warnings), Vite build (`1.36s`, `579.67 kB` raw / `170.13 kB` gzipped), `npm audit` (`0` vulns). Backend Ruff lint/format (`309 files`), strict Mypy (`171 source files`), `uv lock --check --offline` (`41 packages`), `git diff --check`, CLI `version` (`0.11.0`), `health-check` (`status: ok`), focused remediation tests (`10/10`), and full offline `pytest` (**`818` collected dots / `100%`, exit `0` in `1m49s`**, 1 existing `StarletteDeprecationWarning`).
- **Remaining Limitations:** Chrome remote debugging (`DevToolsActivePort`) remains unavailable, so automated visual screenshots and desktop/mobile browser click-through are still pending manual verification. Package version remains `v0.11.0`; staging index is empty.

## v0.12.0 — Verified Local Research Dashboard (`Phase 8A.5B`)

Independent Phase 8A.5B re-audit returned **GO** scoped strictly to local, loopback-only, read-only research inspection across Phases 8A.1–8A.4 (all `H1`–`H3`, `M1`–`M4`, and `L1`–`L6` findings resolved; historical Phase 8A.5 NO-GO and Phase 8A.5A remediation records preserved above).

- **L5 & L6 Final Polish:** Added `truncate` + exact `title` tooltips on `MetricTile` and `MetricResultCell`, displayed `OverviewView` total return and maximum drawdown as exact percentages (`formatExactPercent`), added a local SVG favicon (`dashboard/public/favicon.svg`), and tightened exact loopback `Host`/`Origin` pairing in `dashboard/proxySecurity.ts` (`host_origin_mismatch` when `Origin !== http://<host>`).
- **Release Metadata & Startup:** Updated package metadata (`pyproject.toml`, `src/quantedge/__init__.py`, `dashboard/package.json`, `uv.lock`) to `0.12.0` (`phase-8a5b-verified-local-research-dashboard`) and documented `quantedge api-serve` optional store flags (`--alert-store`, `--experiment-registry`, `--model-registry`, `--config`) and `npm --prefix dashboard run dev` startup in [README.md](../README.md#local-read-only-dashboard-phase-8a4-v0120).
- **Approved Scope & Remaining Limitations:** Cleared for local loopback read-only research inspection (`127.0.0.1` / `localhost`). Remote deployment, authentication, PostgreSQL, Docker, authorized vendor data acquisition, operator mutation controls, paper trading, and live execution remain out of scope and blocked. Visual verification was performed via isolated headless Chrome `159.0.8154.113` screenshots (`DevToolsActivePort` was unavailable on the user's running desktop Chrome).
