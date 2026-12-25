# QuantEdge — Architecture Decision Records (ADRs)

All significant architectural, data, and safety choices are recorded here. Any proposal reversing an accepted ADR requires explicit owner review.

---

## ADR-001: Modular Monolith with Dependency Inversion over Microservices
- **Status:** Accepted (Phase 0)
- **Context:** QuantEdge spans data ingestion, research, backtesting, portfolio accounting, risk gating, execution, and future web APIs. A single engineer/owner must maintain, debug, and audit deterministic execution without distributed-systems overhead.
- **Decision:** Structure QuantEdge as a single Python package (`src/quantedge/`) organized into strictly bounded domain modules communicating via typed contracts and `Protocol` ports.
- **Alternatives Considered:**
  1. Multi-service microservices architecture (gRPC/Kafka from day one) — rejected due to operational overhead, serialization latency, and debugging complexity before strategy validation.
  2. Monolithic scripts/notebooks without module boundaries — rejected due to leakage risks and inability to share tested code between backtesting and live execution.
- **Consequences:** Low operational complexity, single-process deterministic replay, easy extraction of specific services (e.g., `api` or market feed worker) later if ever needed. Discipline is required to enforce import boundaries via linting/tests.

---

## ADR-002: Technology Stack — Polars, DuckDB, Apache Parquet, Pydantic, Python 3.12
- **Status:** Accepted (Phase 0)
- **Context:** Intraday 1-minute NSE data across 50–500 equities and future F&O chains requires fast vectorized columnar scans, low memory overhead, and strict schema validation.
- **Decision:** Use Python 3.12 with `uv`, Pydantic v2 for validated configs and contracts, Polars + NumPy for vectorized data processing, Apache Parquet for historical columnar storage, DuckDB for analytical SQL over Parquet, and Pandas only for third-party interoperability.
- **Alternatives Considered:**
  1. Pure Pandas + CSV — rejected due to slow multi-year 1-minute scans, higher memory usage, and weak schema enforcement.
  2. TimescaleDB/InfluxDB for historical bars from Phase 0 — rejected as premature infrastructure; Parquet + DuckDB provide zero-daemon local analytical speed. PostgreSQL is reserved for future operational/execution state.
- **Consequences:** Clean separation between analytical columnar workloads (Parquet/DuckDB/Polars) and future transactional operational state (PostgreSQL).

---

## ADR-003: Fixed-Precision `Decimal` Arithmetic for Monetary Accounting
- **Status:** Accepted (Phase 0)
- **Context:** Binary IEEE-754 `float` introduces rounding drift in cumulative cash, brokerage/tax accruals, STT, margin, and multi-leg fill accounting.
- **Decision:** Require `Decimal` (or scaled integer minor units in columnar storage) for all prices, cash balances, PnL, fees, taxes, and margins. Reserve `float` strictly for statistical indicators, ML features/probabilities, and option Greeks.
- **Alternatives Considered:**
  1. Using `float64` everywhere — rejected due to subtle reconciliation mismatches against broker ledger statements.
- **Consequences:** Slightly more verbose arithmetic in accounting modules, offset by exact broker reconciliation and zero cumulative rounding drift.

---

## ADR-004: Extensible Multi-Instrument & Derivatives Architecture from Inception
- **Status:** Accepted (Phase 0)
- **Context:** Initial research targets NSE cash equities (Nifty 50) and indices, but future phases require NSE futures and options (including multi-leg spreads, expired historical contracts, option chains, open interest, IV, Greeks, and margin tracking).
- **Decision:** Model `Instrument` with explicit `instrument_type` (`EQUITY`, `INDEX`, `FUTURE`, `OPTION`), `underlying_id`, `is_tradable`, time-versioned specifications (`lot_size`, `tick_size`, `expiry_date`, `strike_price`, `option_type`), and represent signals/intents uniformly as 1-to-N leg structures (`SignalLeg`, `OrderIntentLeg`).
- **Alternatives Considered:**
  1. Equity-only contracts now and refactoring later — rejected because equity-only assumptions leak into portfolio sizing, risk checks, and backtest fills, causing costly rewrites.
- **Consequences:** Slightly richer initial contract design in `DATA_CONTRACTS.md`, while keeping Phase 0/Phase 1 code minimal and free of speculative derivatives pricing engines.

---

## ADR-005: Fail-Closed Execution Mode & Disabled Live Trading in Phase 0
- **Status:** Accepted (Phase 0)
- **Context:** Automated trading systems carry real financial loss risk from misconfiguration, accidental live startup, or stale state.
- **Decision:** Default `execution_mode` to `research`. Reject `live` mode unconditionally in Phase 0 (`ExecutionConfig` raises a validation error). Future `live` activation will require explicit configuration flags, multi-phase gate completion, and pre-trade reconciliation.
- **Alternatives Considered:**
  1. Allowing `live` enum with runtime warnings — rejected because warnings can be ignored; safety must fail closed at startup.
- **Consequences:** Prevents accidental live execution during foundation and research phases.

---

## ADR-006: FYERS as Primary Candidate Provider (Unverified Assumptions Isolated)
- **Status:** Proposed / Pending Phase 1 Verification
- **Context:** FYERS is proposed as the primary market data provider and future execution broker for NSE. However, historical 1-minute depth, corporate action adjustments, expired F&O contract availability, point-in-time option chain support, and API rate limits have not been empirically verified.
- **Decision:** Isolate all FYERS-specific code behind provider-agnostic `ingestion` and `execution` ports (`DATA_CONTRACTS.md` `provider_symbols`), and treat FYERS historical capability as an explicit Phase 1 verification milestone before committing to it as sole data source.
- **Alternatives Considered:**
  1. Coupling core schemas directly to FYERS JSON payloads — rejected due to vendor lock-in and schema fragility.
- **Consequences:** Enables switching or supplementing with NSE bhavcopy/corporate-action feeds or secondary data vendors without altering `market_data`, `features`, or `strategies`.

---

## ADR-007: Zero-Extra-Dependency Phase 0 Core (`argparse` + `tomllib` + `pydantic-settings`)
- **Status:** Accepted (Phase 0)
- **Context:** Phase 0 scope requires minimal dependencies, validated configuration, environment loading, structured logging, and a minimal CLI (`version`, `health-check`).
- **Decision:** Use Python 3.12 stdlib `argparse`, `tomllib`, and `logging` alongside `pydantic` and `pydantic-settings`, deferring `polars`, `duckdb`, `typer`, `fastapi`, etc. to their respective implementation phases.
- **Alternatives Considered:**
  1. Installing the full research/ML/API stack in Phase 0 — rejected as unnecessary dependency bloat violating Phase 0 minimalism.
- **Consequences:** Fast, clean environment setup and fast CI checks while keeping `pyproject.toml` ready for incremental phase additions.

---

## ADR-008: Immutable Settings, Unified Configuration Loading & Independent Execution Gates
- **Status:** Accepted (Phase 0.1)
- **Context:** Independent review identified post-validation mutation risks on `AppSettings`, validator bypass paths (`model_copy(update=...)`, `model_construct()`), raw input leakage in Pydantic `ValidationError` formatting, and a manual dotenv parser duplicating `pydantic-settings`.
- **Decision:**
  1. Freeze `AppSettings` (`frozen=True`, `case_sensitive=False`, `env_ignore_empty=True`), block `model_construct()`, and override `model_copy()` to re-validate updated fields.
  2. Eliminate the custom dotenv parser and load `.env` + env vars + TOML defaults strictly through `pydantic-settings` (`settings_customise_sources` with `_TomlDictSettingsSource` and `_BootstrapConfigLocation`).
  3. Sanitize all validation and TOML parsing errors (`include_input=False`, no echoed raw values).
  4. Require future `execution` and `api` entry points to independently verify live-execution authorization rather than trusting configuration alone.
- **Alternatives Considered:**
  1. Writing a standalone custom config merger outside `pydantic-settings` — rejected due to divergent quoting/comment/case-sensitivity semantics.
- **Consequences:** Single source of truth for config parsing, zero post-validation mutation in normal code paths, and sanitized startup errors.

---

## ADR-009: Defense-in-Depth Recursive Log Sanitization
- **Status:** Accepted (Phase 0.1)
- **Context:** Top-level filter redaction missed nested dicts/lists, mapping-style log arguments, exception tracebacks, authorization headers, bearer tokens, and sensitive URL query parameters.
- **Decision:** Introduce `LogSanitizer` shared across `SecretRedactingFilter`, `JsonLogFormatter`, and `TextLogFormatter` to recursively sanitize nested containers (`dict`, `list`, `tuple`, `set`), `SecretStr`, custom object string representations, exception tracebacks, auth headers, bearer tokens, URL userinfo/query parameters, and raw/JSON-escaped/URL-encoded forms of configured secrets.
- **Alternatives Considered:**
  1. Relying only on `SecretStr` masking at the config layer — rejected because tracebacks, URLs, and nested diagnostic dicts can carry sensitive tokens.
- **Consequences:** Strong defense-in-depth across JSON and text logs while explicitly documenting that redaction cannot protect arbitrary unknown credentials (auth payloads must never be logged).

---

## ADR-010: Canonical Candle Provenance, Vectorized Validation & Phase 1A Storage Encoding
- **Status:** Accepted / Phase 1A Benchmark Pending (Phase 0.1)
- **Context:** Historical candles require unambiguous bar intervals, non-fabricated availability times, session-aligned aggregation, and high-throughput validation without per-row Python `Decimal`/Pydantic overhead.
- **Decision:**
  1. Require explicit `bar_open_time` and `bar_close_time` (`event_time == bar_close_time`), UTC-aware timestamps, distinct `ingestion_time` vs `processing_time`, `availability_source` (`OBSERVED | ESTIMATED_RULE | UNKNOWN`), `timestamp_provenance`, and NSE session-aware aggregation (`09:15–15:30 IST`).
  2. Separate exact `Decimal` financial accounting (orders, fills, cash, PnL) from vectorized `Polars`/`NumPy` batch analytics and schema-level bulk validation.
  3. Explicitly distinguish paise scaling (`100` units/INR) from four-decimal scaling (`10,000` units/INR) and defer exact Parquet column encoding (`int64 * 10_000` vs `Decimal(18, 4)`) to a Phase 1A precision/performance benchmark.
- **Alternatives Considered:**
  1. Constructing Pydantic + `Decimal` objects for every historical 1m bar — rejected due to severe memory/CPU overhead across multi-year Nifty 50/500 datasets.
- **Consequences:** Clean boundary between bulk analytical storage and exact accounting, with explicit Phase 1A benchmark gate before locking Parquet column types.

---

## ADR-011: Lightweight AST-Based Module Dependency Boundary Tests
- **Status:** Accepted (Phase 0.1)
- **Context:** Modular-monolith boundaries documented in `ARCHITECTURE.md` and `AGENTS.md` can silently erode over time without automated checks.
- **Decision:** Add a fast unit test (`tests/unit/test_architecture_boundaries.py`) using Python's stdlib `ast` module to statically verify forbidden cross-module imports across `src/quantedge/` (e.g., `core` independent of trading domains; `strategies`/`models` independent of `execution`; `research`/`backtesting` independent of live broker/execution adapters; `risk` independent of `strategies`/`models`).
- **Alternatives Considered:**
  1. Adding third-party architecture linter frameworks (`import-linter`) — rejected as unnecessary dependency weight in Phase 0.
- **Consequences:** Zero-dependency CI enforcement of architectural boundaries on every `pytest` run.

---

## ADR-012: Canonical Candle Price Encoding (`Int64 * 10_000` vs `Decimal(18, 4)`)
- **Status:** Approved in Principle (Phase 1A / Phase 1A.1)
- **Context:** Bulk historical OHLCV storage requires exact 4-decimal (`0.0001` INR) precision (distinct from `100`-unit paise scaling), DuckDB/Polars interoperability, and low memory pressure on an 8 GB RAM Apple Silicon M2 MacBook Air.
- **Decision:** Adopt `Int64` scaled by `10,000` (`PRICE_SCALE = 10_000`) as the canonical Parquet/Polars candle price encoding, paired with explicit `PriceInputUnit` (`RAW_INR` vs `SCALED_1E4`), isolated 50-digit `Decimal` context conversions, and `PricePrecisionError` / `PriceOverflowError` guards (never silent truncation), while keeping `Decimal` for monetary accounting (`Order`, `Fill`, `Position`, cash, PnL).
- **Empirical Evidence (`scripts/benchmark_price_encoding.py`, M2 `arm64`, 8 GB RAM, ZSTD Parquet, 3-run median, 1,000,000 synthetic rows):**
  - `int64_10000`: construct `0.0202s` (`0.00 MiB` Python heap, `594.08 MiB` RSS), write `0.0498s`, size `20,884,443` bytes (`19.92 MiB`), read `0.0133s`, filtered scan `0.0096s`, Polars group-by agg `0.0187s`, DuckDB agg `0.0140s`, exact round-trip `True`.
  - `decimal_18_4`: construct `0.0479s` (`152.59 MiB` Python heap, `883.12 MiB` RSS), write `0.0458s`, size `18,304,332` bytes (`17.46 MiB`), read `0.0189s`, filtered scan `0.0126s`, Polars group-by agg `0.0267s`, DuckDB agg `0.0169s`, exact round-trip `True`.
- **Alternatives Considered:**
  1. `Arrow/Parquet Decimal(18, 4)` — self-describing in SQL and ~12% smaller ZSTD-compressed on synthetic tick multiples, but doubles uncompressed in-memory price width (16 vs 8 bytes/price), increases construction latency/heap pressure, and runs ~30% slower in Polars aggregations.
- **Consequences:** Lower memory footprint and faster vectorized scans on 8 GB RAM; consumers running ad-hoc DuckDB SQL must divide by `10000.0` (encapsulated in `storage` query helpers/views).

---

## ADR-013: Phase 1A.1 Correctness, O(N) Bucketing, and Clean Storage Enforcement
- **Status:** Accepted (Phase 1A.1)
- **Context:** Independent Phase 1A review identified historical symbol-change gaps, mutable nested `provider_symbols`, `availability_time < bar_close_time` on incomplete aggregations, conflation of shortened session tails with missing-bar incomplete candles, incomplete duplicate/provenance signatures, naive query boundaries in storage, and intermediate bucket-join row multiplication.
- **Decision:**
  1. Add time-versioned `symbol` overrides on `InstrumentSpecification`, freeze `provider_symbols` via `MappingProxyType`, and validate registry schema versions.
  2. Replace the all-buckets date join in `aggregate_1m_candles` with direct `O(N)` session-relative microsecond bucket arithmetic and `Int128` volume sum overflow checks.
  3. Mark naturally shortened session-ending buckets containing all expected constituent bars as `is_complete=True` with `SHORTENED_SESSION_INTERVAL`; mark missing-bar/incomplete-constituent buckets as `is_complete=False` with `INCOMPLETE_BAR` and `UNKNOWN`/`None` availability; tag mixed-provider buckets as `"MIXED_SOURCES"` + `MIXED_DATA_SOURCE`.
  4. Require `report.is_clean` in `write_candles_parquet`, reject naive query datetimes, and group DuckDB summaries by `(instrument_id, timeframe, adjustment_status)`.
- **Consequences:** Eliminates `O(N * B)` memory blowup on 8 GB RAM, enforces zero look-ahead leakage on incomplete bars, and prevents quarantined or mixed-timeframe data corruption.

---

## ADR-014: Minimal Typed REST Client (`httpx`) over Official `fyers-apiv3` SDK
- **Status:** Accepted (Phase 1B.1)
- **Context:** Phase 1B.1 requires read-only historical candle retrieval and manual OAuth v3 token exchange for FYERS with strict `mypy` typing, Python 3.12 compatibility, injectable mocked HTTP transport, explicit timeouts, backoff/jitter, secret redaction, and zero trading endpoint exposure.
- **Decision:** Implement a minimal, read-only REST client (`FyersRestClient` + `FyersAuthService`) over an injectable `HttpTransport` `Protocol` backed by `httpx>=0.27,<1.0`, rather than depending on the `fyers-apiv3` SDK.
- **Alternatives Considered:**
  1. Official `fyers-apiv3` SDK — rejected because `FyersModel` bundles order-placement/execution methods (`place_order`, `exit_positions`), pulls extra transitive dependencies (`websocket-client`, `requests`), lacks strict PEP 561 typing, and obscures transport/retry/rate-limit injection.
- **Consequences:** Minimal dependency footprint (`httpx` only), physically zero order-placement surface area in `ingestion`, deterministic mocked unit/integration tests, and full control over `json.loads(..., parse_float=Decimal)` decimal parsing. Requires monitoring FYERS v3 endpoint changes (documented and isolated to `fyers_auth.py` and `fyers_client.py`).

---

## ADR-015: FYERS v3 Auth Security, Conservative Plan Rate Limits & Direct Decimal Parsing
- **Status:** Accepted (Phase 1B.1)
- **Context:** FYERS individual apps require daily interactive 2FA login (`06:30 IST` token expiry), strict `5/50/5,000` (Standard) or `10/500/500,000` (Prime) Data API quotas, and exact 4-decimal price fidelity.
- **Decision:**
  1. Implement only the documented manual browser `generate-authcode` + single-use `validate-authcode` flow (with CSRF `state` validation and `SHA-256(app_id:secret_key)`), storing tokens outside Git (`secrets/fyers_token.json`) with `0700` dir / `0600` file permissions and refusing overly permissive files. Never store passwords, PINs, TOTP seeds, or use deprecated refresh flows.
  2. Enforce conservative multi-window sliding limits (`4/s, 40/m, 4,000/d` Standard; `8/s, 400/m, 400,000/d` Prime) via `MultiWindowRateLimiter` with snapshot hooks for Phase 1C persistence.
  3. Parse FYERS JSON responses with `parse_float=Decimal` so exact prices encode to `Int64 * 10_000` without binary float drift, and mark FYERS timestamp convention (`BAR_OPEN_EPOCH_UTC`) and `RAW` adjustment status explicitly as unverified until Phase 1B.2 probe.
- **Consequences:** Safe daily token lifecycle, low risk of HTTP 429 throttling, zero secret leakage in logs/CLI, and clean switch from Standard to Prime via configuration only.

---

## ADR-016: Phase 1B.1 Pre-Auth Hardening (`AdjustmentStatus.UNVERIFIED`, Single-Use OAuth State, Hidden CLI Input, Range Symbol Resolution)
- **Status:** Accepted (Phase 1B.1 Patch)
- **Context:** Before executing live read-only FYERS authentication and probes (Phase 1B.2), review identified four correctness and security risks:
  1. Labeling unverified FYERS history as `AdjustmentStatus.RAW` risked downstream code treating potentially split-adjusted or unverified prices as guaranteed raw prices.
  2. Passing redirect URLs or `auth_code` via `--redirect-url` / `--code` CLI arguments exposed sensitive credentials to shell history and local process listings (`ps`).
  3. Generating OAuth `state` transiently without server/client persistence allowed replay, expired-state reuse, or caller-forged `expected_state`.
  4. Resolving provider symbols only at `request.end_time_utc.date()` could silently fetch wrong historical data when `[start_time_utc, end_time_utc]` crosses an exchange ticker/provider-symbol change.
- **Decision:**
  1. Add `AdjustmentStatus.UNVERIFIED = "UNVERIFIED"` as a minimal additive contract extension to `market_data.candles.AdjustmentStatus`, and emit `UNVERIFIED` from `FyersHistoricalDataProvider` until Phase 1B.2 verifies FYERS corporate-action behavior.
  2. Remove `--redirect-url` and `--code` CLI arguments from `quantedge fyers-exchange-auth`; read the full redirect URL interactively via `getpass.getpass(...)` so secrets never enter argv or shell history, and register extracted codes/URLs with log redaction before token exchange.
  3. Persist pending OAuth CSRF state adjacent to the token store (`0600` permissions) with a bounded TTL (`600s` default) and atomic single-use consumption in `FyersAuthService.extract_auth_code_from_redirect(...)`, rejecting missing, expired, mismatched, or replayed states.
  4. Extend `ProviderSymbolResolver` (`resolve_provider_symbol_for_range`) to inspect all specification windows overlapping `[start_date, end_date]` and reject requests whose range crosses a provider-symbol change or contains an unmapped gap.
- **Consequences:** Unverified data is quarantined semantically (`UNVERIFIED`), OAuth state is single-use and time-bounded, credentials stay out of argv/logs/tracebacks, and historical multi-year queries across corporate ticker renames fail loudly with actionable split guidance rather than returning wrong-symbol candles.

---

## ADR-017: Phase 1B.2 Empirical FYERS Timestamp Alignment & `HTTP 422 / code -50` Classification
- **Status:** Accepted (Phase 1B.2 Empirical Verification, `2026-12-09`)
- **Context:** Bounded live-read verification (24 HTTP attempts, Standard plan) revealed two real-data provider mismatches and two structural FYERS properties:
  1. FYERS `1D` candles use `00:00:00 UTC` (`05:30:00 IST`) epochs on the trading date; adding `+24h` placed daily bars at `05:30 IST .. next-day 05:30 IST`, causing `OUTSIDE_SESSION_BOUNDS` quarantines under `ExchangeCalendar`.
  2. FYERS rejects `1m` queries older than ~365 days (`2025-12-08` from `2026-12-09`) with `HTTP 422, code=-50`, which `FyersRestClient` previously classified as `ProviderResponseError` rather than `InvalidHistoryRequestError`.
  3. Recent Dec 2026 `1m` feeds include 10 post-close bars (`15:30–15:39 IST`, flat `volume=0` from `15:31–15:39`), while `1d` equity history is retroactively split/bonus-adjusted (`2024-10-28` Reliance `1:1`, `2025-08-26` HDFC Bank `1:1`) to 2-decimal precision (`0.01` INR).
- **Decision:**
  1. Map FYERS `1D` midnight-UTC dates in `FyersHistoricalDataProvider` to verified `ExchangeCalendar` session bounds when present (else default `09:15–15:30 IST` bounds) with explicit `timestamp_provenance` distinguishing calendar-verified vs default bounds.
  2. Classify `HTTP 422` / `code=-50` as `InvalidHistoryRequestError` in `FyersRestClient._classify_error` without retrying.
  3. Keep `AdjustmentStatus.UNVERIFIED` until cash-dividend policy is independently verified, and preserve raw `15:30–15:39` bars for explicit `ExchangeCalendar` quarantine (`OUTSIDE_SESSION_BOUNDS`) rather than silent deletion.
- **Consequences:** Daily FYERS bars validate cleanly against `ExchangeCalendar`, >365d intraday rejections raise actionable request errors without wasting retries, and Phase 1C regular-session filtering policies are explicitly grounded in observed market structure.

---

## ADR-018: Phase 1C.1 Historical Warehouse Architecture (Medallion Layers, SQLite Single-Writer Catalog, Bucketed Time Partitioning, Two-Phase Publication)
- **Status:** Accepted (Phase 1C.1)
- **Context:** Scaling to `4.7M` (Nifty 50, 1y), `47M` (Nifty 500, 1y), and `236M` (Nifty 500, 5y) one-minute candles on an 8 GB Apple Silicon M2 laptop and future Linux VPS requires bounded memory, catalog-pruned DuckDB queries, zero small-file explosion, crash-recoverable publication across SQLite + filesystem boundaries, and strict snapshot immutability.
- **Decision:**
  1. **Medallion Warehouse Layers (`storage.contracts`, `storage.warehouse`):** Separate `bronze/` (raw provider payloads, secret-free), `silver/` (canonical validated candles), `gold/` (derived research tables), `quarantine/` (rejected rows + `.reasons.json` + `recovery/`), and `staging/` (unpublished `.parquet.tmp`).
  2. **Deterministic Bucketed-Period Partitioning:** Partition intraday datasets by `(dataset_id, dataset_version, timeframe, adjustment_status, IST_YYYY_MM, blake2b(instrument_id) % 16)` and daily datasets by `IST_YYYY` x `1` bucket (sorted internally by `instrument_id, bar_open_time`, `row_group_size=100_000`, `ZSTD`). Index `file_instruments` in SQLite for O(1) exact file pruning per symbol.
  3. **SQLite (`sqlite3`) Single-Writer Catalog (`schema 1.0.0`):** Use stdlib `sqlite3` with `WAL`, `synchronous=FULL`, `foreign_keys=ON`, `BEGIN IMMEDIATE`, and POSIX `flock` (`catalog.sqlite.catalog.lock`), storing manifests/checksums/quarantine metadata only (zero candle rows).
  4. **Two-Phase Crash-Recoverable Publication:** Stage -> `fsync` + schema check + SHA-256 -> SQLite `STAGING` manifest -> `os.replace` -> SQLite `COMMITTED` manifest. Interrupted `STAGING` writes with verified published files promote cleanly; orphan/unpublished artifacts isolate non-destructively into `quarantine/recovery/`.
  5. **Strict Logical vs Version Identity:** Conflicting logical keys within the same `(dataset_id, dataset_version)` fail (`WarehouseConflictError`); provider revisions require a new `dataset_version`.
- **Alternatives Considered:**
  1. **Per-instrument monthly Parquet files (`500 * 60 = 30,000` tiny files):** Rejected due to filesystem inode/open overhead and degraded compression/metadata scan latency.
  2. **Monolithic single monthly Parquet files without instrument bucketing:** Rejected because single-symbol queries would scan all 500 equities unless every file is opened; 16 buckets cut per-query file scan volume ~16x while capping 5-year Nifty 500 at <=960 files (~5–6 MB each).
  3. **DuckDB/PostgreSQL as embedded warehouse engine from Phase 1C.1:** Rejected because DuckDB tables couple format/upgrades compared to open ZSTD Parquet + lightweight SQLite catalog, and PostgreSQL daemon complexity is unnecessary prior to Phase 8.
- **Benchmark Evidence (`scripts/benchmark_warehouse.py`, M2 `arm64`, `1,012,500` rows / 50 symbols / 54 days):**
  - End-to-end `write_silver_candles`: `3.4923s`, `42` files (`24.40 MiB` ZSTD, `594.79 KiB` avg, `6.73x` compression vs `164.27 MiB` in-memory Polars), pure SQLite catalog reg `0.1024s` (`180.0 KiB`), `tracemalloc` heap `12.77 MiB`, RSS `1091.34 MiB`.
  - Queries: single-instrument (`20,250` rows, `3` files) `0.0208s`; 10-instrument 1-month (`75,000` rows, `5` files) `0.0334s`; full SHA-256 `verify_integrity()` `0.0251s`.
- **Consequences:** Bounded memory on 8 GB RAM, crash-safe auditability, bit-for-bit versioned reproducibility, and clean handoff for Phase 1C.2 job/rate-limit orchestration. Requires single-writer discipline for concurrent local ingestion workers.

---

## ADR-019: Phase 1C.1 Hardening — Dataset Sealing (`BUILDING`/`SEALED`), Batch Atomicity & Per-Query Integrity
- **Status:** Accepted (Phase 1C.1 Audit & Hardening)
- **Context:** Audit of initial Phase 1C.1 code confirmed four correctness risks: (1) existing `dataset_version`s remained silently appendable without explicit `BUILDING` vs `SEALED` immutability; (2) multi-partition `write_silver_candles` committed one partition at a time, risking partial batch visibility on crash; (3) `query_candles` relied solely on `publication_state = 'COMMITTED'` without pre-read file/checksum verification; and (4) `datasets` did not lock `instrument_buckets`/`daily_buckets`, risking mixed bucket layouts on config change.
- **Decision:**
  1. Upgrade catalog schema to `1.1.0` adding `datasets.lifecycle_state` (`BUILDING` vs `SEALED`), `health_state` (`HEALTHY` vs `CORRUPTED`), `snapshot_digest`, `instrument_buckets`, `daily_buckets`, `inherits_parent_records = 0`, and `publication_batches`.
  2. Implement `seal_dataset()`, freezing a dataset with deterministic SHA-256 `snapshot_digest` over sorted manifest metadata and rejecting further writes; enforce `CandleQuery.require_sealed` + report `lifecycle_state` in `QueryResultMetadata`.
  3. Stage and move all partitions of a `write_silver_candles` call under one `batch_id`, then commit all manifests + `file_instruments` + batch in a single SQLite `BEGIN IMMEDIATE` transaction; recovery abandons incomplete mid-batch crashes holistically.
  4. Enforce per-query target verification (`IntegrityCheckMode.CHECKSUM` default checks only pruned files, avoiding full-warehouse re-hashing; `FAST_STAT` checks size/existence), refusing `CORRUPTED` or unrecovered `STAGING` datasets fail-closed.
  5. Record comparative large vs incremental benchmark (`1,012,500` rows): large `42` files (`24.40 MiB`, `4.1036s` publish+seal, `1197.56 MiB` RSS) vs 54 daily incremental writes `756` files (`30.49 MiB`, `10.4884s` publish+seal, `873.23 MiB` RSS) — motivating future Phase 1C.2+ child-version / pre-seal compaction.
- **Consequences:** True immutable research snapshots, all-or-nothing multi-partition visibility, immediate corruption detection without full-warehouse scans, and safe bucket-config evolution. Single-writer advisory `fcntl.flock` and SQLite WAL require local POSIX storage (unsafe across NFS).

---

## ADR-020: Separate Operational DB (`ingestion_ops.sqlite`), Persistent Cross-Process Quota & Bronze Lineage (Phase 1C.2)
- **Status:** Accepted (Phase 1C.2)
- **Context:** Resumable chunked historical ingestion requires atomic multi-process job claiming with leases, persistent retry scheduling, per-request HTTP rate-limit reservation surviving process crashes and clock rollbacks, secret-free Bronze payload archival, and crash-safe Silver reconciliation without coupling `storage` to provider modules or slowing down `catalog.sqlite` publication locks.
- **Decision:**
  1. **Dual-SQLite Boundary Separation (`ingestion_ops.sqlite` vs `catalog.sqlite`):** Persist ingestion plans, jobs, attempts, and rate-limit reservations/blocks/clock watermarks in a dedicated SQLite operational DB (`ingestion_ops.sqlite`, schema `1.0.0`) using `WAL` + `BEGIN IMMEDIATE` + `synchronous=FULL`, while evolving `catalog.sqlite` non-destructively (`1.1.0 -> 1.2.0`) only for provider-agnostic `bronze_artifacts` + `publication_batches.bronze_artifact_id` linkage.
  2. **Deterministic Reconciliation over Distributed 2PC:** Link jobs to warehouse commits via `ingest:<dataset>:<version>:<dedupe_key>`. On restart or lease recovery, `IngestionOrchestrator` reconciles against committed Silver batches before making outbound API calls, avoiding duplicate external requests and duplicate Silver records after `after_silver_commit` crashes.
  3. **Persistent Sliding-Window Quota with Rollback Protection:** `PersistentSQLiteRateLimiter` reserves slots atomically in SQLite before transport dispatch, keeps `RESERVED_INFLIGHT` and `AMBIGUOUS_NETWORK_ERROR` counted conservatively across crashes, and maintains a monotonic `clock_watermark` so backward wall-clock jumps never expire active rate-limit windows early.
  4. **Explicit Single-Budget Retry Ownership & Auth Blocking:** Configure HTTP clients with `max_retries=0` under persistent orchestration (or deduct `RequestProvenance.http_attempts` from `job.attempt_count`) so transport and orchestrator retries never multiply; pause expired/invalid sessions to `AUTH_BLOCKED` for manual 2FA refresh (`resume_auth_blocked_jobs`).
  5. **Revision-Preserving Secret-Free Bronze Archival & Governance Gates:** Key Bronze artifacts by `(request_key, payload_sha256)` so identical replays reuse verified files while provider revisions create distinct immutable artifacts; block real provider ingestion and archival until Phase 1C.3+ governance approval.
- **Alternatives Considered:**
  1. Storing job claims and 1-second HTTP rate-limit reservations inside `catalog.sqlite` — rejected due to write-lock contention with Parquet staging locks and unwanted provider/retry coupling inside `storage`.
  2. Adding Redis/Celery — rejected as unnecessary infrastructure complexity for single-host M2/VPS operation (`ADR-001`).
- **Consequences:** Zero contention between API quota accounting and Parquet I/O, deterministic cross-process claim and quota safety on local POSIX filesystems, clean offline CLI planning/recovery, and lossless audit lineage from Bronze JSON through Silver Parquet batches. Requires single-host POSIX disk semantics and assumes external third-party FYERS API calls are absent.

---

## ADR-021: Phase 1C.2 Audit Hardening — Quality-Preserving Recovery, Monotonic Lease Fencing, Pre-Dispatch Budgets & Structural Governance (Phase 1C.2 Audit)
- **Status:** Accepted (Phase 1C.2 Final Correctness Audit)
- **Context:** Final audit identified four hardening gaps: (1) post-Silver crash reconciliation unconditionally marked committed batches `COMPLETED` even when quarantined rows existed; (2) worker leases lacked a monotonic `lease_token` and active expiry check, risking stale worker mutation after reassignment under the same `worker_id`; (3) outbound `attempt_count` was incremented only at finalization and one-attempt HTTP policy (`client max_retries == 0`) was assumed rather than enforced; and (4) `provider_is_mocked=True` / `is_synthetic_or_mocked=True` defaulted fail-open without inspecting live `HttpxTransport` or clearly distinguishing canonical Decimal JSON from verbatim HTTP wire bytes.
- **Decision:**
  1. Attach `write_idempotency_key` to `QuarantineRecord` / `quarantine_events` + `CommittedBatchSummary.quarantine_record` and persist `checkpoint_pre_publish` prior to Silver writes so post-crash reconciliation preserves `PARTIAL_OR_QUALITY_BLOCKED`, counts, quarantine ID, provenance, and Bronze lineage accurately.
  2. Migrate `ingestion_ops.sqlite` non-destructively (`1.0.0 -> 1.1.0`) adding monotonic `lease_token`; require matching `worker_id`, active non-expired `lease_expires_at_utc`, and `expected_lease_token` on heartbeats, pre-publish checkpoints, and state transitions.
  3. Allocate outbound attempts durably before dispatch via `record_attempt_dispatched` (`DISPATCHED_INFLIGHT`) and enforce `max_retries == 0` at `IngestionOrchestrator.__init__` and `http_attempts <= 1` at runtime.
  4. Default `provider_is_mocked=False` and `is_synthetic_or_mocked=False`, fail closed on `ingestion_allow_real_provider_*` in `AppSettings` during Phase 1C.2, structurally reject `HttpxTransport` in `IngestionOrchestrator` even if `provider_is_mocked=True` is passed, enforce `payload_fidelity="CANONICAL_SANITIZED_DECIMAL_JSON"`, and reject raw `float` values inside Bronze `candles`.
- **Consequences:** Elimination of crash-recovery false-green completions, stale-worker split-brain overwrites, crash-loop budget bypasses, and mocked-flag governance spoofing while keeping `v0.3.0` offline and fail-closed.

---

## ADR-022: Separate Reference Data Repository (`reference_data.sqlite`) & Revisioned Conflict Policy (Phase 1C.3)
- **Status:** Accepted (Phase 1C.3)
- **Context:** Historical reference truths (exchange session calendars, corporate actions, historical index constituents, instrument lifecycle events, and external source licensing/governance policies) change slowly, cut across every `dataset_id`/`dataset_version`, require immutable revision histories, and must provide deterministic snapshot hashes for reproducible backtests without contending on `catalog.sqlite` Parquet publication locks or `ingestion_ops.sqlite` API quota leases.
- **Decision:** Introduce `src/quantedge/reference_data/` backed by a separate single-host SQLite WAL database (`reference_data.sqlite`, schema `1.0.0`), keyed by deterministic `(record_id, revision)` pairs with per-record SHA-256 checksums and idempotent `LocalFixtureBundle` batch tracking. Identical replays skip/no-op idempotently; differing content under the same `(id, revision)` raises `ReferenceConflictError`; revised external circulars append new revision integers while preserving full history; overlapping constituent intervals fail before commit; `create_snapshot()` emits deterministic SHA-256 `ReferenceSnapshot` identifiers (`is_authoritative_research_ready=False` whenever governance remains `UNVERIFIED` or synthetic fixtures exist).
- **Consequences:** Zero lock contention across warehouse writes and ingestion queues, complete provenance auditability, and reproducible research snapshot references without premature external DB dependencies.

---

## ADR-023: Exact Rational Split/Bonus Adjustments & Blocking Automatic Adjustment on `UNVERIFIED` Series (Phase 1C.3)
- **Status:** Accepted (Phase 1C.3)
- **Context:** FYERS Phase 1B.2 verified 1:1 bonus adjustment on two sampled equities (`RELIANCE`, `HDFCBANK`) rounded to `0.01` INR while cash-dividend behavior remained unverified (`AdjustmentStatus.UNVERIFIED`) and raw unadjusted historical prices remain unavailable. Automatic adjustment over unverified series risks silent double adjustment; binary `float` ratios introduce cumulative rounding drift.
- **Decision:** Keep `RAW_EXECUTION`, `SPLIT_BONUS_ADJUSTED_RESEARCH`, and `TOTAL_RETURN_RESEARCH` strictly separated; compute cumulative split/reverse-split/bonus factors using exact Python `fractions.Fraction` + bounded `Decimal` quantization; reject invented formulas on `RIGHTS`/`MERGER_DEMERGER`/`OTHER_UNSUPPORTED`; block auto-adjustment on `AdjustmentStatus.UNVERIFIED` unless explicitly overridden in diagnostics; and block double adjustment (`SPLIT_ADJUSTED` / `TOTAL_RETURN`).
- **Consequences:** Zero double-adjustment risk, exact arithmetic precision, explicit protection against unverified FYERS dividend assumptions, and point-in-time safety filtering via `availability_time_utc`.

---

## ADR-024: Pre-Publish Worker Lease Fencing Inside Catalog Single-Writer Lock (Phase 1C.3 Audit Boundary Fix)
- **Status:** Accepted (Phase 1C.3 Section 11 Audit)
- **Context:** Review of Phase 1C.2 identified a race window between `checkpoint_pre_publish()` (in `ingestion_ops.sqlite`) and `HistoricalWarehouse.write_silver_candles()` (in `catalog.sqlite`): if Worker 1's lease expired while staging Parquet files and Worker 2 reclaimed the job (`lease_token=2`), Worker 1 would discover staleness only later during `transition_job()`, *after* already moving files to `silver/` and committing a `publication_batches` row.
- **Decision:** Renew the active fenced lease cleanly immediately prior to `write_silver_candles()` (`renew_lease_for_publication`), pass a provider-agnostic `pre_publish_fence` callback invoked inside `catalog.writer_lock()` immediately before Phase B (`os.replace`) and Phase C (`commit_batch`) so stale/superseded leases fail closed (`InvalidJobTransitionError`) before touching committed Silver paths or manifests, and add a single-host advisory `fcntl.flock` lock around `IngestionOrchestrator` execution (`enforce_single_worker_lock=True`).
- **Consequences:** Eliminates stale-worker Silver publication races completely on local POSIX hosts without introducing distributed locks or breaking `storage`/`ingestion` module boundaries.

---

## ADR-025: Strict Gate on FYERS Unverified Daily Fallback & Non-Destructive Post-Close Classification (Phase 1C.3)
- **Status:** Accepted (Phase 1C.3)
- **Context:** Phase 1B.2 empirically established that FYERS `1m` payloads include `15:30–15:39 IST` post-close bars and `1d` epochs use midnight UTC; silent `SessionSchedule()` fallback when authoritative calendar coverage is absent masks unverified holidays or special sessions.
- **Decision:** Require verified `ExchangeCalendar` entries when normalizing FYERS `1d` bars (`allow_unverified_daily_fallback=False` default, raising `InvalidHistoryRequestError` on missing coverage and `ProviderResponseError` on verified closed dates, with opt-in diagnostic tagging `UNVERIFIED_CALENDAR_DATE`); preserve all `1m` post-close records verbatim while tagging `POST_CLOSE_SESSION` / `SPECIAL_SESSION_BAR` / `UNKNOWN_SESSION_BAR` and providing `filter_regular_session_candles()` for regular-session research subsets.
- **Consequences:** Zero silent assumptions over unverified weekdays or holidays while keeping empirical provider payloads auditable.

---

## ADR-026: Bounded-Memory DuckDB Reconciliation & Revisioned JSON Report Store (Phase 1C.4)
- **Status:** Accepted (Phase 1C.4)
- **Context:** Reconciling 1M+ historical candles against expected session schedules, quarantine outputs, job records, and reference snapshots on an 8 GB M2 Mac cannot load entire Parquet datasets into Python/Polars frames or duplicate raw rows into SQLite, and must avoid adding unnecessary 4th SQLite database infrastructure while keeping `catalog.sqlite` at `1.2.0`.
- **Decision:**
  1. Execute single-pass bounded DuckDB aggregate SQL (`SET memory_limit = '512MB'`) over catalog-verified Silver Parquet paths (`IntegrityCheckMode.FAST_STAT` or `CHECKSUM`) and quarantine Parquet paths grouped by `(instrument_id, ist_date)`, separating in-session quarantine shortfall from out-of-session `POST_CLOSE_SESSION` rows to prevent double-counting.
  2. Keep `catalog.sqlite` (`1.2.0`), `ingestion_ops.sqlite` (`1.1.0`), and `reference_data.sqlite` (`1.0.0`) unchanged cleanly (adding read-only `WarehouseCatalog.get_dataset_governance()`), and persist lightweight aggregated `DatasetReconciliationReport` artifacts as immutable SHA-256-verified revisions (`rev_NNNN_<report_id>.json` + `manifest_index.json`) under `warehouse_root/gold/quality_reports/<dataset_id>/<dataset_version>/` via atomic `.tmp -> fsync -> os.replace` under advisory `fcntl.flock`.
- **Benchmark Evidence (`scripts/benchmark_quality_reconciliation.py`, `arm64`, `997,574` rows across `52` symbols / `52` sessions):**
  - Bounded DuckDB reconciliation runtime `9.5547s`; peak Python heap (`tracemalloc`) during reconciliation `7.05 MiB`; persisted JSON report size `108.86 KiB` (OS `ru_maxrss` high-water mark `1233.81 MiB` reflects preceding 1M-row Polars construction/write in the same process).
- **Consequences:** Sub-10 MiB Python heap during multi-symbol million-row reconciliation, cryptographic tamper detection, reproducible report revisions linked to `dataset_snapshot_digest` + `reference_snapshot_id`, and zero unnecessary DB sprawl.

---

## ADR-027: Explicit Point-in-Time Revision Lookup & Temporary Suspension Splitting (Phase 1C.4 Audit Fixes)
- **Status:** Accepted (Phase 1C.4)
- **Context:** Pre-implementation audit confirmed two Phase 1C.3 gaps: (1) `CorporateActionLedger.query_actions` and `HistoricalConstituentRegistry.constituents_known_as_of` evaluated only `latest_records()` (`max(revision)`), discarding valid earlier revisions (`rev=1`) when a later correction (`rev=2`) had `availability_time_utc > known_as_of_utc`, while `compute_cumulative_price_factor` did not deduplicate multiple revisions per `action_id`; (2) `IngestionPlanner` unconditionally rejected any window crossing `TEMPORARILY_SUSPENDED` dates instead of splitting active segments around temporary halts.
- **Decision:** Add `records_known_as_of(known_as_of_utc)` on both ledgers plus `ExchangeCalendar.describe_date_as_of()` / `calendar_as_of()` selecting the highest eligible revision `<= cutoff_utc`; deduplicate by `action_id` inside `compute_cumulative_price_factor()`; and set `IngestionPlanner`'s default `SuspensionPolicy.EXCLUDE`, splitting contiguous trading windows around temporary suspensions into `SuspendedIntervalExclusion` metadata while failing loudly if the entire range is suspended or enters `PRE_LISTING`/`DELISTED`/`MERGED_TERMINATED`.
- **Consequences:** Strictly leak-free point-in-time historical queries under post-event revisions and complete retention of valid pre-/post-suspension market intervals.

---

## ADR-028: Phase 1C.4 Audit Hardening — Exact Interval Timestamp Matching, Composable Readiness & Frozen Job Evidence (Phase 1C.4 Audit)
- **Status:** Accepted (Phase 1C.4 Final Correctness Audit)
- **Context:** Final audit identified three hardening gaps: (1) `_scan_silver_aggregates` compared per-day aggregate counts rather than exact `(bar_open_time, bar_close_time)` interval alignment/uniqueness, letting equal-count misaligned, duplicate, or closed-day rows mask missing timestamps; (2) `readiness.py` referenced monolithic `GovernanceStatus.is_authoritative_research_ready` across distinct profiles rather than cleanly separating shared PIT integrity gates from mutually distinct adjustment-mode gates; and (3) persisted reports lacked frozen `IngestionJobEvidenceRecord` state and `readiness_policy_version`.
- **Decision:**
  1. Perform exact `(instrument_id, bar_open_us, bar_close_us)` DuckDB schedule matching (`epoch_us`) with `COUNT(DISTINCT open_us)` deduplication, expand discrepant `(instrument_id, ist_date)` buckets via `generate_series` to match exact unfilled quarantine timestamps and emit contiguous `[start_time_utc, end_time_utc)` missing islands (`_scan_discrepancy_intervals`), keeping peak Python heap bounded (`14.18 MiB` at `997,574` rows in `8.8048s`, catching `376` OOS rows including suspended-day contamination).
  2. Split `readiness.py` cleanly into `_evaluate_exploratory_gates`, `_evaluate_shared_reproducibility_gates`, `_evaluate_shared_pit_integrity_gates`, and purpose-specific adjustment gates (`READINESS_POLICY_VERSION = "1.1.0"`).
  3. Evolve `DatasetReconciliationReport` (`schema_version = "1.1.0"`) to freeze `readiness_policy_version`, `calendar_as_of_utc`, `lifecycle_as_of_utc`, `quarantine_evidence_ids`, `ingestion_evidence`, and `ingestion_evidence_sha256` inside both the artifact and deterministic `report_id`.
- **Consequences:** Elimination of count-masking coverage false greens, crisp non-contradictory research gates across all 5 purposes, and complete report immutability against later job-store changes.

---

## ADR-029: Immutable Lineage-Linked Compaction & Non-Transferable Readiness Verification (Phase 1C.5A)
- **Status:** Accepted (Phase 1C.5A)
- **Context:** Incremental day-by-day Silver ingestion into 16 hash buckets minimizes ingest RSS but produces hundreds of small Parquet files (e.g., `464` files over `54` days across `50` symbols), slowing DuckDB queries and SHA-256 verification. Mutating or replacing sealed manifests in place would destroy snapshot immutability and reproducibility (`ADR-018`), while blindly reusing an earlier version's `DatasetReconciliationReport` would decouple physical file checksums from readiness provenance.
- **Decision:**
  1. Compact only healthy `SEALED` Silver snapshots (verified end-to-end via SHA-256 before reading) into a **new** `destination_version` (`parent_version=source_version`, `inherits_parent_records=False`) using bounded-memory per-group batches (`CompactionPolicyConfig`) and existing two-phase staging/idempotency/recovery mechanics, carrying forward singleton partitions unchanged so every snapshot stays self-contained.
  2. Seal the destination version **only after** `verify_logical_equivalence()` confirms identical canonical schemas, zero duplicate logical keys, order-independent DuckDB per-instrument digests, and `multiset_diff_row_count == 0` under `EXCEPT ALL`, preserving `GovernanceStatus` & `reference_snapshot_id` verbatim while keeping physical `snapshot_digest` distinct and requiring a fresh `QualityReportStore` run on the compacted version.
- **Benchmark Evidence (`scripts/benchmark_compaction.py`, `macOS-26.1-arm64`, Python `3.12.14`, `1,012,500` synthetic rows):**
  - Files reduced `464 -> 48`; total ZSTD size reduced `13,257,347 B -> 9,757,360 B` (`-26.4%`); compaction + logical equivalence elapsed `11.068s`; Python `tracemalloc` peak `15.39 MiB` (process `ru_maxrss` `573.89 -> 897.14 MiB`); single-instrument query `0.0271s -> 0.0165s`; 10-instrument query `0.1313s -> 0.0586s`; per-version SHA-256 verification `0.0817s -> 0.0123s`; `multiset_diff_row_count = 0`.
- **Consequences:** Sealed historical reproducibility and source immutability remain untouched, interrupted compactions resume idempotently without duplicates, and multi-instrument query & checksum times improve significantly on an 8 GB M2 Mac.

---

## ADR-030: Granular FYERS Governance Checklist & Isolated Mocked Pilot Rehearsal Architecture (Phase 1C.5A)
- **Status:** Accepted (Phase 1C.5A)
- **Context:** Real historical market ingestion for the 20-trading-session FYERS Standard pilot (`RELIANCE`, `TCS`, `HDFCBANK`, `SBIN`, `INFY`, `NIFTY50`) remains gated behind pending written FYERS licensing clarifications and verified external calendar/reference imports. Meanwhile, treating `ingestion_allow_real_provider_archival` or `GovernanceStatus` as an undifferentiated boolean risks over-claiming raw price availability, post-subscription retention rights, cloud redistribution, dividend adjustments, or post-close (`15:30–15:39 IST`) semantics.
- **Decision:**
  1. Model all 8 licensing/data-semantic questions explicitly via `FyersGovernanceChecklistItem` (`ingestion/pilot.py`), defaulting `verified=False` and requiring `written_reference_id` + `verified_at_utc` before mapping strictly into `GovernanceStatus` and `SourceGovernanceRecord` (`map_fyers_checklist_to_governance()` in `quality/pilot_rehearsal.py` to honor module dependency inversion between `ingestion`, `storage`, and `quality`).
  2. Externalize non-secret pilot parameters (`configs/pilot_fyers_standard.toml`) and validate all operational & abort gates via `evaluate_pilot_preflight()`, while enabling deterministic end-to-end offline rehearsal (`rehearse_controlled_pilot` & `pilot-rehearse`) using mocked HTTP transport, synthetic 20-day calendars, and compacted+reconciled Silver outputs while real provider execution/archival and `LIVE` mode remain locked.
- **Consequences:** Zero accidental real API calls, explicit non-ambiguous auditability of each future written FYERS response, and verified end-to-end orchestration + compaction readiness prior to Phase 1C.5B execution.

---

## ADR-031: Streaming DuckDB Chronological Replay, Causal Clock & Lightweight `CandleObservation` DTOs (Phase 2A)
- **Status:** Accepted (Phase 2A)
- **Context:** Event-driven historical replay over 1M+ multi-instrument and multi-timeframe candles on an 8 GB M2 Mac cannot load entire Parquet datasets into memory, must prevent per-row Pydantic/Decimal instantiation overhead on hot paths while keeping `Decimal` precision at order-proposal/accounting boundaries (`ADR-012`), and must strictly eliminate close-to-open look-ahead and premature higher-timeframe visibility.
- **Decision:**
  1. Stream sealed, integrity-verified Silver Parquet files from DuckDB (`SET memory_limit = '512MB'`, `to_arrow_reader(batch_size=50_000)`) ordered chronologically by `effective_availability_time_utc`, timeframe hierarchy (`1m < 5m < 15m < 30m < 60m < 1d`), `bar_close_time`, `bar_open_time`, and `instrument_id`, grouping all simultaneous events across chunk splits into one `ObservationBatch`.
  2. Emit immutable `@dataclass(frozen=True, slots=True)` `CandleObservation` objects carrying `Int64 * 10_000` prices (`scaled_int64_to_decimal` on demand) into a bounded `collections.deque(maxlen=max_history_window)` `TimeBoundedStrategyContext`, while keeping Pydantic v2 `BaseModel(frozen=True, extra="forbid")` at boundary contracts (`BacktestConfig`, `TradingSignal`, `OrderIntent`, `ReproducibilityManifest`).
  3. Enforce monotonic `SimulationClock` ticks (`decision_time_utc >= effective_availability_time_utc >= bar_close_time > bar_open_time`), fail closed on `UNKNOWN` availability unless explicitly relaxed in non-authoritative runs, block `AUTHORITATIVE_BACKTEST` on synthetic datasets, and separate per-execution `run_id`/wall clocks from deterministic `result_fingerprint_sha256`.
- **Benchmark Evidence (`scripts/benchmark_backtest_replay.py`, `macOS-26.1-arm64`, Python `3.12.14`, `1,012,500` synthetic `1m` rows across `50` symbols × `54` days):**
  - Replay batch size `50,000`, `max_history_window=500`, `peak_history_buffer_items=25,000`; total runtime `142.21s` (`7,119.8` candles/s with `tracemalloc` active); `tracemalloc` peak `82.07 MiB`; process `ru_maxrss` `538.58 MiB -> 776.31 MiB`; identical deterministic `result_fingerprint_sha256` across distinct `run_id`s (`811201a460804949...`).
- **Consequences:** Bounded sub-1 GB process memory for 1M+ bar multi-symbol replay, strict compile-time/runtime isolation between `strategies`, `portfolio`, `risk`, and `execution`, and deterministic reproducibility ahead of Phase 2B portfolio accounting & NSE cost modeling.

---

## ADR-032: Separation of Strategy Signals (`TradingSignal`) from Portfolio Proposals (`OrderIntent`) Prior to Risk Gating (Phase 2A)
- **Status:** Accepted (Phase 2A)
- **Context:** Phase 2A builds replay and signal infrastructure without premature fill simulation, cash ledgers, or brokerage/STT formulas. Merging signal generation directly with order sizing or execution would violate `AGENTS.md` dependency inversion.
- **Decision:** Keep pure directional `TradingSignal` / `SignalLeg` contracts in `quantedge.strategies`, define pure `OrderIntent` / `OrderIntentLeg` boundary contracts (`execution_mode != RESEARCH`, `Decimal` notional/margin/max-slippage fields) cleanly in `quantedge.portfolio.contracts` without accounting logic, and add `"portfolio"` dependency rules to `test_architecture_boundaries.py`.
- **Consequences:** Phase 2B can implement `portfolio` sizing/accounting, `risk` gating, and `backtesting` fill simulation directly against locked contracts without altering `strategies` or `backtesting` replay loops.

---

## ADR-033: Phase 2A Correctness Audit Hardening — Authoritative Quality/Source Gates, Subsecond Ordering & Parameter-Search Scaling Strategy
- **Status:** Accepted (Phase 2A Final Correctness Audit)
- **Context:** Audit of Phase 2A revealed three hardening gaps plus parameter-search throughput considerations:
  1. `AUTHORITATIVE_BACKTEST` did not block `ALLOW_UNVERIFIED_CALENDAR`, `exclude_post_close=False`, `FAST_STAT` checksum skipping, missing/stale/unready `QualityReportStore` evidence, or dirty Git working trees, while `_resolve_git_revision()` could return a stale base commit SHA on an uncommitted tree.
  2. `TimeBoundedStrategyContext.get_history(..., limit=0)` sliced `[-0:]` (returning the entire deque instead of `()`), and `OrderIntent` checked `earliest_executable_time_utc >= event_time_utc` without enforcing `>= processing_time_utc` for subsecond availability delays (`09:16:00.250` -> `09:16:00.000`).
  3. Benchmark throughput (~`7,120` candles/s with `tracemalloc`, `142.21s` per `1,012,500`-row 50-symbol replay) makes brute-force multi-parameter grid sweeps over full event-driven DTO replay slow.
- **Decision:**
  1. Enforce `AUTHORITATIVE_BACKTEST` fail-closed gates both in `BacktestConfig` and independently inside `validate_replay_dataset_and_files()`, `iter_chronological_batches()`, `_resolve_quality_report_ref()`, and `run_backtest_replay()`: require `CHECKSUM`, verified calendar, `exclude_post_close=True`, `OBSERVED`/`ESTIMATED` availability (always blocking `UNKNOWN`), non-synthetic `GovernanceStatus` with verified licensing/calendar/constituents, matching `QualityReportStore` (`dataset_snapshot_digest`, `reference_snapshot_id`, and `REPRODUCIBLE_BACKTESTING.is_ready == True`), and clean committed Git state (`SourceIdentityRecord`).
  2. Fix `get_history(..., limit <= 0) -> ()`, enforce `earliest_executable_time_utc >= processing_time_utc >= event_time_utc` on `OrderIntent`, and document explicit boundary ordering `bar_open < bar_close <= availability_time <= decision_time <= earliest_executable_time <= future_fill_time`.
  3. Record **vectorized strategy screening** (`Polars`/`NumPy` batch scans in future Phase 3 `research`) strictly as a coarse candidate-generation filter; surviving candidates must **always** undergo full event-driven `Strategy -> Portfolio -> Risk -> Fill` backtesting rather than treating vectorized sweeps as a replacement.
- **Consequences:** Elimination of configuration/source-identity audit bypasses, exact subsecond fill protection, and realistic architectural separation between fast Phase 3 vectorized screening and exact Phase 2 event-driven simulation.

---

## ADR-034: Conservative Causal OHLC Order Simulation Inside `backtesting` Isolated from Live/Paper `execution` (Phase 2B)
- **Status:** Accepted (Phase 2B)
- **Context:** Simulating `MARKET`, `LIMIT`, `STOP_MARKET`, and `STOP_LIMIT` cash-equity orders on OHLCV bars requires handling partial fills, `DAY`/`IOC` time-in-force semantics, `Decimal` slippage, shared bar-volume participation caps, and intrabar sequence ambiguity (e.g., stop-loss vs target inside one bar, same-bar stop-limit trigger+limit, same-bar entry+exit round-trips, and opening gaps) without importing future live/paper OMS modules (`src/quantedge/execution/` is guarded against `backtesting` imports per `test_architecture_boundaries.py`) or guessing sub-bar tick order.
- **Decision:**
  1. Implement `OrderStateMachine`, `SlippageModel` (`Zero`/`FixedBps`/`TickBased` with `ROUND_CEILING`/`ROUND_FLOOR` tick alignment and `limit_price` clamping), `BarLiquidityAllocator`, and `OhlcExecutionSimulator` cleanly under `src/quantedge/backtesting/`, reusing `portfolio.contracts.OrderIntent` (`STOP_MARKET` + optional `stop_price`) while keeping cash/margin/tax/PnL ledgers separated for future phases.
  2. Enforce `STRICT_FULL_BAR_AFTER_ELIGIBILITY` (`bar_open_time_utc >= earliest_executable_time_utc`) so subsecond availability delays (e.g. `09:16:00.250`) block fills on the `09:16:00` bar, set `require_limit_cross=True` (`allow_limit_touch_fill=False`) by default, and expose explicit `AmbiguousIntrabarPolicy` modes defaulting to `CONSERVATIVE_ADVERSE_FIRST` (protective stops evaluate before opposing profit targets, intrabar stop-limit triggers defer fill evaluation to subsequent bars, and same-bar entry/exit round-trips are blocked adversarially) alongside `SKIP_AMBIGUOUS` and `OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC` sensitivity comparison modes.
  3. Block `ExecutionMode != BACKTEST`, unsupported multi-leg `ExecutionAtomicity`, `INDEX`/non-`EQUITY` instruments, suspended dates, invalid ticks/lots, and short selling (`SELL > held_qty`).
- **Consequences:** Preserves Phase 0–2A architectural boundaries, eliminates optimistic OHLC intrabar backtest illusions, keeps `Decimal` precision end-to-end across fills and slippage, and isolates live OMS implementation cleanly until Phase 6.

---

## ADR-035: Phase 2B Audit Hardening — Inventory Reservations, Protective Exit Coordination, Causal Fill Recognition & Replay Reproducibility
- **Status:** Accepted (Phase 2B Final Correctness and Integration Audit)
- **Context:** Auditing Phase 2B surfaced five critical operational risks: (1) independently admitted sell orders could exceed long holdings if unchecked across active orders or if protective stop+target pairs double-liquidated after partial fills; (2) fill recognition and strategy visibility needed explicit separation under delayed candle availability, retroactive `as_of_utc` submissions, and multi-timeframe batches (`1m` + `5m`); (3) repeated candle batches and slipped fill prices exceeding `[bar.low, bar.high]` required explicit fail-closed policies and counters; (4) `OhlcExecutionSimulator` was not yet wired into `run_backtest_replay()` and `result_fingerprint_sha256`; and (5) an empirical ~1M-candle Phase 2B benchmark was needed.
- **Decision:**
  1. **Inventory Reservations & Partial Exit Coordination:** Compute live standalone and group reservations directly from non-terminal `OrderStateMachine.order` states (automatically releasing on `cancel`/`expire` and consuming on `fill`), block uncoordinated sells exceeding unreserved holdings when `enforce_sell_inventory_reservation=True`, provide explicit `submit_protective_exit_pair()` strictly for single-instrument `EQUITY` stop+target `SELL` pairs (rejecting general OCO/multi-instrument pairs explicitly), cap fill quantities by live holdings, and auto-cancel exhausted exit remainders when holdings reach `0`.
  2. **Causal Timing, Multi-Timeframe Safety & Out-of-Range Prices:** Distinguish `created_at_utc` -> `earliest_executable_time_utc` (`>= accepted_at_utc`) -> `fill_time_utc` -> `recognized_at_utc` (`>= effective_availability_time_utc`) -> `visible_to_strategy_at_utc`; process only `execution_timeframe` bars monotonically per `(instrument_id, timeframe)` (`duplicate_bar_skips`); and handle modelled fills outside `[bar.low, bar.high]` explicitly via `OutOfRangeFillPricePolicy` (`ALLOW_AND_RECORD`, `CLAMP_TO_BAR_RANGE`, `REJECT_FILL`).
  3. **Replay Integration & Governance:** Integrate optional `execution_policy`, `OrderIntentProposer` (`FixedLotSyntheticIntentProposer` test bridge), `ExecutionReport`, `execution_policy_digest`, and `execution_fingerprint_sha256` directly into `run_backtest_replay()` and `result_fingerprint_sha256`, evaluating existing open orders before `strategy.on_market_observation()` at each tick and blocking optimistic diagnostic policies (`OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC`, `allow_limit_touch_fill`, `allow_post_close_execution`, unverified calendars, disabled sell reservations) in `AUTHORITATIVE_BACKTEST`.
- **Benchmark Evidence (`scripts/benchmark_phase2b_execution.py`, `macOS-26.1-arm64`, Python `3.12.14`, `1,012,500` synthetic `1m` rows × `50` symbols × `54` days):**
  - *Profiled Replay-Only:* `143.169s` (`7,072.1` candles/s, `82.01 MiB` Python heap).
  - *Profiled Replay + Execution (`66` orders, `48` fills / `10,400` shares, `26` EOD expiries, `8` liquidity-constrained partials):* `167.074s` (`6,060.2` candles/s, `83.43 MiB` heap).
  - *Unprofiled Replay + Execution:* **`11.147s`** (**`90,827.9` candles/s**), `846.91 MiB` peak process RSS, identical `execution_fingerprint_sha256` (`213316d580dfed19...`) and `result_fingerprint_sha256` (`3b7f9b42201f138f...`).
- **Consequences:** Bounded memory (<1 GB RSS) at >90k candles/s unprofiled throughput on M2 Apple Silicon, zero inventory double-liquidation or delayed-fill leakage, and complete Phase 2B auditability ahead of Phase 2C cash/PnL accounting.

---

## ADR-036: Single-Authority Decimal Portfolio Accounting, Atomic Fill Commits & Modular Cost Engine (Phase 2C)
- **Status:** Accepted (Phase 2C)
- **Context:** Integrating cash balances, pre-trade buy cash reservations, T+N unsettled delivery proceeds, long-only weighted-average cost basis, pro-rata acquisition fee allocation, effective-dated Indian equity transaction charges, MTM snapshots, and read-only strategy equity context into `run_backtest_replay()` risks creating dual position/inventory truth, float rounding drift, partial state corruption on overrun rejections, slippage double-counting, unverified corporate-action distortions, or hidden `STRATEGY -> PORTFOLIO` dependency leaks.
- **Decision:**
  1. **Single Authority & Module Boundaries:** Isolate `CashLedger`, `PositionLedger` (weighted-average internal P&L + preserved immutable `AcquisitionLot`s for future FIFO/tax), effective-dated `TransactionCostEngine`, and `PortfolioAccountant` cleanly inside `quantedge.portfolio` depending strictly on `core` and `market_data`; define read-only `PortfolioView` inside `strategies.contracts` (`core`+`market_data` only); and have `OhlcExecutionSimulator(accountant=...)` delegate live holdings and sell reservations directly to `PortfolioAccountant` rather than maintaining divergent position dictionaries.
  2. **INR Fixed-Precision Atomic Fills & Non-Double-Counted Slippage:** Quantize all monetary amounts via INR paise (`Decimal("0.01")`, `ROUND_HALF_UP`), capture adverse slippage solely inside `execution_price` + informational `slippage_attribution_inr` (never deducting slippage a second time from cash), reserve estimated purchase consideration + slippage/fee cushions before buy admission, enforce non-negative available cash and `CashOverrunFillPolicy` (`REJECT_FILL` vs `REDUCE_QUANTITY_TO_AVAILABLE`), and execute fill accounting via snapshot/restore atomic boundaries covering `TransactionCostEngine`, `CashLedger`, `PositionLedger`, and `BarLiquidityAllocator` together.
  3. **Explicit Causality, Cost & Corporate-Action Gates:** Order every simulation tick through the 8-step Section 11 pipeline so `StrategyContext.portfolio_snapshot` exposes strictly `as_of_utc <= current_time_utc` state updated after fills/MTM; enforce `FeeSourceStatus.VERIFIED`, `AdjustmentStatus.RAW`, and `T_PLUS_1_RESTRICTED`/`PARTIAL_IMMEDIATE_80PCT` inside `AUTHORITATIVE_BACKTEST`; tag synthetic NSE fee presets explicitly as `SYNTHETIC_TEST`; block open-position cross-`ex_date` runs on unsupported corporate actions (`UnsupportedCorporateActionError`); and fold `AccountingPolicy`/`PositionSizingPolicy`/`EffectiveFeeSchedule` + `AccountingReport` into `result_fingerprint_sha256` with bounded `deque` snapshot streaming.
- **Benchmark Evidence (`scripts/benchmark_phase2b_vs_phase2c.py`, `macOS-26.1-arm64`, Python `3.12.14`, `1,012,500` `1m` rows × `50` symbols × `54` days, `993` signals, `986` orders, `973` fills):**
  - *Profiled Replay + Execution Baseline:* `180.589s` (`5,606.6` candles/s, `91.16 MiB` Python heap).
  - *Profiled Replay + Execution + Portfolio Accounting:* `206.238s` (`4,909.4` candles/s, `105.2 MiB` heap; `20,252` MTM snapshots, `2,991` cash entries, `1,470` position entries, `974` reconciliation checks).
  - *Unprofiled Replay + Execution + Portfolio Accounting:* **`15.975s`** (**`63,379.4` candles/s**), `709.97 MiB` peak process RSS, identical `accounting_fingerprint_sha256` (`2a71ad1f04e6e306...`) and `result_fingerprint_sha256` (`4b17888c9d707d32...`).
- **Consequences:** Zero double truth, exact paisa reconciliation across 1M+ bars in ~16s unprofiled on M2 Apple Silicon, complete isolation between simplified research settlement/intraday EOD mechanics and live broker settlement, and a clean handoff to Phase 2D analytics (`Sharpe`/`Sortino`/`CAGR`/drawdowns) and Phase 5 independent `risk` gating.

## ADR-037 — Phase 2C accounting audit

A fill commits its order transition, fill identifier, liquidity consumption, cash and inventory movements, transaction charges and order audit events together. An ordinary affordability or inventory rejection can leave the order open. Unexpected failures roll back the fill and terminate the replay. Restart a failed replay from the original inputs.

Settlement evidence includes policy dates, a source document and an independently verified clearing calendar. Delivery proceeds mature by tranche. Synthetic exploratory runs without a clearing calendar count one step per observed trading-day advance. The 80% immediate mode and T+1 restrictions are explicit assumptions for the chosen window.

Intraday liquidation submits an ordinary sell after the configured pre-close cutoff. It must fill on an eligible subsequent bar with sufficient liquidity. Outstanding intraday inventory fails the run at session end regardless of the portfolio default. Overnight conversion and historical fee recomputation remain unsupported.

Persisted accounting runs write a complete, ordered Parquet history alongside the JSON report. The bounded JSON preview supports inspection. Consumers needing every observation must call replay with `persist_run=True` and exhaust `BacktestRunStore.load_equity_history` to verify the logical checksum. Pre-audit runs without a complete artifact require a replay for analytics. Accounting fingerprints incorporate supplied clearing-calendar and corporate-action evidence. Existing saved fingerprints retain their original meaning.

## ADR-038 — Offline analytics over verified accounting artifacts

Performance evaluation reads an immutable completed replay and exhausts its checksum-verified equity stream. The saved position fill deltas and session bounds are optional additive evidence. This preserves weighted-average accounting, historical eligibility and the behavior of existing callers. Recovering trades from order counts or imputing session closes would distort win rates and volatility. Existing reports expose unavailable metrics when this evidence is missing. Analytics has no broker dependency and the event loop does not import analytics. Source replay and report artifacts use separate storage paths.

### ADR-039 — Bind offline analytics to replay evidence

A versioned replay evidence digest covers attribution records and their source result. Replay and analytics share the historical logical digest formulas, which preserves persistence-independent result identity. Analytics verifies producer inputs when available and labels legacy integrity explicitly. Digests detect inconsistent artifacts and require a trusted copy for authentication. The analytics implementation identity covers package source, project metadata, the dependency lock when present, and active metric and Parquet dependencies. Credentials and generated artifacts fall outside this source scope.

A replay batch can contain observations from several sessions at one effective availability time. Execution processes trading dates in ascending order and retains the existing instrument order within each date. Once the simulator rolls forward, older bars receive no execution opportunity. Accounting retains its existing cross-date fill-recognition guard.

### ADR-040 — Scoped FYERS evidence and separate research and execution prices

Use the owner-supplied written response as evidence for specific permissions and provider semantics. Keep operational readiness on the existing independent gates. Preserve previous snapshot and candle labels. Use source-specific adjusted OHLCV for eligible exploratory research and reject it in simulated fills, accounting and transaction-cost calculations.

A corporate action applied retrospectively can alter values before its announcement or effective date. Absolute price, historical volume, liquidity, turnover, position sizing and threshold features are particularly exposed to future information. Exact methodology and revision behavior require further evidence. A future dual-price design can align versioned research observations with independently sourced raw executable prices using point-in-time symbol and corporate-action evidence. Approval of that design and its raw-price source is separate from the current clarification.

CAS classification requires dated session evidence and instrument eligibility. Preserve unresolved bars through quarantine and retain the existing continuous-session calendar for regular research.

### ADR-041 — One causal kernel for historical features and replay

Use one incremental kernel for historical batch iteration and replay so gaps, late observations, adjusted data and availability have the same semantics on both paths. Keep one fixed-capacity window per instrument, timeframe and unique lookback. Sum scaled prices exactly and use Float64 for analytics outputs. Use the existing calendar revision lookup before feature-enabled replay's session filter and again for feature bucket validation. Publish immutable current-decision results via a feature-aware extension to the existing strategy context. Persist the feature manifest with replay, and leave feature-table materialization to offline research callers.

### ADR-042 — Shared indicator state within Phase 3A streams

Keep the same causal stream validation and reset boundary for both historical and incremental features. Within each stream, equal-width price indicators share integer sums and squared sums, EMA periods share recursive state, and MACD signal and histogram share the signal smoother. Return volatility uses a bounded sample window and a centered two-pass calculation. Range indicators validate OHLC independently so a bad high or low cannot contaminate their prior-close chain or suppress a separately valid close-only result.

### ADR-043 — Align feature dependencies by close and effective availability

Require completed intervals, an actual availability cutoff, bounded history and explicit freshness for backward alignment. Stage equal closes in the same decision before joining. Benchmark returns require exact matching interval endpoints and reset the paired rolling window if an interval is missing. Prior-session carry requires explicit dependency policy.

Use observed calendar segments for session progress and VWAP prefix completeness. Compare same-slot volumes only against eligible prior regular-session buckets. Require an eligible prior tail and explicit as-of action clearance on raw prices for opening gaps. Provider-adjusted OHLCV remains subject to ADR-040.

### ADR-044 — Classify regimes inside the existing causal feature pipeline

Use explicit registration of native EMA, ADX and volatility outputs, and share the existing ATR smoother for normalized ATR. The classifier reads feature results and continuity decisions, which keeps recursive indicators, time validation and session policy in one place. Reuse backward alignment's freshness cutoff. Synchronized native reads preserve one sample per source candle and keep instrument and benchmark states distinct. Repeatedly applying an as-of label to a faster clock would distort confirmation counts and the historical reference, so the decision view publishes unknown when the native source supplies no reading.

Version thresholds and bind them to the existing feature manifest. Keep evidence quality separate from inferred labels and keep trend direction, strength and volatility independent. Maintain a bounded trailing reference with quantiles evaluated before insertion. Confirmation and hysteresis affect the research view only. This preserves existing feature-only replay, provenance and operational boundaries.

### ADR-045 — Baseline strategies emit signals and replay manages fill-aware protection

Use registered native features and the observed exchange calendar for intraday strategy decisions. Keep entries, stops and targets in the existing replay, sizing and accounting path. Entry IOC semantics give one eligible bar opportunity and release any unfilled remainder. Admit protection only for recognized lots and apply the ordinary eligibility clock. The entry candle is therefore exposed until recognition and subsequent execution eligibility. Reject a run if valid protection cannot be installed or outstanding intraday inventory cannot be liquidated by the close.

Use the simulator's inventory-capped stop/limit coordination for mean reversion. Respect its configured adverse-first or ambiguity-skip policy. Reconcile partial exits and cancel stale protection before replacing it. Once a stop triggers, remove the competing target before the next decision's execution opportunity. A strategy-driven, timed or session exit replaces protection with a single market sell. These are sequenced replay operations and provide no guarantee of exchange-native atomic OCO. A gapped or untradeable bar may change the fill price or prevent any fill.

Sizing uses the existing stop-risk budget with an optional absolute per-share distance. Preserve fee and cash admission, dated instrument rules, inventory, and accounting reconciliation. Count other working entries against the planned gross cap. Use only exploratory raw-price replay for these plugins. Production risk approval and broker-specific execution remain outside this phase.

### ADR-046 — Daily delivery decisions with persistent synthetic protection

Bind daily crossover and ranking signals to observed session endpoints and existing features. Require full fixed-universe coverage for ranking, even when that means skipping a scheduled rebalance. Sort tied scores by instrument ID. Do not reconstruct earlier relative returns after a delayed benchmark arrives. This keeps both the cohort and the strategy's notion of the universe causal.

Use the existing cash, fee, inventory and settlement ledgers. IOC entries create protection only for recognized inventory, leaving the entry-candle exposure in ADR-045 explicit. Delivery SELL protection uses a scoped simulator GTC order with ordinary full-bar eligibility. Recreating DAY stops from the first observed bar of the following session would miss or retroactively model that session's opening gap. A GTC stop remains eligible as it was before the overnight gap, and its triggered remainder stays marketable after a partial fill. Tighten only after the supporting daily observation is known. Retain existing intraday behavior and decline unsupported carry across dated lot/tick changes. At replay end cancel remaining orders and retain deliverable holdings at observed closing marks.

Treat buy-and-hold and zero-interest cash as independent comparable runs. Equal cash budgets express intended basket weights before fees and execution, and unsettled delivery proceeds cannot be recycled before release. Require explicit corporate-action and settlement coverage for trading and reject unsupported actions instead of adjusting the holdings or historical returns synthetically.

### ADR-047 — Measure unprotected exposure without reconstructing candle paths

Audit all five active managed strategies at the simulator boundary. Use recognized fills for position quantities, existing full-bar eligibility for stop coverage, and an observed candle close or a fully exposed subsequent interval for confirmed breach evidence. Treat an entry candle's low as unordered. Count exposure and excursions without inventing immediate protection or retroactive orders. Retain a fixed recent interval sample and aggregate statistics. Bespoke authoritative promotion of these strategies remains blocked.

Execute evidenced opening exits before simulated intrabar exits, retaining the configured ambiguity policy when their timing is unresolved. A triggered managed stop stays marketable after partial execution and supersedes its competing target. Release working intraday IOC reservations when replay terminates before an eligible bar.

Freeze the reference-selected investment universe at the replay-start as-of cutoff. Require complete matching membership and coverage from the linked repository snapshot for authoritative replay. The selection digest identifies the exact as-of records, while the archival snapshot identity identifies the reference release. Future revisions cannot rewrite membership selected at the earlier cutoff. Dynamic constituent reconstitution remains outside the fixed-universe contract.

### ADR-048 — Stage News and Event Intelligence behind licensing and causal evidence

Plan Phase 4A quantitative modeling, 4B authorized acquisition, 4C sentiment and event features, and 4D combined-model ablations. Use licensed news and official filings or announcements through governed source contracts. Preserve dated links between events, securities, sectors and macro entities. Keep revision evidence, deduplication and point-in-time availability explicit.

Evaluate FinBERT and LLM-based extraction against simpler candidates under the same provenance and chronological controls. Store separate feature axes and configurable decay. Missing coverage and neutral observed sentiment carry separate statuses. Evaluate incremental benefit through comparable quantitative-only and sentiment-enhanced variants. Independent risk retains authority over event-driven exposure restrictions. The licensing and historical-availability investigation belongs alongside real-market and reference acquisition planning.

### ADR-049 — Sequential, pinned research experiments

Keep search orchestration offline and reuse replay and analytics as the authorities for execution, cost and market-data governance. Pin comparable inputs and create a strategy via the supplied validated config for each replay. Keep SQLite limited to experiment and trial metadata, attempts and artifact references. Use a local kernel lock and transactional claims to recover interruption without allowing overlapping workers. A changed source or evidence set requires a new experiment.

Drawdown comparisons use positive magnitude. Hard constraints reject missing or invalid metrics. Pareto dominance requires at least one strictly better objective and no worse objective among the configured directions. Retain ties and sort each non-dominated front by trial ID. This phase verifies infrastructure on synthetic fixtures. Holdout orchestration, real-data acquisition and substantive parameter optimization remain separate work.

#### Phase 3E.1 verification follow-up

The synthetic CLI uses the existing registry, replay and analytics APIs. It accepts pinned EMA experiment bundles and sealed synthetic inputs with explicit bounds. Resume reuses a replay once its run ID is durable. The budgeted search uses bounded lookahead to distinguish known exhaustion from an unknown constrained tail. Existing identities and result verification rules continue to apply. Automatic orphan discovery and uniform random subset sampling are mandatory review items before large-scale real-data optimization.

The FYERS follow-up remains scoped to the written use and plan. Prime history retention cannot satisfy an aggregate archival gate. Keep direct cross-broker use denied and derived-model use unresolved. Treat new downloads as potentially revised snapshots and preserve earlier snapshots and manifests.

### ADR-050 — Independent chronological folds and frozen selections

Use the existing replay, accounting, analytics and trial registry for every fold. Freeze calendar evidence as known before the horizon and derive training and testing windows in trading sessions. Score only candidates whose training replay has complete causal session-close evidence. Use ordered objectives on the Pareto front, then canonical searched parameters for ties. Persist that decision before test execution and keep test metrics separate.

Reset cash, strategy and portfolio state for each training candidate and each test. Preserve observed terminal marks and order state and let replay perform its normal cancellation and expiry. The next fold inherits neither holdings nor orders. Aggregate a complete contiguous test sequence by chaining independently capital-normalized equity paths. Withhold the combined path when a fold fails or coverage is discontinuous. Defer eventful corporate-action datasets, benchmark inputs, authoritative evaluation and additional CLI strategy bundles beyond the synthetic checkpoint.

### ADR-051 — Session-close observations and physically separate labels

Sample daily decision rows at pinned exchange session closes. Reuse the existing causal feature engine and its benchmark alignment. Use the latest eligible reading by nominal close, subject to availability, age and session rules. Keep missing values as explicit nulls or exclude the observation. The feature artifact and its identity columns do not contain targets.

Label with the observed decision close as a theoretical reference. Read forward daily candles by expected trading-session slots. Resolve gap-through barriers at the next observed open and preserve ambiguous same-candle touches as exclusions. Wait only for the configured number of additional sessions for delayed candle evidence. Truncate the evidence available to each partition at that partition's close and redact outcomes that cannot be resolved within it. Development readers open only the selected artifact, and holdout data have no development reader. This is local workflow isolation. Raw filesystem access is governed separately.

### ADR-052 — Bounded offline candidate training

Use scikit-learn pipelines for dummy, regularized linear and histogram-boosted baselines. Use one native math thread, explicit seeds and bounded transformed dimensions. Fix candidate budgets ahead of training. Select the best reliable validation metric with lexical candidate-name tie-breaking. Freeze the winning pipeline before reading test rows. Disable histogram internal early stopping and avoid refitting on training plus validation. Keep pickle verification byte-only and reserve model loading for a separate reviewed contract.

### ADR-053 — Owner-attested local model loading

Keep the existing Phase 4A.1B pickle compatibility for bounded synthetic research. The operator must place their own local training output in the registry's fixed training directory and attest its model hash and origin before registration. The registry verifies the training manifests, dataset and partition provenance, exact package versions, recorded runtime and canonical SHA-256 paths. Owner-write restrictions and no-follow reads prohibit staged symlinks and shared writable artifacts. Prediction rechecks the pinned bytes and eligible lifecycle state. The restricted loader allows reviewed globals and only the expected estimator class. The loaded pipeline is checked against the registered preprocessing evidence.

The allowlist is defense in depth. Pickle remains capable of executing code through allowed reducers. Checksums establish consistency with the operator's pinned bytes. They do not authenticate authorship. Trust the operator, same-user filesystem and Python environment, the training process, and the out-of-band checksum. Never attest downloaded, shared, transformed or unknown pickles. CLI paths select registry identities, and there is no raw-file pickle loader. Historical artifacts carry no authenticated training-machine or creation-time attestation. Creation can be recorded explicitly, and the operator must confirm legacy environment compatibility. A non-executable interchange format remains open.

### ADR-054 — Authorize and inspect samples separately from ingestion

Use explicit provider evidence and local sample mappings to normalize diagnostic observations in memory. Calendar and corporate-action contracts resolve evidence where documented and preserve uncertainty elsewhere. Keep diagnostics external to dataset seals and use the existing publication gates for any future pilot. A provider's coverage claim or the agreement of two samples cannot grant a usage permission or certify an execution price.

### ADR-055 — Acquisition-first research priorities

Use the controlled sample and candle pilot to establish data readiness before substantive real-market research. Keep provider selection open, pursue stable post-cost expectancy under independent risk controls, and protect the final holdout. The agreed screens and provisional risk settings live in [Research Methodology](RESEARCH_METHODOLOGY.md) and [Risk Policy](RISK_POLICY.md).

### ADR-056 — Snapshot-based admission and independent execution checks

Reuse portfolio intent, fee estimates, available cash and eligible inventory. Keep inference of position direction independent of strategy and ML. For the initial single-leg scope, a sell is risk-reducing only to the extent it can be backed by existing free long inventory. Reuse the existing simulator for mutation and its own safety conditions. Record decision fingerprints for audit and evaluate fresh evidence at the opt-in entry point. Later integration must account for stale state, concurrent submissions, partial fills, protective-order lifecycle and fills that change cash and inventory after the decision.

### ADR-057 — Independent sizing from decision-scoped ledger evidence

Phase 5A.2 applies versioned equity-fraction limits to a requested buy quantity. It recomputes decision-time exposure from held shares, fresh marks and unfilled buy remainders, with a separate reconciliation of cash reservations. Current risk uses marks for held positions and entry bounds for pending buys. Each plan needs known stop evidence. Reusing the accountant's read-only reserve estimator avoids a second fee model and preserves its existing downstream reservations and controls.

Using the previous equity snapshot or treating reservations as position value would respectively permit stale marks or double-count pending exposure. Exposure aggregation scans the current holdings and orders once after canonical ordering. Cash-limited sizing uses a logarithmic whole-lot search. The simulator tracks plans only for active opt-in buys and expects fresh holding evidence from the caller after fills. Unknown plans fail closed for buys. Managed and ordinary replay admission remain unchanged.

### ADR-058 — Sector and target-relative correlation limits

Apply independent concentration caps to the reconciled pre-trade exposure snapshot. Keep taxonomy classification separate from empirical group membership. Use direct positive links to the proposed instrument so the sizing outcome has a deterministic, explainable peer set. A transitive grouping or all-pairs matrix would enlarge scope and cost without giving an unambiguous cap for the proposed addition. Return alignment and centered moments follow the existing feature conventions. Reference and market evidence remain explicit, bounded, point-in-time inputs at the opt-in admission boundary.

### ADR-059 — Static strategy allocation from surviving lots and pending buys

Apply allocation caps in the independent risk evaluator while obtaining ownership from original buy orders, recognized fills and the current portfolio ledger. Use the existing FIFO lots to attribute surviving inventory and the actual ledger reserve for a pending order. Deriving ownership from the newest strategy signal, a sell label or a pro rata split would invent exposure attribution in shared instruments. A same-cutoff batch uses explicit priority and stable identifiers, then reassesses the live simulator snapshot in sequence. This design preserves existing accounting and declines new exposure when acquisition provenance is incomplete.

### ADR-060 — Causal equity floors and persistent portfolio halts

Use verified session closes and existing net accounting equity as the anchors for period losses and the run-wide high-water mark. Initializing from an arbitrary first available intraday mark would miss losses before that observation. Carrying baselines through uncertain calendar gaps would make a later reset ambiguous. Persist each evaluated transition in a transactional journal scoped to policy and portfolio, and keep emergency recovery explicit. Separate state transitions, admission, cancellation and execution so the operator can see which actions occurred.

### ADR-061 — Bound synthetic execution risk to the simulator lifecycle

Use one simulator lock and the existing accounting and order-state rollback mechanisms for local admission. A short-lived IOC bound by actual reserved cash gives the matcher a verifiable entry envelope. If that envelope becomes stale, cancellation preserves the confirmed portion of a fill and prevents the next unreviewed fill. One reserved owner-controlled stop can protect recognized inventory without inventing sub-bar sequencing. The current account-wide FIFO implementation cannot safely support concurrent owners or arbitrary owner-specific exits on a shared instrument. The governed profile rejects those paths.

### ADR-062 — Fail closed at authoritative and monitored execution boundaries

Warehouse replay checks the effective configuration and runtime execution inputs because a custom proposer can enable execution without a configured policy. Runtime and persistence boundaries retain readable historic evidence. A monitor attachment is a shared simulator requirement across order submission and matching rather than a property of one public admission method. Verified simulator protection requires actual eligible orders and reservations. These decisions preserve legacy exploratory research and explicitly scoped hypothetical analysis.

### ADR-063 — Revalidate reserved siblings in modeled execution order

The initial equality guard treated every book change as a stale approval. Replacing it with unchecked acceptance would let new holdings, fees and tightened risk budgets escape evaluation. The governed matcher instead verifies the opening book, accepts changes produced by its own transactions and recomputes policy headroom before each buy. The candidate's own reserve funds its fill and other pending reserves remain in exposure and allocation calculations. Projected loss can latch without replacing the last authoritative calendar mark. Local execution order follows modeled event time, exit precedence and the established admission sequence. Stored fills and existing artifact schemas remain readable.

### ADR-064 — Preserve committed fills after protection failure

A governed fill and its protective admission have different causal cutoffs and commit boundaries. Roll back pre-commit internal failures. After commit, record stop rejection separately, retain actual ledger entries and latch the emergency halt. Treating both operations as one transaction would erase economically valid fills when a later lifecycle announcement blocks their protection.

Preserve backed stops and attempt a single owner-scoped market exit for the uncovered and unreserved quantity after a later eligible observation. This keeps competing exits inventory-backed and exposes partial or unresolved recovery. Broker acknowledgements and persistently reconstructing order and inventory state require separate infrastructure.

### ADR-065 — Verify one strategy owner and name benchmark scenarios

The position ledger consumes FIFO lots for acquisition attribution while realized P&L follows weighted-average cost. A legacy exit attributed to a second strategy could consume the first strategy's lot and misstate both strategies' remaining capital and planned risk. Derive governed ownership from joined acquisition lots, recognized orders and working reservations, and enforce it before admission and matching. Keep the existing flat-entry rule until Phase 5D.2B supplies owner-selective accounting. Historical lots, reports and exploratory behavior retain their original provenance.

Use named synthetic timelines with exact observation inputs and repeated fingerprints. Record stop eligibility, the first observed liquid full bar and an actual exit separately. Sparse gaps provide no observations about the intervening price path. Use the same fixture functions in the benchmark command and regression tests.

### ADR-066 — Separate Global Datafeeds claims from sample evidence

Record owner-relayed product and usage claims in the existing provider matrix. Keep local spot-index inspection separate from equity validation and formal licensing. A diagnostic mapping of the last-second minute label can test slot coverage without establishing historical availability. Second-level collisions and zero quote fields in the index sample leave equity execution compatibility unverified. Phase 1C.5F will evaluate FYERS reconstruction separately against independent raw equity controls and verified corporate actions. [Provider readiness](PROVIDER_READINESS.md)

### ADR-067 — Finalize closes at their actual observation cutoff

A strict equality check between accounting mark time and scheduled close confused delayed evidence with a missed session. The opt-in local governed path binds a completed final interval to verified calendar evidence. It journals partial closing marks until every held instrument is accounted for within grace, and uses the resulting close only for decisions processed afterward. It preserves the order lifecycle and disables matching from close observations processed after session end. A restored journal preserves partial evidence and halts. Restoring accounting, positions and orders remains separate.

Protection submission remains causal to fill recognition. The existing full-bar rule preserves timing uncertainty when the stop becomes eligible after a minute opens. A configured activation delay keeps pending protection from qualifying new risk. Compare modeled time, observed bar timing and recognized execution separately in a new benchmark. [Phase 5D.2A benchmark](GOVERNED_EXECUTION_BENCHMARK_5D2A.md)

### ADR-068 — Scope inventory ownership and FIFO to the originating strategy

Account-level averaged P&L and unrestricted FIFO attribution could consume one strategy's lot when another strategy sold. Local governed delivery now opts into owner-selective lots tied to recognized order and fill identities. The reservation and booked fees follow the same owner. Exact lot costs and paise allocation reconcile the account and strategy P&L. Same-owner scale-ins remain gated, while differently owned positions can coexist under portfolio caps.

Protection and recovery retain owner-specific quantities and a shared candle liquidity budget. An emergency halt has account-wide admission and BUY cancellation authority. Liquidation across owners needs a separate coordinator to allocate execution and reconcile every reservation, fill and charge. [Benchmark](GOVERNED_EXECUTION_BENCHMARK_5D2B.md)

### ADR-069 — Schedule owner-specific intraday and emergency exits in local governed replay

An account-level market sell lacks the product and owner evidence needed to release the correct reservation and consume the correct acquisition lots. Synthetic governed execution schedules inventory-backed exits for each owner and product. Account-wide cash and instrument exposure still aggregate. An authorized emergency request journals the scope under the portfolio halt, cancels pending entries and orders the selected owner positions by strategy ID, instrument ID and product. Scoped exits preserve peers' stops. A triggered stop or existing market order keeps its reservation and works its remaining shares. An untriggered stop is cancelled and replaced within a local, owner-specific transaction. A failed handoff restores the previous order and reservations and leaves the entry controls latched.

The scheduler chooses the first actual processing cutoff in the verified square-off window. Matching needs a completed eligible bar with an open at or after order eligibility. An illiquid or missing final observation can leave a residual. The simulator ends the session with that inventory still in the book and halts before unsupported next-session carry. Delayed close evidence may support valuation under the existing grace policy. The account can expose interim market exits without stop coverage, and the audit timestamps preserve that interval. The transaction covers simulator state. Broker acknowledgments, cancellation latency, durable recovery and authoritative warehouse execution require separate work.

### ADR-070 — Route sealed synthetic warehouse replay through the governed simulator

The legacy warehouse managers, custom proposers and persisted execution artifacts predate mandatory risk integration. An explicit synthetic runner preserves their existing contracts and connects the same warehouse reader and strategy context to the governed simulator. Trusted research plugins can supply a signal or a matching intent. The adapter checks owner, product, instrument, side and timing before admission. The simulator makes independent decisions and alone recognizes fills. A parallel risk implementation or a reclassification of legacy artifacts would leave unverified order paths and historical provenance ambiguous.

The initial scope uses a zero extra entry-clock delay and the existing full-bar rule. Positive extra clock delays would require retaining an IOC until an independently revalidated full-bar opportunity. Actual observation delays and modeled protection activation still apply. Approved full-session synthetic fixtures use observed M1 prices, a stable cash-equity specification, explicit settlement and corporate-action coverage, and archived calendar and optional as-of constituent evidence. Dedicated reporting keeps incomplete valuation and unresolved exposure visible. Managed plugin migration, experiment and walk-forward adoption, authoritative execution and durable execution recovery remain separate.

### ADR-071 — Separate logical research identity, physical custody and observed metadata

Fresh seals can assign different file identities to the same candles. Using the physical seal as a correlation source caused risk decisions to depend on that layout. The governed warehouse uses a deterministic streamed digest of the complete verified candle data and reference identity for research evidence. The full artifact retains the physical manifest and verification data. Historical artifact hashes keep their original algorithm.

The governed simulator derives valuation grace from its bound loss policy. Accounting, local risk marks and warehouse return and coverage evidence share the same acceptance rule. The final verified candle can enter valuation at its actual processing cutoff within both grace and valuation age. Matching retains the regular-session boundary. The two clocks remain separate in the receipts.

Legacy and governed strategy contexts now project decision-scoped metadata. Effective specification data, observed lifecycle dates and announced symbol changes follow their separate temporal rules. Source ingestion fields, undated provider mappings and future specification details stay outside the projection. Structural validation receives a safe opening registry view. Research plugins execute as trusted Python code.

### ADR-072 — Normalize Global Datafeeds samples in an isolated local diagnostic stream

Local bulk samples can be larger than the bounded generic inspector. The dedicated adapter parses CSV and ZIP members incrementally and reuses the canonical candle and registry contracts. A disposable disk index tracks interval identity and supports a sorted merge without retaining the sample in memory. ZIP members are streamed, with path, metadata and expansion checks. Duplicate keys remain unavailable as normalized candidates.

Price basis, clock convention and session handling require explicit evidence. A declared shipment labelled unadjusted remains unverified for raw execution. Paired factors and completeness are diagnostic outputs. The adapter and CLI have no warehouse publication or archival route. This keeps provenance and approval separate from sample consistency.

### ADR-073 — Bind split and bonus research views to decision-scoped evidence

The existing price-only helper provides exploratory arithmetic. Its optional cutoffs and raw metadata alone are insufficient evidence for point-in-time research. A retrospective vendor series could rebase a historical price or volume before the underlying action was known.

Use a separate, versioned research result over the existing ledger and raw candle contract. Require a verified source and complete revision inventory at the decision boundary. Causal corrections supersede older revisions only after observed availability and receipt. Apply the reciprocal price multiplier to adjusted share volume. Keep exact ratios and original observations alongside rounded Decimal values. A content-addressed manifest makes the decision reproducible and preserves synthetic provenance.

Replacing the existing helper or extending the canonical candle with fractional share volume would change execution-facing and historical behavior. The new batch view requires an explicit research adapter for feature integration. Dividend, rights, merger and demerger methodology, verification of real reference coverage and authoritative publication remain outside this decision.

### ADR-074 — Separate minute and daily evidence in independent reconciliation

Reuse the bounded local inspection and per-field comparison path for independently sourced equity observations. Reuse calendar buckets and the existing aggregator for complete daily candles. Run the minute comparison directly whenever both inputs contain minutes. Deriving daily candles preserves session-level statistics but loses the sequence of extrema, as shown by a synthetic stop and target threshold discrepancy.

Keep publisher provenance, structural checks, caller-supplied verification and cross-source agreement distinct. The report binds the two source byte identities and exposes unmatched intervals, unresolved sessions and action evidence beside matched field errors. An alternative that declares minute accuracy from equal daily aggregates would miss actionable price differences. Bulk reconciliation and independent authentication of source claims remain separate work.

### ADR-075 — Rebuild the synthetic execution projection from committed commands

The existing in-process accounting snapshots are designed for rollback and include mutable accumulators and streamed history. Persisting them would couple recovery to internal object layouts and leave the separate loss-monitor transaction unresolved.

Use a versioned SQLite command and evidence journal around the governed simulator. Treat its transaction and receipt as the local commit boundary. Replay commands against a fresh accountant and disposable loss monitor, validate the receipt at each step, and reconcile working reservations with both ledgers. Deduplicate by stable local event identity and refuse contradictory retries. A worker that encounters an ambiguous local commit discards its projection and reopens the journal before retrying. Retain uncertain external submission identities without dispatching anything.

This first foundation targets bounded synthetic runs. Recovery replays the committed prefix and scans accumulated audit and ledger evidence. Checkpoints, long-running scalability, broader replay integration, and broker reconciliation require separate work. Restoring a halt preserves its committed state. The initial journal API has no reset.

### ADR-076 — Reconcile broker snapshots before restoring missing synthetic execution

Keep broker evidence separate from simulated order and accounting state. A complete account snapshot can identify missing or contradictory records, but the existing simulator remains responsible for reconstructing the fill sequence and accounting effects. Replaying retained market observations under the same recorded risk, protection and order rules gives an independently checkable recovery trial. Blindly applying position differences, importing broker balances, or resending an unacknowledged order would bypass those invariants.

Reuse the journal's single commit for the verified recovery and include the source snapshot and regenerated receipt in that transaction. Persist incomplete comparisons as admission blockers. Keep working protective exits available through the existing inventory checks. The synthetic adapter models a flat opening book, cash-equity orders and full-history snapshots with explicit client and fill links. Real broker authentication, partial history across provider retention limits, clearing adjustments, external exactly-once behavior, orchestration and operator repair remain separate.

### ADR-077 — Verify warehouse recovery at a complete decision boundary

Reuse the governed warehouse decision loop and the local journal's hash-chained SQLite event storage. Reconstruct strategy, feature, order, accounting and halt state from the exact sealed input, and compare the regenerated receipt at every committed cutoff. Use a process lease over the full run. Committing fills separately from the strategy decision and its subsequent approvals would make recovery ambiguous across matching, protection installation and admission.

Before processing beyond a recovered prefix, verify separately supplied synthetic broker evidence through the existing full-account comparator. A stale, inconsistent or incomplete snapshot leaves the committed prefix intact. The runner performs no corrective broker actions. Pinned implementation and strategy configuration, exact physical input custody and deterministic callbacks are required. Long-journal checkpoints, managed strategy integration, custom durable intent proposers and live broker paths remain outside this phase.

### ADR-078 — Checkpoint the recoverable projection while retaining the command chain

Store a typed, additive checkpoint under the committed sequence and settings digest in the original SQLite journal. Handle a crash during creation at the SQLite transaction boundary and keep the preceding checkpoint usable. Recovery verifies the checkpoint against committed evidence, scans the original event chain, and applies the suffix to a fresh projection. Full-history replay remains available explicitly for diagnosis and recovery from a damaged checkpoint. The original audit evidence is retained without automatic pruning.

Generic serialization of the full simulator, strategy plugins and feature engines would couple recovery to arbitrary object internals and allow unsupported state to masquerade as a valid snapshot. Use fixed codecs for the simulator, ledgers, accounting, risk and protection state. For the warehouse runner, keep deterministic reconstruction and verify the reconstructed economic and strategy evidence at the checkpoint anchor. This preserves exact decision and feature semantics at the cost of replaying the warehouse prefix. Opening a broker-bound checkpointed journal retains the reconciliation requirement even when full-history recovery is selected.

The integrity model detects damaged, incompatible and contradictory evidence in trusted local storage. It has no external authentication for a database and digests rewritten together. Retained event history and checkpoint sizes can grow with the workload. Broader F8 integration and F9 remain open.

### ADR-079 — Verify checkpoint accounting against committed execution evidence

A valid envelope checksum and an anchor receipt alone allowed a changed fee accumulator to survive recovery. A same-day second eligible sell could then incur the instrument-day fee again. Compare the checkpoint's financial and lifecycle history against the original receipts and recompute fee state from the recorded fills using the pinned fee engine. The optional full-chain audit replays all inputs and compares all saved checkpoints to cover histories and mutable state that cannot be independently verified from the incremental receipts alone.

Bind source-clock chronology to original broker snapshots and rebuild it during local checkpoint recovery. Admit only evidenced missed-fill candidates. A governed stop from a recoverable entry remains a candidate when the parent fill establishes its linkage and causal order, and the simulator must regenerate the complete sequence during the trial. Keep ambiguous or unsafe broker history closed to new exposure.

Use WAL, single-file inode checks, the current SQLite transaction fence and the existing warehouse process lease. Pin the strategy's defining module alongside existing provenance instead of traversing Python dependencies or introspecting closure values. Local file checks and digests rely on trusted filesystem custody. They do not provide external authentication, protection against wholesale replacement across openings, or a distributed lock.

### ADR-080 — Evaluate operational health from explicit synthetic evidence

Use a read-only inspection contract with an explicit cutoff and source clocks. Reuse the journal's existing loss and reconciliation contracts and evaluate feed expectations against observed calendar evidence. This lets an offline report distinguish a frozen heartbeat or stale reconciliation snapshot from a recent receipt and distinguish a verified closure from missing coverage.

Keep the result advisory. Connecting monitoring to the order path would require independently verified collectors, durable evidence and operator procedures. The current result can recommend blocking new exposure while the existing risk and execution rules retain authority over inventory-backed protection. Automatic alerts, resets, broker connectivity and continuous monitoring remain separate work.

### ADR-081 — Persist alert lifecycle and delivery independently

Use a dedicated local SQLite incident projection, append-only lifecycle events and a transactional notification outbox. Commit the alert before calling a sink so a failed or interrupted delivery cannot erase critical incident evidence. Persist the attempt before calling the sink and retain a stable retry identity. A queue or external transport would add dependencies and delivery semantics outside the synthetic scope.

Resolve only from newer verified health evidence and retain acknowledgment as an independent lifecycle event. Use a closed set of reason and check codes and digests for durable records and sink payloads. This preserves diagnostic evidence while excluding raw broker, risk and credential data. All enforcement stays with the existing execution, risk and reconciliation boundaries.

### ADR-082 — Bind operational readiness to the synthetic warehouse decision journal

Use a source-bound synthetic tape for independently observed broker and worker evidence. Derive market freshness from eligible candles and persistence and loss state from their existing owners. Keep separate pre-match and admission evaluations so data becoming available in a batch cannot retrospectively authorize a previously blocked pending BUY. Use existing cancellation, reservation and independent risk admission paths, with protective exits evaluated by their existing controls.

Keep operational verdicts in the primary committed decision receipt. Update alerts as an idempotent secondary projection after commit and allow journal reconstruction to reapply them. This avoids a distributed transaction or making a delivery service part of the execution safety boundary. Recovery still verifies the execution journal and obtains matching synthetic broker evidence. A stale projection has no admission authority.

### ADR-083 — Advance alert projection only through a contiguous journal prefix

A successful write at a higher sequence previously hid a failed earlier write from restart replay. Check the next expected primary journal sequence inside the same transaction that persists incident and outbox effects. Project verified non-decision records as cursor-only steps so recovery markers cannot create artificial gaps. A replay can retry a failed suffix without reconstructing or overwriting previously recorded alert actions. Keep the earlier projector's unproven watermark visible only as a rebuild requirement and retain primary journal custody rules.

### ADR-084 — Serve local synthetic evidence through a read-only port

Add optional FastAPI and Uvicorn behind the CLI and a typed application factory. Reuse the alert policies, stored contracts and SQLite reader. Separate the reader from the writer so an API service receives only read capabilities. Keep the API's allowed internal imports narrow and defer executable backtest exports until requested. This keeps application startup independent of replay, transport and model-loading modules while preserving existing public backtesting imports.

Use bounded offset pagination, closed response schemas and fixed error codes. Reading a projection supports a decision-age indicator; a numeric lag requires a verified primary journal head. Same-host HTTP permits offline inspection without adding identity management, an operational database migration or an external service. Remote access and operator controls require separate review.


### ADR-085 — Inspect historical data through existing-store readers

Expose curated historical evidence through the existing loopback server. Extract reader capabilities from the catalog, warehouse, quality report store, reference repository and ingestion job store. Reuse existing domain schemas, query pruning, verification and readiness rules. Keep ingestion transport and mutation-capable constructors outside the API allowlist. A read cannot initialize or migrate a store. Ingestion payloads, path values, free-form errors and worker identities stay out of the response.

Use capped requests, checksum-protected Parquet and report reads, and exact decimal output. A recorded label or a historical readiness assessment is insufficient for current authorization. Reverify the bound evidence for current readiness. Large or missing evidence can remain unverified until reviewed with the existing offline workflows. Data acquisition, external hosting, dashboards and operator controls remain separate.
