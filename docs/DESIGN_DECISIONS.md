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
