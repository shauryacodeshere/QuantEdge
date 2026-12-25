# QuantEdge — System Architecture

- **Document Version:** 1.0.0
- **Architecture Style:** Modular Monolith with Dependency Inversion and Event-Driven Domain Boundaries

---

## 1. Architectural Overview

QuantEdge is structured as a **modular monolith** under `src/quantedge/`. Each domain module has a single cohesive responsibility and communicates across explicit contracts (`docs/DATA_CONTRACTS.md`) and abstract ports (Python `Protocol` interfaces).

Key architectural rules:
1. **Dependency Inversion:** Core domain modules (`market_data`, `strategies`, `portfolio`, `risk`) define contracts and ports; infrastructure modules (`ingestion`, `storage`, `execution`, `api`) implement those ports.
2. **Shared Core Path:** `backtesting`, `paper` trading, and future `live` trading execute the exact same `Strategy` -> `Portfolio` -> `Risk` pipeline. Only the market-data feed source and order-execution sink differ.
3. **Hard Risk Isolation:** `strategies` and `models` produce `TradingSignal` objects. They have **zero** access to `execution` or broker clients. Only `OrderIntent` objects accompanied by an approved `RiskDecision` may enter `execution`.
4. **Research / Production Separation:** `research` orchestrates offline datasets, walk-forward sweeps, and ML training; production execution paths never invoke research sweeps or experimental tuning code.

---

## 2. System Components & Module Dependencies

```mermaid
flowchart TB
    subgraph Core["Foundation"]
        CORE["core (config, execution mode, logging, types)"]
    end

    subgraph DataLayer["Data & Market Domain"]
        MD["market_data (contracts, instrument registry, validation)"]
        ING["ingestion (provider ports & FYERS adapter)"]
        STO["storage (Parquet, DuckDB, future PostgreSQL)"]
        QA["quality (reconciliation and readiness)"]
        REF["reference_data (calendar and archived reference evidence)"]
    end

    subgraph AlphaResearch["Alpha & Research"]
        FEA["features (point-in-time Polars/NumPy transforms)"]
        MOD["models (regime, probability, expectancy)"]
        STR["strategies (equity & multi-leg derivatives signals)"]
        RES["research (walk-forward, optimization, holdout)"]
        ANA["analytics (cost-adjusted metrics, attribution)"]
    end

    subgraph TradingCore["Shared Portfolio & Risk"]
        PRT["portfolio (sizing, positions, margin, Greeks)"]
        RSK["risk (independent gatekeeper, fail-closed)"]
    end

    subgraph SimAndExec["Simulation & Execution"]
        BKT["backtesting (event-driven historical replay)"]
        EXE["execution (OMS, paper engine, broker ports)"]
        MON["monitoring (staleness, reconciliation, alerts)"]
        API["api (optional loopback-only GET inspection)"]
    end

    MD --> CORE
    ING --> MD
    ING --> CORE
    STO --> MD
    STO --> CORE
    FEA --> MD
    FEA --> CORE
    MOD --> FEA
    MOD --> MD
    STR --> FEA
    STR --> MD
    STR -. optional read-only .-> MOD
    PRT --> MD
    PRT --> CORE
    RSK --> MD
    RSK --> CORE
    RSK -. reads state .-> PRT
    BKT --> STR
    BKT --> PRT
    BKT --> RSK
    BKT --> ANA
    RES --> STO
    RES --> FEA
    RES --> STR
    RES --> MOD
    RES --> BKT
    RES --> ANA
    EXE --> RSK
    EXE --> MD
    EXE --> CORE
    MON --> RSK
    MON --> EXE
    MON --> PRT
    API --> CORE
    API --> MON
    API --> STO
    API --> QA
    API --> REF
    API -. SQLite inspection only .-> ING
```

### Module Responsibility & Boundary Matrix

| Module | Primary Responsibility | Allowed Dependencies | Strictly Forbidden |
| --- | --- | --- | --- |
| `core` | Config, env loading, execution modes, structured logging, shared primitives | Stdlib, Pydantic | Any domain/trading/broker module |
| `market_data` | Canonical contracts (`Instrument`, `InstrumentLifecycleEvent`, `MarketCandle`, `ExchangeCalendar`), validation | `core` | Provider SDKs, `reference_data`, `storage`, `strategies`, `execution` |
| `reference_data` | Point-in-time corporate actions, historical index constituents, governance policies, revisioned `reference_data.sqlite` repository & snapshots | `core`, `market_data`, `sqlite3`, `polars` | Provider SDKs, `storage`, `ingestion`, `strategies`, `execution` |
| `ingestion` | External market data adapters, deterministic planner, persistent quota, job store, orchestrator | `core`, `market_data`, `reference_data` (adapters); `storage` (`ingestion.orchestrator` only) | `strategies`, `portfolio`, `risk`, `execution` (`fyers_*` adapters also forbid `storage`) |
| `storage` | Parquet datasets, DuckDB analytical views, Bronze/Silver catalogs | `core`, `market_data`, `reference_data` | `ingestion`, `strategies`, `risk`, `execution` |
| `features` | Leakage-free technical, statistical, and derivatives feature engineering | `core`, `market_data` | `execution`, live broker feeds, future timestamps |
| `models` | Regime detection, probability/expectancy ML models | `core`, `market_data`, `features` | `execution`, `risk`, `portfolio` mutation |
| `strategies` | Signal generation (single-instrument & multi-leg structures) | `core`, `market_data`, `features`, `models` (read-only) | `execution`, broker SDKs, direct order placement |
| `research` | Experiment orchestration, walk-forward splits, purging/embargo, sweeps | `storage`, `features`, `models`, `strategies`, `backtesting`, `analytics` | `execution` (live/paper adapters) |
| `backtesting` | Chronological event-driven simulation, cost/slippage/expiry simulation | `core`, `market_data`, `strategies`, `portfolio`, `risk` | Live broker adapters |
| `portfolio` | Capital allocation, position/margin/Greeks accounting, `OrderIntent` creation | `core`, `market_data` | Direct broker execution |
| `risk` | Independent pre-trade & portfolio risk gating, kill switch | `core`, `market_data`, `portfolio` (read-only) | `strategies`, `models` |
| `execution` | Order state machine, paper simulator, broker adapters behind ports | `core`, `market_data`, `risk` (enforces `RiskDecision`) | `strategies`, `models` (must never bypass `risk`) |
| `analytics` | Read-only returns, risk, exposure, cost and episode evaluation | `core`, `market_data`, `portfolio`, `backtesting` artifacts, `storage` path helpers | `execution` |
| `monitoring` | Operational evidence evaluation, advisory exposure recommendations and durable synthetic alerts. Continuous collection and external delivery are future work. | `core`, `market_data` calendars, read-only `risk`, reconciliation and recovery contracts | `strategies`, order or halt mutation |
| `api` | Loopback-only REST inspection of operational and historical data evidence | Validated `core` settings, monitoring and historical data reader capabilities and response contracts | Execution, broker submission, ingestion transport, model deserialization, and source-store writes |

---

## 3. Research & Backtesting Workflow

```mermaid
flowchart LR
    RAW["Provider Raw Data (NSE Equities / Index / F&O)"] --> VAL["Ingestion & Contract Validation"]
    VAL --> PARQ["Versioned Parquet Store + DuckDB Catalog"]
    PARQ --> SPLIT["Chronological Split & Purged Walk-Forward"]
    SPLIT --> FEAT["Point-in-Time Features (availability_time <= t)"]
    FEAT --> MOD["Regime / Expectancy Models (Train Window Only)"]
    FEAT --> STRAT["Pluggable Strategy -> TradingSignal"]
    MOD --> STRAT
    STRAT --> PORT["Portfolio Sizing -> OrderIntent"]
    PORT --> RISK["Independent Risk Gate -> RiskDecision"]
    RISK --> SIM["Event-Driven Backtest Simulator (Costs, Slippage, Expiry)"]
    SIM --> FILL["Simulated Fills & Portfolio Snapshots"]
    FILL --> ANA["Analytics & Cost-Adjusted Metrics"]
    ANA --> EXP["Experiment Metadata Registry"]
    PARQ -. Untouched Holdout .-> FINAL["One-Time Final Holdout Evaluation"]
```

---

## 4. Paper & Future Live Execution Workflow

```mermaid
sequenceDiagram
    autonumber
    participant Feed as Market Data Feed (Historical/Live)
    participant MD as market_data Validation
    participant Fea as features
    participant Strat as strategies
    participant Port as portfolio
    participant Risk as risk (Independent Gate)
    participant Exec as execution (OMS + Paper/Broker Port)
    participant Mon as monitoring

    Feed->>MD: Raw tick / 1m candle / option chain snapshot
    MD->>MD: Validate schema, session bounds, staleness
    MD->>Fea: Canonical MarketEvent (event_time, availability_time)
    Fea->>Strat: Point-in-time FeatureVector
    Strat->>Port: TradingSignal (strategy_id, direction/legs, confidence)
    Port->>Port: Check cash, margin, lot size, target allocation
    Port->>Risk: OrderIntent (idempotency_key, legs, max_slippage)
    Risk->>Risk: Check kill switch, daily loss, drawdown, exposure/Greeks, liquidity, duplicate guard
    alt Approved
        Risk-->>Exec: RiskDecision(APPROVED) + OrderIntent
        Exec->>Exec: Persist Order(PENDING_SUBMIT), submit via Paper or Broker Adapter
        Exec-->>Port: Fill event(s) -> update positions, cash, margin, PnL
    else Rejected or Error (Fail-Closed)
        Risk-->>Mon: RiskDecision(REJECTED) + audit reason
        Mon->>Mon: Log alert / trigger kill switch if threshold breached
    end
```

---

## 5. Multi-Instrument & Derivatives Integration Architecture

To support NSE cash equities, market indices, futures, and options without future structural rewrites:

1. **Unified Instrument Registry (`market_data`)**:
   - Every instrument is identified by an immutable internal `instrument_id` plus `underlying_id` (e.g., NIFTY index -> NIFTY 26MAR FUT -> NIFTY 26MAR 22500 CE).
   - Reference indices carry `is_tradable = False`, preventing `portfolio`/`execution` from attempting to route orders to an index directly while allowing `features`, `models`, and `strategies` to consume index candles and India VIX.
   - Contract metadata is time-versioned (`effective_from`, `effective_to`) so historical NSE lot-size revisions or tick-size changes are reflected accurately during historical backtests.

2. **Extensible Market Events (`market_data`)**:
   - `MarketCandle` and `MarketEvent` carry optional derivatives fields (`open_interest`, `implied_volatility`, `underlying_price`, `greeks`) or link to point-in-time `OptionChainSnapshot` records without forcing equities to store empty derivatives tables.
   - Futures continuous series are constructed explicitly in `features` / `research` via configurable rollover rules (volume-based, open-interest-based, or calendar offset) while preserving raw individual contract series for accurate fill pricing and expiry PnL.

3. **Multi-Leg Strategy & Order Intent Model (`strategies` -> `portfolio` -> `execution`)**:
   - Single-instrument trades (cash equity buy/sell or single future) are represented as a 1-leg `OrderIntent`; spreads, straddles, strangles, and covered structures are represented uniformly as multi-leg `OrderIntent` objects sharing a `strategy_group_id` / `package_id`.
   - `backtesting` and `execution` handle partial fills and leg-level execution risk explicitly (`RISK_POLICY.md`).

4. **Margin, Collateral & Portfolio Greeks (`portfolio` & `risk`)**:
   - `portfolio` tracks cash, pledged collateral, span/exposure margin utilization, and net portfolio Greeks ($\Delta, \Gamma, \Theta, \mathcal{V}$).
   - `risk` applies instrument-class-specific policies (e.g., cash equity notional caps vs derivatives margin utilization, pin/expiry-day risk, and net Vega/Gamma limits) behind a unified pre-trade validation interface.

5. **Expiry, Exercise & Settlement Lifecycle (`backtesting` & `execution`)**:
   - Both `backtesting` and `execution` process scheduled corporate-action events (splits, bonuses, dividends for equities) and contract lifecycle events (expiry closeout, cash vs physical settlement for NSE F&O) on `event_time` boundaries.

---

## 6. Phase 1A, 1B & 1C.1 Implementation Layout

- **Implemented in `src/quantedge/market_data/`:** `instruments.py` (versioned `Instrument`/`InstrumentSpecification`), `registry.py` (point-in-time `InstrumentRegistry`, separated from universe membership), `sessions.py` (`Asia/Kolkata` -> UTC `SessionSchedule` & explicit `ExchangeCalendar`), `candles.py` (`CANDLE_POLARS_SCHEMA`, `CANDLE_ARROW_SCHEMA`, `Int64 * 10_000` helpers, boundary `CandleRecord`), `validation.py` (vectorized Polars validator with `REJECT`/`QUARANTINE`/`WARNING`), and `aggregation.py` (direct `O(N)` session-aware `1m -> 5m/15m/30m/60m/derived-1d`).
- **Implemented in `src/quantedge/storage/` (Phase 1A POC + Phase 1C.1 Historical Warehouse + Hardening):**
  - `contracts.py` & `exceptions.py`: Immutable contracts (`WarehouseConfig`, `DatasetIdentity`, `DatasetLifecycleState` `BUILDING`/`SEALED`, `DatasetSnapshot`, `PublicationBatchRecord`, `PartitionKey`, `FileManifest`, `QuarantineRecord`, `GovernanceStatus`, `BronzePayloadSpec`/`BronzeStore`, `GoldDatasetSpec`/`GoldStore`, `CandleQuery` with `require_sealed`/`IntegrityCheckMode`, `IntegrityReport`, `RecoveryReport`), safe path traversal checks (`resolve_safe_path`), BLAKE2b bucket hashing (`partition_bucket_id`), and IST period formatting.
  - `catalog.py`: Transactional SQLite operational catalog (`sqlite3`, `WAL` + `synchronous=FULL` + `BEGIN IMMEDIATE` + POSIX `flock` single-writer lock on local-host disks, parameterized SQL, foreign keys, schema `1.1.0`, `datasets`/`partitions`/`publication_batches`/`file_manifests`/`file_instruments`/`quarantine_events`).
  - `warehouse.py`: `HistoricalWarehouse` implementing Silver & Quarantine persistence (`validate -> quarantine -> batch staging ZSTD Parquet + fsync + SHA-256 -> STAGING batch/manifests -> move all -> single atomic COMMITTED batch`), `seal_dataset()`, config-drift protection, idempotent/conflict detection, non-destructive `verify_integrity()` & `recover_interrupted_writes()`, and integrity-aware catalog-pruned DuckDB queries (`query_candles`, `iter_candle_batches`).
  - **Compaction Engine (`src/quantedge/storage/compaction.py`, Phase 1C.5A):** Bounded-memory Silver Parquet compaction (`plan_dataset_compaction`, `compact_sealed_dataset`, `verify_logical_equivalence`) merges small files strictly inside compatible `(timeframe, adjustment_status, period, bucket_id)` partitions into a **separate** `destination_version` (`parent_version=source_version`, `inherits_parent_records=False`) reusing two-phase staging, SHA-256 verification, and `recover_interrupted_writes()`. Source snapshots stay untouched, destination stays `BUILDING` until DuckDB order-independent digest + multiset `EXCEPT ALL` equivalence passes, `GovernanceStatus` & `reference_snapshot_id` copy explicitly, and fresh `QualityReportStore` evaluations run on the new snapshot.
  - `parquet_poc.py`: Retained Phase 1A minimal Parquet/DuckDB POC functions.
- **Implemented in `src/quantedge/ingestion/` (Phase 1B + Phase 1C.2, `v0.3.0`):**
  - `contracts.py`, `exceptions.py`, `http.py`: Provider-independent `HistoricalDataProvider`, `ProviderSymbolResolver`, `ProviderCapabilities`, `AuthenticationState`, `HistoricalCandleRequest`, `HistoricalCandleResponse` (with optional `sanitized_raw_payload`), `RequestProvenance` (`http_attempts`), and `HttpxTransport`.
  - `ops_db.py`, `jobs.py`, `job_store.py`: Dedicated SQLite operational database (`ingestion_ops.sqlite`, schema `1.1.0` migrated non-destructively from `1.0.0`, `WAL`, `BEGIN IMMEDIATE`) persisting plans, chunk jobs (`JobStatus` state machine + `ALLOWED_JOB_TRANSITIONS`), monotonic `lease_token` fencing, expired-lease blocking, durable pre-dispatch attempt debits (`record_attempt_dispatched`), pre-publish quality checkpoints (`checkpoint_pre_publish`), retry timestamps, sanitized failure classifications, and immutable attempt logs independently of `catalog.sqlite`.
  - `planner.py`: Deterministic `IngestionPlanner` enforcing provider range limits, half-open `[start_time_utc, end_time_utc)` intervals, unfinished-candle cutoffs, and full-interval symbol-mapping boundary splitting.
  - `rate_limiter.py`: `RateLimiter` `Protocol` implemented by both `MultiWindowRateLimiter` (in-memory) and `PersistentSQLiteRateLimiter` (atomic `BEGIN IMMEDIATE` pre-request slot reservation across processes, crash residue preservation, and `clock_watermark` rollback protection).
  - `orchestrator.py`: Provider-independent `IngestionOrchestrator` coordinating claim -> pre-fetch warehouse reconciliation -> auth readiness -> transport fetch/retry -> Bronze archival (`BronzeStore`) -> normalization/validation (`partition_candles`) -> Silver `BUILDING` publication -> job finalization without auto-sealing or multiplying retries.
  - `fyers_auth.py`, `fyers_client.py`, `fyers_adapter.py`, `probe.py`: Official FYERS v3 auth, read-only `/data/history` REST client, canonical normalizer, and Phase 1B.2 probe.
- **Database Separation & Transaction Boundaries (`Phase 1C.2`):**
  - `catalog.sqlite` (`storage`, schema `1.2.0` migrated non-destructively from `1.1.0`) stores dataset lifecycles, Silver/Quarantine manifests, and `bronze_artifacts` with Silver `publication_batches.bronze_artifact_id` lineage.
  - `ingestion_ops.sqlite` (`ingestion`, schema `1.1.0`) stores plans, jobs, attempts, fenced `lease_token`s, and quota reservations so outbound API quota checks never block behind slow Parquet writes.
  - Cross-DB consistency relies on deterministic `write_idempotency_key` (`ingest:<dataset>:<version>:<dedupe_key>`), `quarantine_events.write_idempotency_key` + pre-publish quality checkpoints, pre-publish lease fencing inside `catalog.writer_lock()` (`pre_publish_fence` callback verifying active `lease_token` before file moves and commit + single-host advisory `fcntl.flock` worker lock), and pre-fetch reconciliation (`reconcile_interrupted_jobs`) rather than distributed 2PC: crashes after Silver/quarantine commit preserve exact `COMPLETED` vs `PARTIAL_OR_QUALITY_BLOCKED` verdicts without re-fetching or duplicating rows; ambiguous network errors and pre-dispatch/mid-HTTP crashes conservatively consume quota/attempt budgets.
- **Implemented in `src/quantedge/reference_data/` (Phase 1C.3, `v0.3.0`):**
  - `contracts.py`, `exceptions.py`: Immutable contracts for `SourceProvenance`, `SourceGovernanceRecord` (defaulting all approvals to `False` until evidence exists), `SourceAcquisitionChecklistItem`, `CorporateActionRecord`, `IndexConstituentRecord`, `IndexCoverageWindow`, `ReferenceSnapshot`, and `LocalFixtureBundle`.
  - `corporate_actions.py`, `constituents.py`, `governance.py`, `fixtures.py`: Point-in-time `CorporateActionLedger` (exact `Fraction`/`Decimal` split & bonus factors, `AdjustmentStatus.UNVERIFIED` auto-adjust block, anti-double-adjust guard, separation of `RAW_EXECUTION`, `SPLIT_BONUS_ADJUSTED_RESEARCH`, and `TOTAL_RETURN_RESEARCH`), survivorship-free `HistoricalConstituentRegistry`, unapproved source defaults & 5-item acquisition checklist, and purely synthetic fixture generator.
  - `repository.py`: Separate SQLite repository (`reference_data.sqlite`, schema `1.0.0`, `WAL`, `BEGIN IMMEDIATE`) persisting versioned/revisioned calendars, corporate actions, constituents, coverage windows, lifecycle events, governance policies, and SHA-256 `ReferenceSnapshot` records without contending on `catalog.sqlite` or `ingestion_ops.sqlite`.
  - Extended `market_data` (`ExchangeSessionSegment`, `CalendarDayStatus`, `SessionClassification`, `InstrumentLifecycleEvent`, `InstrumentTradingStatus`), `ingestion.fyers_adapter` (`POST_CLOSE_SESSION`/`SPECIAL_SESSION_BAR`/`UNKNOWN_SESSION_BAR` tagging and strict `allow_unverified_daily_fallback=False` gate), `ingestion.planner` (`DELISTED`/`MERGED_TERMINATED`/`TEMPORARILY_SUSPENDED` checks & optional `require_verified_calendar`), and offline `ref-*` CLI commands.
- **Implemented in `src/quantedge/quality/` (Phase 1C.4 & Phase 1C.5A Pilot Rehearsal, `v0.3.0`):**
  - `contracts.py`, `exceptions.py`: Immutable contracts for `ExpectedCoverageSummary` (`total_expected_bars=None` when calendar coverage is incomplete), mutually exclusive `IntervalClassification` (zero double-counting), `MissingCauseCategory` & `MissingIntervalDiagnostic`, `InstrumentQualityMetrics`, `SessionQualityMetrics`, `DatasetQualityMetrics`, `ResearchPurpose` (5 distinct workflows), `ResearchReadinessAssessment`, and `QualityReportRevisionEntry`.
  - `expected_coverage.py`: Pure deterministic calculator over `Instrument` lifecycle, point-in-time `ExchangeCalendar.describe_date_as_of()`, multi-segment/shortened sessions, and `as_of_utc` ongoing-candle clipping without fabricating data.
  - `reconciler.py`: Bounded-memory DuckDB aggregate SQL (`SET memory_limit = '512MB'`) over Silver + quarantine Parquet manifests (`IntegrityCheckMode` `FAST_STAT`/`CHECKSUM`), `SQLiteJobStore` (`NO_DATA`/`FAILED`/`COMPLETED` gap diagnostics), and `ReferenceDataRepository` governance (`reconcile_dataset_coverage()`).
  - `readiness.py` & `report_store.py`: Strict fail-closed readiness gating (`EXPLORATORY_ANALYSIS` vs `REPRODUCIBLE_BACKTESTING` vs `POINT_IN_TIME_STRATEGY_RESEARCH` vs `EXECUTION_PRICE_SIMULATION` vs `TOTAL_RETURN_RESEARCH`) and atomic SHA-256-verified report storage under `warehouse_root/gold/quality_reports/<dataset_id>/<dataset_version>/`.
  - `ingestion/pilot.py`, `configs/pilot_fyers_standard.toml`, `quality/pilot_rehearsal.py` (**Phase 1C.5A**): Granular 8-item FYERS written-response permission mapping (`FyersGovernanceChecklistItem`, defaulting all unverified rights to `False`), declarative 20-trading-session Standard-plan pilot config (`RELIANCE`, `TCS`, `HDFCBANK`, `SBIN`, `INFY`, `NIFTY50`; `1m` & `1d`; explicit abort thresholds), preflight gate checks, and strictly mocked offline rehearsal linking ingestion -> Silver sealing -> compaction -> fresh per-snapshot quality reports.
  - **Audit & Hardening Corrections (`Phase 1C.4`):** Updated `IngestionPlanner` (`SuspensionPolicy.EXCLUDE` default, `SuspendedIntervalExclusion`) to split cleanly around `TEMPORARILY_SUSPENDED` dates without discarding valid adjacent windows; fixed point-in-time revision selection (`records_known_as_of` / `describe_date_as_of` / `calendar_as_of`) across `CorporateActionLedger`, `HistoricalConstituentRegistry`, and `ExchangeCalendar` so later revisions never mask or mutate earlier `known_as_of_utc` queries; and added `WarehouseCatalog.get_dataset_governance()`.
  - **Scope & Limitations:** All external governance flags remain `UNVERIFIED` / `False`, local records rely strictly on synthetic fixtures (`authoritative_research_ready=False`), real provider archival/execution and live trading remain blocked, and Phase 1C.5B/C external data acquisition & real pilot execution await written licensing & calendar sign-off.
- **Implemented in Phase 2A (`strategies`, `portfolio` proposals, `backtesting`, `v0.3.0`):**
  - `src/quantedge/strategies/`: Provider-independent `Strategy`, `StrategyContext`, `StrategyState`, `TradingSignal`/`SignalLeg`, lightweight `@dataclass(frozen=True, slots=True)` `CandleObservation` (`Int64 * 10_000` fixed-point prices with on-demand `Decimal` conversion) & `ObservationBatch`, plus test-only probe strategies (`BarCountProbeStrategy`, `MultiTimeframeProbeStrategy`). Depends strictly on `core` and `market_data`. **Security trust model:** Strategy plugins execute in-process as trusted Python application code (not OS/interpreter-sandboxed untrusted code); causal data bounds rely on `TimeBoundedStrategyContext` encapsulation and AST import boundary tests.
  - `src/quantedge/portfolio/contracts.py`: Pure immutable `OrderIntent` and `OrderIntentLeg` proposal contracts decoupled from Phase 2B sizing/cash/PnL accounting (`core` + `market_data` only).
  - `src/quantedge/backtesting/`: Monotonic `SimulationClock` (`clock.py`) separating `bar_open_time`, `bar_close_time`, `event_time`, `availability_time`, `decision_time`, and `earliest_executable_time` (`assert_signal_not_executable_before`); time-bounded `TimeBoundedStrategyContext` with bounded per-`(instrument_id, timeframe)` `deque` buffers; streaming DuckDB chronological replayer (`replay.py`, `SET memory_limit`, grouped simultaneous `ObservationBatch` emission across chunk boundaries, session & post-close filtering, non-fabricated missing-gap tracking); reproducibility manifest + deterministic `result_fingerprint_sha256` (`engine.py`); SHA-256 `BacktestRunStore` (`run_store.py`); and offline `backtest-*` CLI commands.
- **Implemented in Phase 2B (`portfolio`, `backtesting` order & OHLC execution simulation, `v0.3.0`):**
  - `src/quantedge/portfolio/contracts.py`: Extended `OrderType` with `STOP_MARKET` and added optional `stop_price` (`Decimal`) on `OrderIntentLeg` while retaining `BACKTEST`-scoped proposal isolation (`portfolio` still depends strictly on `core` + `market_data`, with cash/margin/PnL ledger deferred to Phase 2C).
  - `src/quantedge/backtesting/orders.py`: Immutable contracts (`SimulatedOrder` with optional `exit_coordination_group`, `FillRecord` tracking `fill_time_utc <= recognized_at_utc <= visible_to_strategy_at_utc` and `is_outside_bar_range`, `OrderAuditEvent`, `ExecutionDiagnostics`, `ExecutionReport`), deterministic SHA-256 `order_id`/`fill_id` helpers, and fail-closed `OrderStateMachine` (`CREATED` -> `ACCEPTED` -> `OPEN`/`TRIGGER_PENDING` -> `PARTIALLY_FILLED`/`FILLED`/`CANCELLED`/`EXPIRED`/`REJECTED`) enforcing terminal immutability, duplicate `fill_id` rejection, overfill bounds, causal `fill_time_utc >= earliest_executable_time_utc`, and partial-fill preservation on cancellation/expiration.
  - `src/quantedge/backtesting/slippage.py`: Exact `Decimal` `SlippageModel` `Protocol` with `ZeroSlippageModel`, `FixedBpsSlippageModel`, and `TickBasedSlippageModel`, enforcing adverse tick alignment (`BUY` rounded UP, `SELL` rounded DOWN) and strict `limit_price` clamping.
  - `src/quantedge/backtesting/liquidity.py`: `LiquidityPolicy` (`max_volume_participation`, `allow_zero_volume_fills=False`, `OrderPriorityPolicy.FIFO_SUBMISSION`) and `BarLiquidityAllocator` tracking shared remaining share budgets across competing orders per `(instrument_id, bar_open_time_utc)` without double-counting bar volume or claiming exchange queue-position accuracy.
  - `src/quantedge/backtesting/execution_sim.py` & `backtesting/engine.py`: Causal `OhlcExecutionSimulator` integrated optionally into `run_backtest_replay()` (`BacktestConfig.execution_policy`, `OrderIntentProposer` / `FixedLotSyntheticIntentProposer`, `ExecutionReport`, `execution_policy_digest`, `execution_fingerprint_sha256` inside `result_fingerprint_sha256`), enforcing `STRICT_FULL_BAR_AFTER_ELIGIBILITY` (`bar_open >= earliest_executable_time_utc` and `effective_earliest >= accepted_at_utc`), strict `execution_timeframe` filtering + monotonic duplicate-bar blocking, group-based standalone sell inventory reservations + fill-time long caps + single-instrument coordinated stop/target exit pairs (not claiming native exchange OCO), explicit `OutOfRangeFillPricePolicy`, explicit `AmbiguousIntrabarPolicy` modes (blocking `OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC`, `allow_limit_touch_fill`, `allow_post_close_execution`, unverified calendars, and disabled sell reservations in `AUTHORITATIVE_BACKTEST`), `DAY`/`IOC` TIF expiry/cancellation, and offline CLI `backtest-simulate-orders`. Notice `execution` (`src/quantedge/execution/`) remains intentionally isolated as a Phase 6+ live/paper OMS boundary; `backtesting` never imports `execution`.
- **Implemented in Phase 2C (`portfolio` accounting & costs, read-only `PortfolioView` context, replay integration, `v0.3.0`):**
  - `src/quantedge/portfolio/` (`contracts.py`, `fees.py`, `cash_ledger.py`, `position_ledger.py`, `accounting.py`, `__init__.py`): Depends strictly on `core` and `market_data` (`test_architecture_boundaries.py` enforced), forming the single authoritative source for INR `Decimal` (`ROUND_HALF_UP`, `0.01` paise) cash balances/reservations, unsettled delivery sale proceeds (`T_PLUS_1_RESTRICTED`, `PARTIAL_IMMEDIATE_80PCT`, `IMMEDIATE_RESEARCH_ASSUMPTION`), weighted-average long equity positions + immutable `AcquisitionLot`s, pro-rata acquisition fee allocation with exact zero-residual full-exit reconciliation, effective-dated `TransactionCostEngine` (`SYNTHETIC_TEST`/`VERIFIED`/`UNVERIFIED` schedules, incremental per-order brokerage caps, once-per-instrument-day DP charges, GST excluding STT/stamp duty, fail-closed missing/overlap/unverified guards), pre-trade buy cash reservations & adverse overrun policies (`REJECT_FILL` / `REDUCE_QUANTITY_TO_AVAILABLE`), MTM equity snapshots with stale/missing valuation flagging (`CARRY_LAST_ELIGIBLE_AND_FLAG` vs `REQUIRE_FRESH_WITHIN_WINDOW_OR_FAIL`), and `PortfolioAccountant.apply_fill_atomically()` with deterministic snapshot rollback across all ledgers.
  - `src/quantedge/strategies/contracts.py`: Added optional read-only `PortfolioView` (`core`+`market_data` types only, preserving strategy isolation from `portfolio` internals) on `StrategyContext.portfolio_snapshot` strictly updated **after** Step 5 fills/MTM so observations see `as_of_utc <= current_time_utc` state only.
  - `src/quantedge/backtesting/` (`execution_sim.py`, `liquidity.py`, `replay.py`, `engine.py`): Integrated `OhlcExecutionSimulator(accountant=...)` delegating authoritative position/sell reservations to `PortfolioAccountant`, rolling back `BarLiquidityAllocator` on atomic cash rejections, enforcing the exact 8-step Section 11 causal tick loop (`replay.py`), blocking open-position unsupported corporate action `ex_date` crossings (`UnsupportedCorporateActionError`), restricting `AUTHORITATIVE_BACKTEST` to `AdjustmentStatus.RAW` + `FeeSourceStatus.VERIFIED` + `T_PLUS_1_RESTRICTED`/`PARTIAL_IMMEDIATE_80PCT`, exposing `SizedSyntheticIntentProposer` + `AccountingReport` + `accounting_fingerprint_sha256` inside `result_fingerprint_sha256`, and adding offline `portfolio-*` CLI commands (`src/quantedge/cli.py`).

## 7. Verified Provider Findings & Open Phase 1C External Requirements

| Requirement | Verification Status | Observed Facts vs Unresolved Assumptions / Phase 1C Needs |
| --- | --- | --- |
| **FYERS v3 Auth & Endpoints** | **Verified (docs + live 2026-12-09)** | `generate-authcode`, `validate-authcode`, `/data/history`, daily `06:30 IST` expiry, single-use OAuth flow verified end-to-end. |
| **FYERS Data Rate Limits** | **Verified in docs (2026-12-09)** | Docs: Standard `5/s, 50/m, 5,000/d`; Prime `10/s, 500/m, 500,000/d`; `100d` intraday & `366d` daily request span. Empirical 24-attempt probe succeeded under conservative `4/s, 40/m, 4,000/d`; ceiling boundaries intentionally not stress-tested. |
| **FYERS Timestamp & Session Semantics** | **Empirically verified (Phase 1B.2)** | `1m` uses **bar-open UTC** (`09:15 IST = 03:45 UTC`); `1d` uses **`00:00:00 UTC`** (mapped by adapter to `ExchangeCalendar` / NSE `09:15–15:30 IST`). Recent Dec 2026 `1m` responses emit 10 post-close bars/day (`15:30–15:39 IST`, quarantined as `OUTSIDE_SESSION_BOUNDS`). |
| **Historical Intraday & Daily Depth** | **Partially verified (6 symbols)** | Standard plan `1m` capped at ~`365` days (`200 OK` at `364d`, `HTTP 422 / -50` at `366d`); `1d` returned `3+` years (`2023-11-09..12-08`). Full-universe depth and Prime `1m` depth remain unverified. |
| **Corporate Actions & Raw vs Adjusted** | **Provider-confirmed, method unresolved** | FYERS equity history adjusts prices for split, bonus and dividend actions and adjusts volume. The API supplies no original raw equity history. ADR-040 records the research and execution price boundary. |
| **NSE Exchange Calendars & Special Sessions** | **Unresolved external source (Assumed schedule fallback)** | Holiday skip (`2025-08-27`) and low-volume Diwali session (`2024-11-01`) observed; authoritative NSE holiday/special-session feed needed in Phase 1C. |
| **Historical Specs, Constituents & Delistings** | **Unresolved external source** | Probe covered 6 active Nifty 50 symbols only; survivorship-free Nifty 50/500 membership, historical specs, and delisted tickers must be sourced in Phase 1C. |
| **Licensing, Retention & Cloud Auth** | **Partially confirmed in writing** | Individual local storage and offline personal research are permitted. Paper and virtual trading are prohibited. VPS storage and post-subscription retention await confirmation. |


The Phase 2C audit adds a chunked Parquet writer in `portfolio/equity_history.py`. Replay owns the writer lifetime, and the run store exports the complete artifact before closing the accountant on persisted runs. File and logical checksums and the total row count protect reloads. ADR-037 defines the fill transaction boundary, settlement evidence and the intraday close policy.

Phase 2D runs after replay completion. Its CLI passes a warehouse root and run ID to the evaluator. Metric calculations consume accounting and execution records, and the report store publishes a separate versioned artifact. ADR-038 and the research methodology document the boundaries and formulas.

### Phase 3A causal feature boundary

`features` accepts immutable, availability-ordered candle batches through a structural interface backed by existing market-data contracts. Replay can opt in through `BacktestConfig.features`. It resolves the session revision at the effective decision cutoff and publishes a read-only `FeatureView` before the normal warm-up or strategy callback. Existing strategies can continue to use `StrategyContext`. Feature-aware strategies can use the optional `FeatureStrategyContext`. Batch historical evaluation and replay share the bounded rolling kernel. Researchers may export caller-sized batches as Polars frames for Parquet. Execution, risk and portfolio state remain outside the feature package.

### Phase 3B.2 advanced state and alignment

The existing engine owns advanced state alongside rolling and recursive nodes. Contiguous calculations reuse stream validation, true range and the Wilder smoother. Two-phase evaluation within each close group publishes completed local features before resolving explicit cross-timeframe and cross-instrument dependencies. Histories retain a configured maximum per dependency. Correlation and beta reuse paired windows. Same-slot baselines retain a fixed depth per intraday slot. VWAP keeps cumulative totals and prefix validity. The historical batch iterator and replay publish the same decision-scoped values.

### Phase 3C deterministic market regimes

A read-only classifier consumes registered feature outputs after the existing stream validates the candle and decides continuity. Scope, instrument, timeframe and adjustment basis identify the evidence. Each classifier keeps three finite transition states and a bounded volatility reference. The existing backward-alignment freshness rule applies to each source clock. Regime views require a native observation at the decision, so independently sampled benchmark or higher-timeframe regimes do not advance on an asset tick. Replay and the offline compute_views iterator publish the same immutable FeatureView under the existing strategy context.

### Phase 3D.1 intraday research strategy boundary

The three plugins emit analytical TradingSignals. The managed replay adapter submits intents through existing portfolio admission and OHLC execution facilities. IOC entries are cancelled before expired deadlines. After accounting recognizes a fill, the adapter installs the stop and optional target for the actual inventory. It observes existing terminal and partially filled order states before replacing protection. A timed, strategy or session liquidation uses an exclusive ordinary market order. No replay adapter or mutable ledger handle is available to strategy code.

### Phase 3D.2 delivery strategy integrations

Delivery plugins consume daily features, observed session clocks and a read-only decision view. The replay adapter uses the same portfolio sizing and order reservation path as intraday strategies, with shared inventory-owned order management helpers. The simulator carries scoped delivery exit orders over session boundaries. Existing intraday square-off continues to filter for intraday positions. Corporate-action and settlement evidence are validated before trading. The two passive controls use the existing analytics pipeline and comparable replay window.

### Planned news and event intelligence boundary

Authorized provider adapters will admit licensed news and official filings or announcements to governed storage. A provider-independent normalization layer will retain source identity, document hashes, observed availability and revision history subject to retention rights. Derived research components will resolve dated entity links, identify duplicate coverage and classify stock, sector and macro events. Extraction and scoring will publish immutable results and provenance, with rule-based methods, FinBERT and LLM-based extraction eligible for evaluation.

The point-in-time feature layer will join events using their observed availability and latest eligible revision. It will expose coverage and quality alongside signals so uncovered intervals remain distinct from measured neutral sentiment. Experiment artifacts will bind market and news snapshots, dated reference mappings, extraction and feature versions, and decay configuration. Quantitative-only and sentiment-enhanced variants will share the same replay and analytical contracts. Independent risk will evaluate observable event restrictions without granting the event pipeline or model an order route or authority to alter risk limits.

### Phase 3E.1 experiment orchestration

Research enumerates trial configurations and coordinates independent replay invocations and analytics through public interfaces. A local SQLite registry stores the pinned evidence, bounded trial budget, attempts and artifact references. Replay and analytics own large artifacts and their integrity checks. The research runner has no paper or live execution route.

### Phase 3F.1 walk-forward validation

The research layer plans folds on a pinned point-in-time exchange calendar. It delegates each window to the existing experiment runner and persists the ordered objective policy and selected full configuration before starting the independent test trial. The walk lock protects orchestration while the existing trial lock protects replay claims. SQLite holds specs, fold attempts, frozen selections and references. Run and analytics stores retain the large evidence. Combined analysis streams verified equity histories.

### Phase 4A.1A point-in-time ML datasets

Offline research streams sealed observations through the existing causal feature engine. It samples observed trading-session closes and computes future-dependent targets in a separate bounded buffer. Feature artifacts carry ordered values, validity and availability evidence. Label artifacts and development readers are partition-scoped. Live strategy contexts can access the existing feature views but have no label API.

### Phase 4A.1B synthetic model training

Offline research joins the requested target to verified features within each development partition. Each candidate fits a scikit-learn pipeline on eligible training rows and uses validation for selection. The winner and its fitted bytes are frozen before test access. The trainer exposes neither holdout readers nor model loading or execution integration.

### Phase 4A.1C research model registry

The offline research layer registers Phase 4A.1B artifacts by identity in a local SQLite registry with append-only lifecycle history. The predictor loads only registered research models and reads bounded test feature Parquet batches. It never opens a label artifact or a holdout partition. The registered pipeline stays frozen and the output is a separate checksummed research artifact. Strategy contexts and execution have no registry integration.

### Phase 1C.5D read-only acquisition diagnostics

Provider evidence, sample inspection, cross-source comparison and the inert pilot checklist live in the quality layer. The inspector reuses canonical candle validation, exchange session buckets and corporate-action contracts. It has no authentication, provider transport or warehouse writer. See [Provider Readiness](PROVIDER_READINESS.md).

Keep provider selection open behind the existing acquisition ports and canonical data contracts. Independent risk infrastructure can advance while licensed data and dated reference evidence are pending. See the [acquisition sequence](ROADMAP.md).

### Phase 5A.1 independent risk boundary

Portfolio proposals pass through a read-only evaluator in `risk`. Its dependencies are core, market data and portfolio contracts. The opt-in simulator entry point `submit_pretrade_checked` builds account evidence from current ledger and working-order state, runs the evaluator, and submits the approved quantity through ordinary simulation. Risk decisions never replace execution reservations or fill-time checks. Existing strategy replay, managed exits and paired exits remain on their original paths.

### Phase 5A.2 independent sizing boundary

The simulator supplies a read-only account and exposure snapshot and the accountant's reservation quote for each quantity requested by `risk`. The evaluator applies entry risk, aggregate exposure and cash limits independent of strategy sizing. The simulator submits the resulting whole-lot quantity through ordinary admission. Filled shares come from the position ledger. Working buy quantities come from the simulator order lifecycle. Cash reserves come from the cash ledger. The evaluated plans and quoted costs are fingerprinted with the decision. No approval is held across a later decision, and the opt-in path does not make every submission or fill risk-aware.

### Phase 5B.1 portfolio concentration

The opt-in simulator accepts point-in-time classification and return evidence from the research caller. Risk binds eligible evidence to the existing immutable decision context, reuses its held and pending exposure aggregation and applies the additional limits before quoting the final quantity through the accountant. Pearson uses the centered return-pair moments shared with feature alignment. The target window is indexed once, then each exposed peer is matched and evaluated once. The decision does not build a covariance matrix or call a reference-data provider.

### Phase 5B.2 strategy allocation

The opt-in simulator derives ownership from the portfolio's surviving acquisition lots and the original simulator buy orders. It attaches reconciled holdings and pending-buy identities to the versioned context without maintaining a second position ledger. The independent evaluator applies strategy and product-group risk ceilings before the bounded lot search, then checks capital ceilings and the settled cash floor against the same accountant quote used for cash. Optional batch admission deterministically sequences ordinary opt-in submissions against the evolving shared account. Strategy code and model outputs have no authority over allocation checks.

### Phase 5C.1 loss monitoring

The independent loss monitor consumes accountant equity snapshots with an observed point-in-time exchange calendar. It writes hash-linked transitions to a local SQLite journal scoped to the exact research policy and portfolio. The opt-in simulator can observe current accounting, verify the journal at admission, explicitly cancel buy remainders and validate recovery. Callers schedule the observations and cancellations. Routine replay and ordinary submission retain their existing paths. The journal restores loss state and does not serve as an order, portfolio or broker recovery store.

### Phase 5C.2 governed synthetic execution

The governed replay binds the full independent risk policy to a simulator instance with a loss journal and accountant. One process-local lock surrounds evaluation, reservation, state-machine acceptance and lifecycle mutations. Entry reservations can roll back with the simulator admission state. Before matching, the simulator checks the stored decision cutoff, loss checkpoint, market age, account economics and reserved cash. It enforces the approved entry price range and uses a one-opportunity delivery IOC. This bounds the risk of stale remainders and preserves confirmed fills.

The order lifecycle itself creates a stop once a fill becomes visible. Valuation and halt cancellation run before evaluating new proposals. [Risk execution matrix](RISK_EXECUTION_MATRIX.md) records the supported subset and the isolated warehouse, managed, coordinated exit and intraday routes. Broker acknowledgments, distributed admission, and order or position recovery require separate integration.

### Phase 5D.1A execution boundaries

The warehouse API can run authoritative signal-only replay after the existing governance checks. It rejects authoritative execution before starting replay, including execution enabled by a custom proposer, while the run store independently rejects authoritative execution writes. Experiment and walk-forward runners apply the same boundary before execution and artifact reuse. Historic publication provenance stays readable.

A simulator with an attached monitor gates all buys in shared admission and checks pending entries before matching. Lifecycle cancellation restores the simulator order and accounting reservation on failure, and the fault blocks new exposure. Risk-aware entry admission verifies held-position stop claims against the actual eligible order and its ledger reservation. A report identifies legacy exploratory, partial risk or fully governed local synthetic execution. See the [execution matrix](RISK_EXECUTION_MATRIX.md).

### Phase 5D.1B co-batched matching

The governed matcher binds a batch to its opening account state and advances its expected economics after verified simulator fills. Before each buy, it reruns the complete risk policy using recognized positions and the other working orders. Its evaluation view excludes the candidate's remaining reservation from pending exposure and restores those funds once to the candidate budget. Settlement continues to spend from that order's actual reservation. The matcher uses previously available marks and checks the persisted loss checkpoint between candidates. It uses modeled fill time, exit precedence and admission sequence for local execution priority. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### Phase 5D.1C post-fill exposure recovery

The governed simulator commits fills and accounting before admitting the resulting sell stop. It checks lifecycle status at the modeled fill and again at stop submission using the evidence available at each cutoff. An unsuccessful stop transaction leaves committed economics intact. The simulator records the uncovered quantity, latches fresh entries, journals the emergency and attempts to cancel working buys. It retains existing inventory-backed exits.

The response can submit one inventory-backed market exit after a later eligible observation. The usual matching rules apply on subsequent bars, including liquidity, ownership and inventory reservations. The loss journal restores the emergency state independently of the in-process recovery record. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### Phase 5D.1D ownership and benchmark boundaries

The governed delivery simulator reconciles one owner from open acquisition lots and working BUY and SELL reservations. It applies the restriction to admission, matching, stop replacement and F3 recovery. An instrument is available for a new strategy after the previous inventory, orders and reservations resolve. The flat-entry requirement also blocks same-owner scale-ins. Phase 5D.2B retains owner-selective accounting. [Execution matrix](RISK_EXECUTION_MATRIX.md)

Named replay fixtures exercise sparse, intermediate, delayed and protection-failure timelines. Reporting derives eligibility and observed opportunities from the actual orders and fixture observations. Matching continues to use the existing causal and liquidity rules. [Benchmark evidence](GOVERNED_EXECUTION_BENCHMARK.md)

### Phase 5D.2A closing valuation and protection timing

The opt-in local governed path keeps scheduled close, market availability and simulator processing separate. Final-price evidence accumulates in the loss journal and is finalized using current accounting only after all required prices arrive within the bounded window. Higher-timeframe-only or incomplete observations cannot supply execution-session closes. The next session requires the prior verified close even if positions can still be reduced under its halt.

Protective orders are submitted on fill recognition. Matching requires an entire observed bar from the eligible time. Replay separates pending stop activation from installation failure and carries first opportunity availability and processing in its diagnostics. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### Phase 5D.2B owner-selective delivery

The governed simulator admits a separate BUY for each eligible strategy and uses one portfolio cash and loss book. The accountant binds orders and reservations to known strategies. The position ledger uses FIFO within the selling owner, realizes basis and fees from those lots, and reconciles residual lots across the account. Reports derive per-owner P&L from the same entries and marks.

Each owner has independent stop and recovery reservations. Aggregate entry checks count the combined instrument exposure and use the lowest verified stop as a conservative bound. Strategy allocation uses its own stop. Cross-owner emergency coordination and persistent execution recovery remain separate work. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### Phase 5D.2C governed synthetic intraday

The local governed replay can bind owner-selective product accounting and a versioned intraday execution policy. Strategy risk groups keep their product mapping. The ledger keeps one instrument aggregate for cash, valuation and portfolio exposure, with inventory, reservations and FIFO consumption resolved by explicit owner and product. A strategy must be flat in an instrument before opening another position there. Distinct owners can hold intraday and delivery lots in the same instrument.

After the cutoff the simulator cancels pending intraday entries before matching. At the first processed square-off cutoff it schedules owner-specific market exits after the current batch. The scheduler uses the last verified continuous session segment. An authorized operator can request owner-specific emergency reduction across products. Each handoff uses the existing local lifecycle and accounting transaction. Matching alone records fills. The warehouse replay, broker integration and durable execution recovery remain outside this boundary.

### Phase 5D.2D governed warehouse research

`quantedge.research.governed_warehouse.run_governed_warehouse_replay` is the explicit opt-in Python entry point. It verifies the sealed synthetic warehouse and reference archive, streams the existing chronological observations and supplies them to the existing governed replay and OHLC simulator. The simulator owns admission, pre-match risk revalidation, protection, accounting, settlement and loss handling. The warehouse layer translates time-bounded strategy signals into scoped intents and uses the existing stop replacement for inventory-backed owner exits.

The warehouse path captures a fresh loss journal per replay. It can accept predeclared synthetic operator commands on the monotonic processing clock. Reference and real-data readiness are separate from the scope of this execution report. Legacy order managers, the legacy result store, experiment execution and walk-forward execution retain their existing entry points and cannot adopt this artifact as governed evidence.

Phase 5D.4 keeps canonical warehouse verification and execution reference objects at the execution boundary. Research comparisons use a logical candle digest, while the full report binds each physical seal. Strategy validation and decision callbacks receive a projected instrument view. The governed simulator shares its causal valuation mark rule with research replay and retains separate eligibility for execution.

Phase 1C.5G adds a local Global Datafeeds adapter in `market_data` and a diagnostic coordinator in `quality`. The adapter reuses instrument lookup, observed exchange sessions and the canonical candle contract. The coordinator uses bounded batches and a disposable SQLite index for cross-member duplicate detection, sorted fingerprints and pair comparison. The local CLI is read-only with respect to source files and the warehouse. Existing ingestion and publication gates remain separate.

### Phase 1C.5H.1 split and bonus research views

`reference_data.adjustments` uses the existing revisioned corporate-action ledger, exact factor functions and canonical raw candle contract. It selects a verified evidence snapshot for one instrument and decision, builds cumulative factors by effective date and returns separate immutable research values. The manifest records the input and derived observation digests and exact revision evidence. Its local write and verified read path is independent of the warehouse. Feature consumers require an explicit research adapter before using fractional adjusted share volume. Replay, portfolio accounting and operational approval paths retain their existing contracts.

### Phase 5D.6A local execution journal

The opt-in `backtesting.execution_journal` wraps the existing governed synthetic simulator, cash and owner-lot accounting, and loss monitor. A dedicated SQLite WAL database commits each typed command together with its execution and accounting receipt. Single-writer transactions, a committed head, unique event identities and chained digests bind ordering and custody. Exact retries return the prior receipt. A stale writer must recover its own fresh projection.

The simulator and loss monitor operate in a private, disposable projection. Recovery starts with flat accounting, rebuilds the simulator and the loss monitor from the pinned policies and reference inputs, and verifies the generated receipts against every committed event. A failed operation discards that projection. The SQLite execution journal is the recovery authority. The temporary loss database supplies the existing halt logic and has no independent commit authority. This design preserves consistent orders, reservations, fees, positions and halt state without distributing a commit across databases.

Uncertain submission identities persist as unresolved and latch a halt. The journal has no dispatch or resend capability. Existing protective exits can continue via subsequent eligible synthetic observations. Warehouse replay, strategy and research-runner orchestration, broker acknowledgments and reconciliation, and paper and live operation retain their existing boundaries.

### Phase 5D.6B synthetic broker reconciliation

A broker-bound mode of the durable synthetic journal consumes provider-independent account snapshots. The read-only synthetic adapter projects an independently executed test account into order, fill, position and funds evidence. The journal binds that evidence to a fixed account and stream and retains submission markers, report receipts and verified broker-to-local links. It validates common timestamps, pagination and complete order and fill history before treating any comparison as verified.

The bound journal requires verified evidence at the current decision cutoff before issuing new exposure. Ordinary observations in this mode match inventory-backed exits only. A missed entry or exit can be recovered by a separate journal command that replays retained causal observations through the existing simulator. The batch commits only if the generated fills and the full resulting account match the broker snapshot. A failed trial discards its private projection and leaves the committed discrepancy report and reservations intact. The existing halt and protection paths continue to govern matching. Neither the adapter nor the journal has a broker dispatch, resend or external account mutation route.

### Phase 5D.6C governed warehouse recovery

The existing synthetic warehouse runner accepts an optional `WarehouseDurability` binding. It uses the same SQLite event-log implementation as the local execution journal and the same accounting receipt collector. One local POSIX lease covers reconstruction, reconciliation, processing, and terminal publication for the journal path. The loss monitor stays inside the disposable execution projection.

A decision commits after matching, valuation, feature and strategy processing, and risk admission. On restart the runner verifies the exact sealed warehouse and reference inputs, recreates the strategies, features, simulator and accountant, and replays the committed prefix into private state. It compares every recovered receipt with the journal. The replay of the prefix publishes no new order actions or duplicate journal rows. Before advancing beyond it, the runner requires an independently supplied synthetic broker snapshot aligned with the recovered cutoff and validates cash, fees, inventory, reserves and order and fill links with the Phase 5D.6B comparator. A committed reconciliation report and a separate terminal artifact receipt make failures around both boundaries recoverable.

The opt-in path uses the existing built-in intent routing and trusted deterministic signal strategies. It requires local POSIX storage and the original dataset seal. Warehouse result schemas, normal non-durable replay and operational gates retain their existing interfaces.

### Phase 5D.6D verified execution checkpoints

The shared SQLite execution log can store a versioned state checkpoint at an already committed event. Creation uses a separate immediate transaction under the existing writer guard. A crash during checkpoint creation leaves the previously committed event and any earlier checkpoint intact. Original command and receipt rows remain the source of audit evidence.

The local execution journal restores the governed simulator and accountant from typed JSON, rebuilds equity and charge digests, and seeds a disposable loss monitor from its bound state and predecessor. It verifies the original chain and applies only commands after the checkpoint. The checkpoint can contain full ledger, equity and order histories. Restoration still reads the complete event chain, and payload size and memory can grow with historical state. A broker-bound journal with checkpoints uses a new reconciliation on recovery before allowing new exposure, including during explicit full-history fallback. A fresh missed-fill report can enter the existing verified recovery path. Working protective exits and latched halts retain their existing rules.

The sealed synthetic warehouse runner can write checkpoints at a configured decision interval under its existing process lease. It rebuilds the original prefix to recover exact strategy and recursive feature state, and compares the rebuilt economic and strategy evidence at the checkpoint. The checkpoint adds a verification boundary to warehouse recovery without skipping committed observations. Continuation still requires matching synthetic broker evidence.

### Phase 5D.8 durable recovery integrity

Local fast recovery validates committed commands and receipts through the checkpoint anchor. It matches the historical cash, position, fill, charge and order evidence to the restored projection and rebuilds fee accruals using the original fee policy. It also reconstructs the broker observation timeline from the committed prefix. Full-chain verification recomputes the economic transitions from genesis and compares every saved checkpoint at its sequence. Both paths retain the existing reconciliation gate.

Execution journals require WAL with full synchronous writes. The log checks that the database and any existing SQLite sidecars are single-link regular files and pins the database inode for the life of the handle. Immediate transactions and committed-head checks continue to fence local writers. Governed warehouse recovery also locks a single-link lease file and verifies ownership before processing or recording a decision. A completed journal rejects a supplied resume snapshot.

A durable warehouse run binds the strategy class, declared configuration and complete defining module source. Package source provenance covers in-package helpers. Imported external helpers and runtime closure values can still affect behaviour without changing those identities. Warehouse reconstruction verifies the outputs exercised by the retained decisions.

### v0.10.0 durable recovery release scope

The release covers local synthetic journals and the sealed synthetic governed warehouse runner. SQLite transactions and a POSIX lease provide local ownership. Cross-host fencing, distributed recovery, authenticated real-broker order and clearing evidence, reconciliation of venue corrections, and operator repair remain future integration work. The retained event chain and full-chain replay assume trusted filesystem custody.

Deterministic reconstruction remains sensitive to imported external helpers and runtime closure values. A candle establishes the evidence available at its recorded cutoff. It leaves execution ordering within the candle and venue liquidity unresolved. The synthetic release retains data licensing, real ingestion and archival, authoritative execution, paper trading and live execution gates.

### Phase 6A.1 offline operational health

`monitoring.health` evaluates a supplied synthetic evidence window at one explicit UTC cutoff. It reuses point-in-time exchange calendar revisions, the existing reconciliation report, and the loss admission derived from `LossState`. Synthetic recovery can supply its reconciliation and loss evidence through these same contracts. No separate financial state is maintained in monitoring. The input owns versioned policy thresholds and the inspector needs no application credentials or connectivity.

The evaluation recommends blocking new exposure when any required check fails to establish healthy operation or the verified market is outside a continuous trading segment. The result has no authority to submit orders, alter halts or approve exits. Existing independent inventory, execution, risk and reconciliation rules govern protective exits. The local configuration `health-check` and synthetic evidence `health-inspect` remain separate commands.

### Phase 6A.2 persistent operational alerts

The alert store projects the Phase 6A.1 evaluator into local incidents. The SQLite adapter follows the existing operational storage pattern of WAL, full synchronization and immediate transactions, with a separate schema for alert custody. Incident updates, lifecycle events and pending notification records commit together. A separate transaction claims a delivery attempt before the sink is called. A failed or interrupted attempt leaves the original incident and event history durable. Retries reuse the notification ID. A sink should deduplicate by that ID because a crash after delivery can leave the result uncertain.

Alert operations accept synthetic input only. Storage, inspection and delivery use an allowlisted envelope of typed check and reason codes, timestamps and digests. Raw health evidence, broker account identifiers, credentials and exception messages stay outside the envelope. Delivery uses a synthetic sink and has no external transport. Acknowledgment records operator review within the alert store. Resolution requires a newer verified check. Trading controls, emergency halts and reconciliation remain independently governed.

### Phase 6A.3 operational safeguards in durable warehouse execution

The opt-in `WarehouseDurability.operational` profile binds the synthetic heartbeat and independent broker snapshot tape and its health policy into the warehouse journal settings. The collector ages the oldest required instrument's accepted observed M1 mark, the synthetic worker's progress pulse and the broker account cutoff. Reconciliation uses the existing full-account comparator against a previously committed local cutoff. A current-cutoff snapshot waits until there is a matching committed local projection. Broker comparison validates snapshot age at observed receipt. The operational policy separately limits its use in later decisions. The primary journal head check provides persistence evidence and the existing loss monitor supplies risk evidence.

The runner checks readiness before matching pending BUYs and again before admitting new BUY proposals. A pre-match failure cancels working entries through the existing lifecycle and disables BUY matching even if cancellation fails. Fresh evidence may permit a later proposal to enter ordinary independent risk admission. An unavailable primary journal stops continuation because it cannot durably recognize fills. When primary custody is intact, an operational block leaves eligible protective and emergency exits under their existing rules.

Matching and admission reports commit in the decision receipt. The alert store projects committed receipts by execution sequence and can catch up by replaying them on restart. A secondary store or synthetic delivery failure cannot authorize a BUY or erase primary evidence. That projection is local and separate from the journal transaction. A primary custody failure is projected separately when the alert store is available. Existing warehouse recovery still requires a verified synthetic broker snapshot before continuation and retains its source-binding rules. Direct local journals and other replay runners have no new operational mode.

### Phase 6A.3B contiguous alert projection recovery

Project each verified committed journal sequence into the alert store, with resume and completion records advancing the cursor without producing health alerts. A failed secondary write leaves the cursor at the last successful transaction. Later writes cannot cross the gap. Restart replays the committed prefix in order and reattempts the missing projection before projecting later events. The primary journal, risk decisions and financial reconciliation remain independent of the secondary write.

Decision cutoffs order alert projection. The separate alert action clock may advance for delivery or acknowledgment while projection is behind. That clock does not prevent backfill from applying the original journal cutoff. The status command reads reports, progress and incident state in one read transaction.

### v0.11.0 synthetic monitoring release boundary

The independent Phase 6A.4 audit returned GO for Phase 6A.1–6A.3B with 719 offline tests and 39 focused tests passing, and zero Critical, High or Medium findings. Release preparation addressed the Low alert database hardlink finding using the journal and lease convention of single-link regular files. The separate alert database and SQLite sidecars are checked at startup and before opening the projection store.

A heartbeat contradiction remains in the retained evidence until a pulse advances both the accepted anchor's sequence and event time, with the event no later than receipt. Identical retries do not make a pulse newer. Admission requires that replacement evidence to be verified, healthy, and fresh, and all other readiness and risk gates still apply. Invalid legacy projection cursors require a fresh alert store rebuilt from a verified primary journal using compatible replay. Preserve the old alert store for incident history.


### Phase 8A.1 loopback inspection boundary

The optional FastAPI factory takes validated research settings and the path of an existing synthetic alert projection. It returns a smaller set of typed status and alert responses through a read-only monitoring port. The CLI binds Uvicorn to a loopback address, disables proxy-header processing and WebSockets, and the application checks the peer, Host and browser Origin. This is a same-host trust boundary. Remote service authentication and deployment require a later review.

The alert reader opens SQLite with `mode=ro` and `query_only`. SQLite may use WAL shared-memory coordination to read a current snapshot. The reader has no store creation, migration or lifecycle mutation capability. API advice describes projected evidence and has no authority over order admission, protective exits or operator actions. The isolated application import loads no execution runner, broker or ingestion transport, or model registry. [Response contracts](DATA_CONTRACTS.md#phase-8a1-local-read-only-api-100)



### Phase 8A.2 historical inspection boundary

The existing application factory adds GET routes for warehouse snapshots and candles, persisted quality revisions, archived reference records and ingestion operations. It uses storage, quality, reference and ingestion reader capabilities. API imports load local job contracts and SQLite readers without loading ingestion transport or orchestration adapters. Every source is chosen by validated startup configuration. HTTP requests supply typed identifiers and ranges only.

Readers use SQLite `mode=ro`, `query_only`, a short timeout and existing-schema checks. WAL coordination may use SQLite sidecars. Store content, schemas and application lockfiles are unchanged. Report paths are confined to the expected revision tree; candle paths must match their catalog layout and checksums. DuckDB scans bounded local manifests in memory with one thread and disk spilling disabled. API response models expose selected identifiers, timestamps, hashes, status codes and metrics and exclude free-form provider, worker and filesystem evidence.

The inspection API reports evidence scope and per-purpose readiness without permitting publication, ingestion or execution. Existing governance decides policy and permission. Readiness depends on checksummed artifacts bound to the currently verified dataset and reference snapshot. Real provider acquisition and validation continue separately. [Response contracts](DATA_CONTRACTS.md#phase-8a2-historical-inspection-api-100)

### Phase 8A.3 research and model inspection boundary

The loopback-only FastAPI app adds 18 GET routes covering persisted backtest runs, equity/drawdown history, trades/costs, execution/protection diagnostics, analytics reports and benchmarks, optimization experiments and Pareto fronts, walk-forward folds and parameter stability, and registered model metadata and opaque-checksum verification.

New read-only capabilities (`BacktestRunReader`, `ReportReader`, `ExperimentRegistryReader`, `WalkRegistryReader`, `ModelRegistryReader`) open SQLite with `mode=ro`, `query_only`, and `trusted_schema=OFF` without directory creation, migrations, or advisory locks. `ModelRegistryReader` validates `selection.json`, `result.json`, and `model.pkl` byte limits and SHA-256 digests without importing `pickle`, `sklearn`, `joblib`, `trainer`, or `inference`. `api.app` loads research and reader modules lazily so app startup imports zero research, ML, execution-runner, or engine code. All routes are strictly GET-only and preserve exact `Decimal` string precision, explicit metric unavailability, synthetic vs. authoritative provenance, and holdout withholding. [Response contracts](DATA_CONTRACTS.md#phase-8a3-research-and-model-inspection-api-100)

### Phase 8A.4 local read-only dashboard boundary

The frontend under `dashboard/` is a standalone React 19 + TypeScript (strict) + Vite + TanStack Query + Tailwind CSS + Lightweight Charts application consuming all 42 `GET`-only endpoints via OpenAPI-generated TypeScript contracts (`dashboard/openapi.json` → `dashboard/src/api/schema.d.ts`). No backend business logic, analytics calculation, or execution/mutation control is duplicated or exposed in the UI.

In development, the Vite proxy binds strictly to `127.0.0.1:5173`, forwards `/api` to `http://127.0.0.1:8000` (overridable via `QUANTEDGE_API_URL`, strictly validated by `dashboard/proxySecurity.ts` to allow only `http://` loopback targets `127.0.0.1`, `[::1]`, or `localhost` without credentials, paths, queries, or fragments), sets `changeOrigin: true`, `cors: false`, and `followRedirects: false`. A pre-proxy Vite middleware rejects foreign/malformed/`null` `Origin` headers, `Host`/`Origin` mismatches, invalid hosts, and cross-site/`same-site` Fetch Metadata (`Sec-Fetch-Site`) with HTTP `403` before forwarding; only validated exact-host same-origin calls strip `Origin` for FastAPI's `loopback_only` middleware. FastAPI also rejects `Sec-Fetch-Site` values outside `{"same-origin", "none"}`.

Heavy read-only endpoints (`/candles`, dataset manifest verification, `/readiness`, `/equity`, `/pareto`, `/stability`, and `/models/{id}/verification`) share a non-blocking `HeavyOpLimiter` (`src/quantedge/api/admission.py`, default `max_concurrent=2`), failing fast with HTTP `503 {"error": "server_busy"}` on saturation so lightweight status/monitoring routes remain responsive. Model verification streams `model.pkl` in 64 KiB chunks without full-file buffering. Equity pagination supports `offset <= 1,000,000` using column-pruned running-peak scans and explicit `has_more`, `truncated`, and `integrity_check` metadata. Monetary and metric text values are formatted directly from exact JSON `Decimal` strings (`dashboard/src/lib/format.ts`); floating-point conversion (`toChartNumber`) is isolated strictly to chart coordinate plotting. ML artifact checksum verification is triggered only on explicit operator click (`enabled: false`, `staleTime: Infinity`) and never polled.
