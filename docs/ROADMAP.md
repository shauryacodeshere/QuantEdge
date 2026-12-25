# QuantEdge — Development Roadmap

Each phase ends with explicit verification gates. No phase advances into live trading without completing prior safety and statistical gates.

---

## Phase 0: Architecture and Project Foundation *(Complete, `v0.1.0`)*
- Repository structure, modular boundaries, and `AGENTS.md` governance rules.
- Permanent documentation (`PROJECT_SPEC`, `ARCHITECTURE`, `DATA_CONTRACTS`, `DESIGN_DECISIONS`, `RESEARCH_METHODOLOGY`, `RISK_POLICY`, `TESTING_POLICY`, `ROADMAP`, `PROGRESS`) including multi-instrument derivatives readiness.
- Minimal `quantedge.core` implementation: Pydantic config validation, `.env` loading, fail-closed `ExecutionMode` (default `research`, `live` blocked), secret-safe structured logging, and CLI (`version`, `health-check`).
- Tooling: `uv`, `pytest`, `ruff`, `mypy` (strict).

## Phase 1: Canonical Contracts & Market Data Infrastructure (Cash Equities + Indices)
- **Phase 1A & 1A.1 *(Complete, v0.2.0)*:** Canonical Pydantic/Polars contracts in `market_data` (`Instrument`, `InstrumentSpecification`, `InstrumentRegistry`, `SessionSchedule`, `ExchangeCalendar`, `CANDLE_POLARS_SCHEMA`, vectorized validator, `O(N)` aggregator), `Int64 * 10_000` encoding (`ADR-012`), and minimal Parquet/DuckDB POC.
- **Phase 1B (1B.1 & 1B.2) *(Complete, `v0.3.0`)*:**
  - *1B.1 & Pre-Auth Security Patch:* Provider-independent `ingestion` ports (`HistoricalDataProvider`, range-aware `ProviderSymbolResolver`), `MultiWindowRateLimiter` (Standard & Prime), FYERS v3 manual OAuth auth (`getpass` hidden redirect input, `0600` persisted single-use expiring CSRF `state` + daily token store), read-only `httpx` REST client & normalizer (`AdjustmentStatus.UNVERIFIED`), and bounded `CoverageProbe`.
  - *1B.2 Empirical Verification:* Executed bounded 24-attempt read-only FYERS probe (`RELIANCE`, `TCS`, `HDFCBANK`, `SBIN`, `INFY`, `NIFTY50`), confirming bar-open UTC `1m` timestamps, midnight-UTC `1d` alignment (`ADR-017`), `15:30–15:39 IST` post-close bars, ~365-day Standard `1m` lookback cutoff (`HTTP 422 / -50`), 3y+ `1d` coverage, index null volume, and retroactive 1:1 bonus adjustment (`RELIANCE` 2024, `HDFCBANK` 2025).
- **Phase 1C *(External licensing, reference data and real pilot pending)*:**
  - *1C.1 *(Complete)*:* Historical data warehouse architecture & storage foundation (`Bronze`/`Silver`/`Gold`/`Quarantine`/`Staging` layers, `BLAKE2b` bucketed monthly/yearly partitioning, SQLite `WAL` single-writer catalog schema `1.1.0`, `BUILDING`/`SEALED` lifecycle, batch-atomic publication, integrity-aware DuckDB querying).
  - *1C.2 *(Complete)*:* Resumable historical ingestion orchestration (deterministic `IngestionPlanner`, `SQLiteJobStore` + lease recovery in `ingestion_ops.sqlite`, cross-process `PersistentSQLiteRateLimiter` with rollback guard, secret-free revision-preserving Bronze archival + non-destructive `1.2.0` catalog migration, crash-reconciling `IngestionOrchestrator`, and offline CLI commands).
  - *1C.3 *(Complete — Synthetic Fixtures Only)*:* Historical reference data & point-in-time integrity (`reference_data` module + `reference_data.sqlite` schema `1.0.0`, multi-segment/revisioned `ExchangeCalendar` distinguishing closed vs missing dates, strict gate on FYERS daily fallback & post-close tagging, exact `Fraction`/`Decimal` `CorporateActionLedger`, point-in-time `HistoricalConstituentRegistry`, `InstrumentLifecycleEvent` states, external governance defaults & 5-item acquisition checklist, pre-publish lease fence fix, and offline `ref-*` CLI commands).
  - *1C.4 *(Complete — Synthetic Fixtures Only)*:* Data quality, coverage reconciliation & research readiness (`quality` package, `SuspensionPolicy.EXCLUDE` splitting, point-in-time revision lookup fixes, expected-coverage & bounded DuckDB reconciler, evidence-based `MissingIntervalDiagnostic` + 5-tier `ResearchReadinessAssessment`, SHA-256 `QualityReportStore`, prioritized acquisition roadmap, 1M-row reconciliation benchmark, and offline `quality-*` CLI commands).
  - *1C.5A *(Complete — Synthetic & Mocked Fixtures Only)*:* Bounded-memory Silver Parquet compaction into lineage-linked immutable destination snapshots with DuckDB logical equivalence verification, offline `warehouse-compact-*` & `pilot-*` CLI workflows, 8-item FYERS written governance checklist, configuration-driven 20-day pilot spec (`configs/pilot_fyers_standard.toml`), mocked 20-session end-to-end rehearsal (`rehearse_controlled_pilot`), and ~1M-row compaction benchmark (`scripts/benchmark_compaction.py`).
  - *1C.5B *(Open — Pending Owner Approval & Written FYERS Clarifications)*:* Authoritative external NSE calendar (`2021–2025` circulars + amendments/special sessions), corporate-action/constituent/delisting archive acquisition, written FYERS licensing & retention sign-off, and gated bounded 20-day pilot execution.
    - **1C.5B.1 complete** — Scoped FYERS written findings, historical capability metadata, provider-adjusted OHLCV, and evidence-based CAS classification. External reference acquisition and real pilot approval remain pending.
  - *1C.5C *(Open — Pending 1C.5B)*:* Post-pilot reconciliation, full multi-symbol historical buildout under verified licenses, and readiness promotion.

## Phase 2: Event-Driven Backtesting, Portfolio Accounting & Baseline Strategies
- **Phase 2A *(Complete — Synthetic Replay Foundation, `v0.3.0`)*:** Event-driven backtesting architecture (`strategies`, `portfolio` `OrderIntent` proposal contracts, `backtesting`), monotonic `SimulationClock` with same-bar-open look-ahead prevention, time-bounded `StrategyContext`, DuckDB streaming chronological warehouse replay, synthetic vs authoritative research gates, deterministic `result_fingerprint_sha256`, offline `backtest-*` CLI commands, and ~1M-row replay benchmark (`scripts/benchmark_backtest_replay.py`).
- **Phase 2B *(Complete — Order Lifecycle & Causal OHLC Execution Simulation, Synthetic Data, `v0.3.0`)*:** Fail-closed `OrderStateMachine`, immutable `SimulatedOrder`/`FillRecord`/`OrderAuditEvent`/`ExecutionReport` contracts, `MARKET`/`LIMIT`/`STOP_MARKET`/`STOP_LIMIT` & `DAY`/`IOC` simulation under `STRICT_FULL_BAR_AFTER_ELIGIBILITY`, opening-gap & ambiguous intrabar resolution (`CONSERVATIVE_ADVERSE_FIRST` / `SKIP_AMBIGUOUS` / `OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC`), `Decimal` tick-aligned slippage models (`Zero`/`FixedBps`/`TickBased`), shared `BarLiquidityAllocator` caps, equity-only/non-short/tick/lot/session gates, and offline `backtest-simulate-orders` CLI command.
- **Phase 2C *(Owner-approved — Portfolio Accounting & Transaction Costs, Synthetic Data, `v0.4.0`)*:** INR `Decimal` `CashLedger` (pre-trade cash reservations, T+1/80%/immediate sale-proceeds availability, overdraft prevention), `PositionLedger` (long-only weighted-average cost basis, immutable `AcquisitionLot`s, pro-rata acquisition fee allocation with exact closing reconciliation), versioned/effective-dated `TransactionCostEngine` (`SYNTHETIC_TEST` vs `VERIFIED`, incremental order brokerage caps, once-per-instrument-day DP charges, GST exclusion rules, zero slippage double-counting), `PortfolioAccountant` atomic multi-ledger commits/rollback (`REJECT_FILL`/`REDUCE_QUANTITY_TO_AVAILABLE`), MTM equity snapshots, causal `PortfolioView` on `StrategyContext`, `SizedSyntheticIntentProposer`, held-position unsupported corporate-action `ex_date` blocking, reproducible `accounting_fingerprint_sha256`, offline `portfolio-*` CLI commands, and ~1M-candle Phase 2B vs Phase 2C benchmark.
- **Phase 2D (complete)** — Read-only performance analytics, offline benchmark attribution and reproducible reports over complete synthetic backtests.
- **Phase 2E (complete at v0.5.0)** — Owner-approved synthetic research verification, including causal session closes, replay evidence integrity, open-episode attribution and delayed-bar ordering.

## Phase 3: Quantitative Research & Statistical Validation Framework
- **Phase 3A (implemented, pending owner review)** — Point-in-time feature contracts, bounded causal rolling computation, replay consumption, output schema and provenance.
- Implement `research` workflow orchestration: chronological splits, expanding/rolling walk-forward validation, purging/embargo, parameter perturbation sweeps, Monte Carlo bootstrap, and `ExperimentMetadata` tracking.
- Enforce untouched holdout governance and Deflated Sharpe / multiple-testing diagnostics.
- Revisit **FYERS Automate** (`docs/RESEARCH_METHODOLOGY.md`) as a non-authoritative idea reference for intraday/cross-sectional cash-equity strategies (ORP, gap patterns, cross-sectional momentum, Nifty 500 top-gainers, MFI/ROC/ATR/MACD/regression), validating every candidate strictly out-of-sample after NSE costs.

- **Phase 3D.3B (owner-approved synthetic research checkpoint, v0.6.0)** — Verified seven-strategy replay, analytics and execution diagnostics on a common synthetic snapshot.

- **Phase 3E.1** — Offline experiment tracking, discrete search, resumable sequential replay and Pareto evaluation. Synthetic infrastructure validation precedes any substantive optimization.

## Next priority: Real-data permissions, reference evidence and controlled pilot

- Close Phase 1C.5B and 1C.5C before substantive strategy optimization. Resolve private VPS permission, derived-model use across brokers, and remaining retention scope. Upstox and NSE enquiries remain pending. Identify an authorized raw historical execution-price source and a separately authorized paper-trading data source. Keep provider-adjusted OHLCV limited to research purposes supported by its adjustment and revision evidence.
- Acquire verified exchange calendars and amendments, instrument lifecycle histories, corporate actions and historical constituents. Bind them to point-in-time reference snapshots and validate completeness, availability and licensing. Run the bounded real-data pilot only after its existing owner and operational gates, then reconcile coverage, causal availability and replay eligibility.
- Investigate licensed historical and real-time news, official announcements and revision coverage alongside the market-data dependency review. Record rights and archive limitations before any acquisition. Resolve whether available execution evidence can substantiate protection latency, gaps, intrabar ordering and fill assumptions.

## Phase 4: Quantitative Models and News and Event Intelligence

- **4A Quantitative models.** Establish a quantitative-only baseline for regime, post-cost expectancy and calibrated probability models. Require chronological evaluation, purging and embargo where applicable, and untouched holdout governance after real-data prerequisites pass.
- **4B News and event acquisition.** Validate source rights, historical availability, real-time coverage, retention and content redistribution for financial news, official exchange filings and corporate announcements. Only authorized sources advance to provider-independent acquisition and revision tracking.
- **4C Point-in-time sentiment and event features.** Resolve securities, issuers, sectors and macro entities as of the event, deduplicate source and revision records, classify events and evaluate extraction methods. FinBERT and LLM-based extraction are candidates. Preserve score provenance, coverage and missingness.
- **4D Combined models and ablations.** Compare quantitative-only and sentiment-enhanced models on identical eligible samples, costs and holdouts. Test incremental value, calibration and data-dependency failure paths. Independent risk controls own event-driven exposure restrictions.

## Phase 5: Independent Risk Management & Operational Safety
- **v0.8.0 scoped checkpoint.** Phase 5A–5D.1D independently verified for synthetic risk and governed local delivery research. Phase 5D.1E issued a conditional go for that scope. See the [execution matrix](RISK_EXECUTION_MATRIX.md).
- **Open follow-up.** Resolve delayed closing observations and session handling (F6), persistent recovery and integration (F8), and activation latency and intrabar uncertainty (F9). Non-IOC reservation surplus is tracked separately. Owner-selective accounting remains Phase 5D.2B.
- Harden `risk` as an independent pre-trade and portfolio gatekeeper: daily loss limits, drawdown circuit breakers, liquidity/spread checks, duplicate-order guards, stale-data rejection, and persistent emergency kill switch.
- Implement full failure-recovery and fail-closed test suites (`TESTING_POLICY.md`).

## Phase 6: Paper Trading, Broker Adapter & Monitoring
- **6A.1 Offline operational health foundation.** Evaluate supplied synthetic evidence, enforce source-clock freshness and point-in-time exchange schedules, and report recommendations for blocking new exposure. Later Phase 6 work owns continuous collection, reporting and authorized adapter integration.
- **6A.2 Persistent synthetic alert management.** Record incident lifecycle events, provide offline inspection and exercise delivery through a synthetic sink. External notification adapters remain future work.
- **6A.3 Synthetic operational safeguards.** Gate pending BUY matching and new BUY admission in the opt-in durable governed warehouse runner using causal health evidence. Journal the verdicts and project them into persistent alerts. External collectors, live operation and broader runner integration remain separate.
- **6A.3B Alert projection recovery.** Enforce a contiguous committed journal cursor and replay failed secondary writes in order.
- Implement `execution` OMS (order state machine, idempotency, reconciliation) with a live-feed `paper` simulator.
- Require a separately authorized paper-trading data source and validate rights before adapter selection. FYERS has explicitly denied paper and virtual trading use.
- Implement `monitoring` alerts, feed-staleness detection, and automated daily reporting.

## Phase 7: Derivatives Data, Options/Futures Research & Portfolio Greeks
- Extend `ingestion` and `storage` for historical & expired NSE F&O contracts, point-in-time option chains, open interest, implied volatility, and option Greeks.
- Implement futures rollover mechanics, multi-leg option `Strategy`/`OrderIntent` execution modeling, SPAN/exposure margin tracking, portfolio Greeks risk limits, and NSE F&O expiry/settlement rules.

## Phase 8: Web Dashboard, Operational Database & Conditional Live Deployment
- **Phase 8A.1 — Minimal Read-Only API Foundation.** Optional loopback-only FastAPI serves synthetic system and monitoring status and paginated alerts through existing SQLite readers.
- **Phase 8A.2 — Read-Only Historical Data API.** Inspect warehouse, quality, reference and ingestion evidence through existing local stores. Authorized vendor acquisition and real-history validation remain pending.
- **Deferred Phase 8 work** includes the React + TypeScript private dashboard (`dashboard`), PostgreSQL operational persistence, Docker (`deployment`), authenticated remote serving, broader APIs, and any separately authorized operator controls.
- **Conditional Live Gate:** Only after owner approval of risk thresholds, successful paper-trading validation, and full reconciliation/kill-switch verification may `live` mode be unlocked with micro-capital staging.

Phase 3F.1 provides exploratory synthetic walk-forward validation. Phase 3E.2 real-data optimization and Phase 3F.2 authoritative out-of-sample evaluation remain pending. Their prerequisites include real-data licensing and acquisition, point-in-time reference data, protection latency and execution realism, and review of uniform random subset sampling and orphaned experiment artifact reconciliation.

#### Phase 4A quantitative modeling sequence

- **4A.1A** — Point-in-time ML datasets and financial labels.
- **4A.1B** — Preprocessing, training and evaluation infrastructure fitted on permitted training data.
- **4A.1C** — Model registry and inference contracts.
- **4A.2** — Quantitative ML research on approved real data after data governance, reference coverage, execution realism and research-validation prerequisites are met.

Phase 4A.1B adds bounded synthetic preprocessing, training and evaluation. Intraday ML datasets, corporate-action handling, execution-aware targets, approved real-data acquisition, ML walk-forward, probability calibration, registry and inference, stronger holdout access controls and replay-based financial evaluation remain pending.

Phase 4A.1C adds the synthetic research registry and point-in-time test inference. Approved real data, intraday and corporate-action-aware datasets, execution-aware labels, ML walk-forward, calibration, stronger holdout controls, monitoring and retraining, replay-based financial evaluation, news and sentiment integration, and independent risk controls remain pending.

Phase 1C.5D shifts immediate work to [real-data acquisition readiness](PROVIDER_READINESS.md), authorized sample evidence and a controlled candle-pilot decision. Upstox and NSE enquiries remain pending. Obtain licensed raw execution prices, point-in-time reference evidence and explicit publication approval before substantive real-market validation. Additional synthetic strategy and ML development remains behind these priorities.

## Acquisition-first sequence after Phase 1C.5D

1. Validate authorized samples and run the controlled 20-session pilot on RELIANCE, TCS, HDFCBANK, SBIN, INFY and Nifty50 using one-minute and daily candles. Use it to verify data quality and ingestion readiness.
2. Expand to one year of Nifty50 history using historical membership, then to five or more years. Prefer coverage from 2017 onward. Expand to Nifty500 where permissions, reference evidence and coverage make it feasible.
3. Begin substantive strategy research after securing licensed raw execution prices and point-in-time calendars, lifecycle and corporate-action data and historical constituents. Follow the [research methodology](RESEARCH_METHODOLOGY.md), including licensed forward testing and the untouched holdout.

Provider-independent risk infrastructure can advance while provider responses are pending. Prioritize actual acquisition and validation once authorized samples and adequate permissions arrive. Defer unnecessary synthetic strategy and ML expansion. Provider selection and procurement remain open.

Phases 5A.1 and 5A.2 establish independent pre-trade checks, sizing and aggregate exposure limits on an opt-in backtest admission path. Mandatory coverage of all order paths, concurrent admission and revalidation after fills or state changes remain pending.

### Provider readiness after Phase 1C.5E

- **1C.5E complete.** Reproduced the Global Datafeeds spot-index samples locally. Formal licensing, equity samples and pricing, and verified historical reference records remain open. Provider selection and the pilot remain pending. [Evidence and comparison](PROVIDER_READINESS.md)
- **1C.5F.1 feasibility and evidence design complete.** Forward and inverse models, rounding ambiguity, evidence requirements and pilot gates are documented. [FYERS reconstruction feasibility](FYERS_RECONSTRUCTION_FEASIBILITY.md)
- **1C.5F.2 empirical validation pending.** Require scoped written permissions, independently licensed raw equity controls, verified point-in-time corporate actions and historical calendars and tick schedules before the bounded pilot. Require distinct daily and minute verification. Execution use remains gated.

### Phase 5D.2A scoped governance

F6 is fixed in the opt-in local governed path. F9 is partially addressed, with minute-bar uncertainty remaining. F8 remains open. Phase 5D.2B retains owner-selective lot accounting as a separate task. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### Phase 5D.2B scoped governance

F4 is fixed for opt-in local causal governed delivery with explicit owner-selective FIFO. Same-owner scale-ins remain gated. F8 and minute-bar F9 limitations stay open. Cross-owner emergency liquidation requires separate Phase 5D.2C coordination and reconciliation. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### Phase 5D.2C scoped governance

Local synthetic governed intraday research supports owner-specific square-off, scoped emergency reduction and explicit residual exposure reporting with rollover blocked. Phase 5D.2D remains separate. F8 retains the durable recovery and broker integration requirements. F9 retains minute-bar uncertainty. Real-data licensing, reference evidence and authoritative execution remain prerequisites for any broader evaluation.

### Phase 5D.2D scoped warehouse integration

The synthetic warehouse runner exercises verified governed delivery and intraday research, explicit emergency inputs, independent risk admission and matching-time revalidation. The Phase 5D.3 audit should review this boundary and terminal failure interpretation. Governed managed strategy, experiment and walk-forward integration, authoritative data and execution authorization, durable recovery and broker reconciliation remain separate. F8 remains open and minute-bar F9 limitations remain partial.

### Phase 5D.4 audit remediation

The synthetic research path now separates logical and physical identity, shares the governed close evidence policy and exposes point-in-time strategy metadata. The targeted independent re-audit covers M1–M3 for the v0.9.0 synthetic scope. L1 and L2 retain their documented behavior. F8 remains open and F9 remains partial. Existing operational gates remain in force.

### Phase 1C.5G local Global Datafeeds sample foundation

Use the local adapter to assess eligible sample evidence and separate declared-unadjusted and adjusted candidate streams. Formal data rights, exchange authenticity, original observation availability, verified reference and action data, and authoritative warehouse publication remain separate prerequisites. Corporate-action adjustment and acquisition require their own review. [Provider evidence and commands](PROVIDER_READINESS.md)


### v0.9.0 verified synthetic research and governed execution

Phase 5D.5 verified the governed warehouse and owner-selective intraday and delivery paths within the synthetic scope. The released engineering scope includes local Global Datafeeds sample ingestion, point-in-time split and bonus research views, and independent historical OHLCV reconciliation. Daily agreement leaves minute-level accuracy unevaluated. [Progress and verification](PROGRESS.md)

Prioritize licensed independent raw equity data, provider-specific archival and processing permissions, and point-in-time exchange calendars, instrument lifecycles, corporate actions and historical constituents. Upstox and NSE responses remain pending. FYERS adjusted history and broker-use restrictions remain in force. Global Datafeeds sample inspection provides evidence for provider evaluation. Formal licensing, equity authenticity, historical timing and reference coverage remain open. Real ingestion, archival, authoritative execution, paper trading and live execution remain gated. [Provider readiness](PROVIDER_READINESS.md)

F8 leaves durable execution recovery and broker reconciliation open. F9 retains protection latency, intrabar sequencing and uncertain liquidity. Managed strategy, experiment and walk-forward adoption of the governed warehouse path remain separate. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### v0.10.0 verified synthetic durable execution recovery

Phases 5D.6A–5D.8 provide transactional local execution journaling, synthetic broker reconciliation, governed warehouse resume, verified checkpoints and full-chain audits. The Phase 5D.9 independent audit returned GO for sealed synthetic research. Real-broker reconciliation and authoritative historical execution remain outside the approved scope. [Progress and verification](PROGRESS.md)

F8 work continues with authenticated real-broker evidence, replay and correction handling, clearing and operator reconciliation, and coordinated distributed recovery with cross-host ownership and fencing. Coverage of managed strategies, experiments and walk-forward runners remains separate. Strategy provenance covers the defining module and declared configuration. Imported external helpers and runtime closure values remain a verification limitation. F9 retains activation latency, minute-bar execution ordering and uncertain liquidity.

Licensed independent raw history and verified point-in-time reference evidence remain prerequisites for authoritative evaluation. Confirm provider-specific archival, retention, processing and intended trading permissions before acquisition or deployment. FYERS paper, private real-time forward-testing and cross-broker restrictions remain in force. Global Datafeeds licensing and authenticity remain unresolved, and Upstox and NSE enquiries remain pending. Real ingestion and archival, authoritative execution, paper trading and live execution remain gated. [Provider readiness](PROVIDER_READINESS.md) · [Execution matrix](RISK_EXECUTION_MATRIX.md)

### v0.11.0 verified synthetic operational monitoring and safeguards

Phase 6A.4 independently approved the synthetic Phase 6A.1–6A.3B checkpoint. The release includes causal health assessment, durable alert management, readiness gates for governed warehouse BUYs and contiguous alert recovery. Continuous external collection, real broker connectivity, external notifications, authoritative execution, paper trading and live trading remain gated. [Audit and verification](PROGRESS.md)

### Phase 8A — Read-Only Local API and Research Dashboard *(Offline Slice of Phase 8)*

- **8A.1 *(Complete)*:** Optional `api` extra, loopback-only `quantedge api-serve`, system/monitoring/alert GET endpoints.
- **8A.2 *(Complete)*:** 20 GET endpoints for warehouse, quality, reference data, and ingestion ops.
- **8A.3 *(Complete)*:** 18 GET endpoints for backtests, equity/drawdown, trades/costs, execution/protection diagnostics, analytics reports/benchmarks, optimization experiments/Pareto, walk-forward folds/stability, and synthetic ML model metadata/opaque-checksum verification.
- **8A.4 *(Complete — Local Offline Verified)*:** React 19 + TypeScript + Vite + TanStack Query + Tailwind CSS + Lightweight Charts read-only dashboard (`dashboard/`) consuming all 42 GET endpoints via OpenAPI-generated TypeScript contracts and a strict loopback Vite proxy (zero CORS weakening, zero execution controls).
- **8A.5 & 8A.5B *(Complete — v0.12.0 Released, Scoped GO)*:** Independent audit & remediation resolved `H1`–`H3`, `M1`–`M4`, and `L1`–`L6` (exact `Host`/`Origin` pairing + `Sec-Fetch-Site` + loopback target validation, 64 KiB streaming model checksums, column-pruned deep equity pagination up to `1,000,000`, shared `HeavyOpLimiter` + Pareto/stability bounds, corrupt run isolation, `vitest@5.1.2` + `jsdom@29.1.1` with 0 npm audit advisories, byte-reproducible OpenAPI, favicon, exact `%` formatting & tooltip truncation). Remote auth, PostgreSQL, Docker, external data acquisition, and execution remain deferred.
