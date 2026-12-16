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
- Implement `execution` OMS (order state machine, idempotency, reconciliation) with a live-feed `paper` simulator.
- Require a separately authorized paper-trading data source and validate rights before adapter selection. FYERS has explicitly denied paper and virtual trading use.
- Implement `monitoring` alerts, feed-staleness detection, and automated daily reporting.

## Phase 7: Derivatives Data, Options/Futures Research & Portfolio Greeks
- Extend `ingestion` and `storage` for historical & expired NSE F&O contracts, point-in-time option chains, open interest, implied volatility, and option Greeks.
- Implement futures rollover mechanics, multi-leg option `Strategy`/`OrderIntent` execution modeling, SPAN/exposure margin tracking, portfolio Greeks risk limits, and NSE F&O expiry/settlement rules.

## Phase 8: Web Dashboard, Operational Database & Conditional Live Deployment
- Add PostgreSQL operational persistence, FastAPI backend (`api`), React + TypeScript private dashboard (`dashboard`), and Docker deployment configs (`deployment`).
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
