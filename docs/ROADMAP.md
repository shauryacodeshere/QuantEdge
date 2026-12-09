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
- **Phase 1C *(Next — Pending Owner Approval)*:** Production historical data warehouse, regular-session (`09:15–15:30 IST`) vs post-close quarantine policy, persistent cross-process rate-limit quota ledger, verified NSE holiday & special-session calendars, dividend/corporate-action verification, survivorship-free Nifty 50/500 constituent & delisting history, and FYERS data licensing confirmation.

## Phase 2: Event-Driven Backtesting, Portfolio Accounting & Baseline Strategies
- Implement `features` (Polars/NumPy point-in-time indicator engine with truncated-history anti-leakage tests).
- Implement `portfolio` (`Decimal` cash/position/PnL ledger) and basic pre-trade `risk` gate for backtesting.
- Implement `backtesting` event-driven simulator with NSE cash transaction cost model (brokerage, STT, exchange fees, SEBI fee, stamp duty, GST, slippage).
- Implement `analytics` (net Sharpe, Sortino, drawdown, turnover, expectancy) and 1–2 simple benchmark/baseline strategies.

## Phase 3: Quantitative Research & Statistical Validation Framework
- Implement `research` workflow orchestration: chronological splits, expanding/rolling walk-forward validation, purging/embargo, parameter perturbation sweeps, Monte Carlo bootstrap, and `ExperimentMetadata` tracking.
- Enforce untouched holdout governance and Deflated Sharpe / multiple-testing diagnostics.
- Revisit **FYERS Automate** (`docs/RESEARCH_METHODOLOGY.md`) as a non-authoritative idea reference for intraday/cross-sectional cash-equity strategies (ORP, gap patterns, cross-sectional momentum, Nifty 500 top-gainers, MFI/ROC/ATR/MACD/regression), validating every candidate strictly out-of-sample after NSE costs.

## Phase 4: Statistical, ML & Market Regime Models
- Implement `models`: market regime classifiers (volatility/trend regimes), trade probability estimation, and post-cost expectancy models.
- Strictly enforce chronological purging/embargo and calibration checks before integrating model outputs into `strategies`, incorporating regime/volatility filter insights evaluated from FYERS Automate references.

## Phase 5: Independent Risk Management & Operational Safety
- Harden `risk` as an independent pre-trade and portfolio gatekeeper: daily loss limits, drawdown circuit breakers, liquidity/spread checks, duplicate-order guards, stale-data rejection, and persistent emergency kill switch.
- Implement full failure-recovery and fail-closed test suites (`TESTING_POLICY.md`).

## Phase 6: Paper Trading, Broker Adapter & Monitoring
- Implement `execution` OMS (order state machine, idempotency, reconciliation) with a live-feed `paper` simulator.
- Implement broker adapter port (candidate: FYERS) for read-only market streaming and paper/reconciliation validation.
- Implement `monitoring` alerts, feed-staleness detection, and automated daily reporting.

## Phase 7: Derivatives Data, Options/Futures Research & Portfolio Greeks
- Extend `ingestion` and `storage` for historical & expired NSE F&O contracts, point-in-time option chains, open interest, implied volatility, and option Greeks.
- Implement futures rollover mechanics, multi-leg option `Strategy`/`OrderIntent` execution modeling, SPAN/exposure margin tracking, portfolio Greeks risk limits, and NSE F&O expiry/settlement rules.

## Phase 8: Web Dashboard, Operational Database & Conditional Live Deployment
- Add PostgreSQL operational persistence, FastAPI backend (`api`), React + TypeScript private dashboard (`dashboard`), and Docker deployment configs (`deployment`).
- **Conditional Live Gate:** Only after owner approval of risk thresholds, successful paper-trading validation, and full reconciliation/kill-switch verification may `live` mode be unlocked with micro-capital staging.
