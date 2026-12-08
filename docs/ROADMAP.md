# QuantEdge — Development Roadmap

Each phase ends with explicit verification gates. No phase advances into live trading without completing prior safety and statistical gates.

---

## Phase 0: Architecture and Project Foundation *(Current Phase)*
- Repository structure, modular boundaries, and `AGENTS.md` governance rules.
- Permanent documentation (`PROJECT_SPEC`, `ARCHITECTURE`, `DATA_CONTRACTS`, `DESIGN_DECISIONS`, `RESEARCH_METHODOLOGY`, `RISK_POLICY`, `TESTING_POLICY`, `ROADMAP`, `PROGRESS`) including multi-instrument derivatives readiness.
- Minimal `quantedge.core` implementation: Pydantic config validation, `.env` loading, fail-closed `ExecutionMode` (default `research`, `live` blocked), secret-safe structured logging, and CLI (`version`, `health-check`).
- Tooling: `uv`, `pytest`, `ruff`, `mypy` (strict).

## Phase 1: Canonical Contracts & Market Data Infrastructure (Cash Equities + Indices)
- Implement canonical Pydantic/Polars contracts in `market_data` (`Instrument`, `MarketCandle`, `MarketEvent`, `CorporateActionEvent`) with multi-instrument (`EQUITY`, `INDEX`, `FUTURE`, `OPTION`) schema support.
- Build versioned `InstrumentRegistry` (supporting historical spec changes, NSE Nifty 50 point-in-time constituents, and reference indices).
- **FYERS Feasibility Spike:** Empirically test and document FYERS API historical 1-minute equity depth, daily data, index coverage, rate limits, and corporate-action accuracy.
- Implement `ingestion` adapters and `storage` (partitioned Apache Parquet + DuckDB query layer + data quality validator).

## Phase 2: Event-Driven Backtesting, Portfolio Accounting & Baseline Strategies
- Implement `features` (Polars/NumPy point-in-time indicator engine with truncated-history anti-leakage tests).
- Implement `portfolio` (`Decimal` cash/position/PnL ledger) and basic pre-trade `risk` gate for backtesting.
- Implement `backtesting` event-driven simulator with NSE cash transaction cost model (brokerage, STT, exchange fees, SEBI fee, stamp duty, GST, slippage).
- Implement `analytics` (net Sharpe, Sortino, drawdown, turnover, expectancy) and 1–2 simple benchmark/baseline strategies.

## Phase 3: Quantitative Research & Statistical Validation Framework
- Implement `research` workflow orchestration: chronological splits, expanding/rolling walk-forward validation, purging/embargo, parameter perturbation sweeps, Monte Carlo bootstrap, and `ExperimentMetadata` tracking.
- Enforce untouched holdout governance and Deflated Sharpe / multiple-testing diagnostics.

## Phase 4: Statistical, ML & Market Regime Models
- Implement `models`: market regime classifiers (volatility/trend regimes), trade probability estimation, and post-cost expectancy models.
- Strictly enforce chronological purging/embargo and calibration checks before integrating model outputs into `strategies`.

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
