# QuantEdge — Project Specification

- **Document Version:** 1.0.0
- **Status:** Baseline (Phase 0)
- **Target Market:** National Stock Exchange of India (NSE) — Cash Equities, Indices, Futures, and Options

---

## 1. Mission & Primary Objective

QuantEdge is a quantitative research, validation, portfolio management, and automated algorithmic trading platform built for long-term reliability and capital preservation.

- **Primary Objective:** Robust, risk-adjusted profitability **after** realistic transaction costs (brokerage, STT, exchange transaction charges, SEBI turnover fees, stamp duty, GST, and market-impact slippage), rather than raw in-sample prediction accuracy or unadjusted backtest return.
- **No Guarantees:** No strategy, statistical model, or historical simulation implies guaranteed future profitability. Every strategy must survive out-of-sample walk-forward evaluation, stress testing, untouched holdout validation, and forward paper trading before live capital is ever considered.

---

## 2. Scope & Phased Instrument Coverage

### 2.1 Multi-Instrument Design Scope

QuantEdge is architected from inception as a **multi-instrument** platform supporting four core instrument classes:

1. **Cash Equities (`EQUITY`)** — NSE-listed stocks (starting with Nifty 50 constituents, expanding to Nifty 500).
2. **Market Indices (`INDEX`)** — Reference benchmarks and underlying indices (e.g., NIFTY 50, INDIA VIX, sectoral indices). Indices are explicitly non-tradable reference instruments unless mapped to tradable derivatives.
3. **Futures (`FUTURE`)** — Single-stock and index futures on NSE F&O segment (including expired historical contracts and continuous rolled research series).
4. **Options (`OPTION`)** — European-style index and stock options (`CALL` / `PUT`) with strike, expiry, lot size, open interest, implied volatility, and Greeks support.

### 2.2 Phase 1 vs Future Derivatives Boundary

- **Phase 1 Operational Scope:** Restricted strictly to **NSE cash equities (Nifty 50 initial universe) and reference market indices** at 1-minute intraday OHLCV and independent daily OHLCV resolutions (plus derived higher timeframes such as 5m, 15m, 1h).
- **Phase 0 Architectural Mandate:** All domain contracts, instrument registries, portfolio/risk boundaries, and storage layouts must accommodate `FUTURE` and `OPTION` instruments without structural refactoring.
- **Deferred Implementation:** Historical expired derivatives ingestion, point-in-time option chains, Greeks/IV calculation, futures rollover mechanics, multi-leg option strategies, and margin/collateral simulation are explicitly deferred to later phases (`ROADMAP.md`).

---

## 3. Functional Requirements

### FR-1: Market Data Acquisition & Validation
- Acquire historical and reference data from pluggable provider adapters (primary candidate: FYERS, pending verified coverage).
- Support 1-minute intraday OHLCV, derived higher timeframes, and independent daily OHLCV.
- Validate completeness, monotonicity, corporate-action consistency, market-session bounds (09:15–15:30 IST for regular NSE session), and non-negative volume/OHLC invariants.
- Store canonical datasets in Apache Parquet and query via DuckDB/Polars.

### FR-2: Instrument Registry & Contract Metadata
- Maintain versioned instrument records with stable internal `instrument_id` and `underlying_id`.
- Track `instrument_type` (`EQUITY`, `INDEX`, `FUTURE`, `OPTION`), exchange, segment, `is_tradable`, listing/expiry dates, strike price, option type (`CALL` / `PUT`), lot size, contract multiplier, tick size, settlement type, historical specification changes (e.g., NSE lot-size revisions), and provider-specific symbol mappings.

### FR-3: Research, Feature Engineering & Modeling
- Compute point-in-time features using Polars/NumPy with zero look-ahead leakage (`availability_time <= decision_time`).
- Support intraday and swing research across multiple timeframes.
- Support automated strategy discovery, constrained parameter optimization, market regime detection, and ML probability/expectancy models under strict chronological validation (`RESEARCH_METHODOLOGY.md`).
- Log full experiment metadata (dataset hash, config hash, code commit, split definitions, cost assumptions) for reproducibility.

### FR-4: Event-Driven Backtesting
- Replay historical market events strictly in chronological availability order.
- Simulate realistic NSE cash and (future) derivatives transaction costs, taxes, slippage, partial fills, lot-size rounding, corporate actions, and contract expiry/settlement.
- Execute the exact same `Strategy` -> `Portfolio` -> `Risk` interfaces used by paper and live execution.

### FR-5: Portfolio Construction & Independent Risk Management
- Convert `TradingSignal` objects into sized `OrderIntent` proposals.
- Enforce independent pre-trade and portfolio-level risk checks (`RISK_POLICY.md`): exposure caps, daily loss limits, drawdown limits, liquidity checks, duplicate-order guards, stale-data rejection, derivatives margin/Greeks limits, and emergency kill switch.
- Fail closed on missing data, stale feeds, or internal errors.

### FR-6: Paper Trading & Broker-Independent Execution
- Support live-market paper trading using real-time/near-real-time market feeds and simulated fills.
- Isolate broker APIs (future FYERS execution adapter) behind a strict execution port interface.
- Enforce order state-machine persistence, idempotent client order IDs, multi-leg execution coordination, and periodic broker position/order reconciliation.
- Keep `live` trading disabled by default and gated by multi-layer authorization.

### FR-7: Analytics, Monitoring & Dashboard
- Compute risk-adjusted performance metrics (Sharpe, Sortino, Calmar, max drawdown, expectancy, turnover, cost drag, Greeks attribution).
- Provide automated health checks, reconciliation drift alerts, and reports.
- Future phases: FastAPI backend + React/TypeScript private dashboard + PostgreSQL operational state.

---

## 4. Non-Functional Requirements

| Category | Requirement |
| --- | --- |
| **Correctness & Precision** | `Decimal` / integer minor-unit arithmetic for all monetary quantities; explicit timezone-aware UTC storage with IST (`Asia/Kolkata`) market session semantics. |
| **Auditability** | Immutable append-only audit trail for signals, `OrderIntent`, `RiskDecision`, `Order`, `Fill`, and `PortfolioSnapshot`. |
| **Reproducibility** | Deterministic backtests and experiments given fixed data snapshot, config, and random seeds. |
| **Fail-Closed Safety** | Any unexpected exception in risk evaluation, data freshness, or state reconciliation blocks new risk-increasing orders. |
| **Recoverability** | Idempotent order submission and crash-safe state recovery via operational store reconciliation before resuming execution. |
| **Security** | Zero hardcoded credentials; environment-variable secret injection; secret redaction in logs; no public unauthenticated trading endpoints. |
| **Maintainability** | Strict `mypy` typing, `ruff` linting/formatting, explicit module boundaries, and automated test coverage (`TESTING_POLICY.md`). |

---

## 5. Explicit Exclusions (What QuantEdge Is NOT)

- **Not a High-Frequency Trading (HFT) / ultra-low-latency platform:** Python/Polars architecture targets intraday (1m+) and swing horizons, not microsecond co-located tick arbitrage.
- **Not a multi-user SaaS or commercial signal-selling service:** Designed as a private single-operator research and execution platform.
- **Not a black-box auto-trader:** Live capital cannot be deployed without passing full statistical, operational, and paper-trading gates (`ROADMAP.md`).
- **Not a cloud-heavy microservices cluster:** Runs as a cleanly bounded modular monolith to avoid distributed-systems complexity before product-market/strategy validation.
- **Not verified for third-party data completeness yet:** FYERS API capabilities (historical depth, expired F&O data, option chains, rate limits) remain unverified until Phase 1 spike testing.

## Planned News and Event Intelligence

Subject to source authorization, the research platform will support licensed historical and real-time financial news, official exchange filings, and corporate announcements. Coverage will include stock, sector and macroeconomic events. The research workflow will resolve entities against point-in-time reference data, deduplicate overlapping coverage, classify events, and evaluate financial sentiment.

Event features may include sentiment direction, relevance, severity, novelty, credibility and recency with configurable decay. Features will preserve publication, observed availability, ingestion and revision times. A missing or uncovered news interval will remain distinguishable from an observed neutral sentiment reading. Reproducible extraction may use rule-based references, FinBERT or LLM-based extraction as candidates. Model choice follows evidence and source rights.

Experiments will compare quantitative-only and sentiment-enhanced models on a common causal baseline, including coverage-matched ablations and identical costs. Independent risk controls will own event-driven exposure restrictions and fail-closed behavior. Historical news licensing and archive availability will be investigated with real market-data and reference dependencies. Feed integration, model implementation and sentiment-based trading require later phase approval.

## Post-1C.5D priorities

Prioritize licensed, reliable data, sustainable net profitability and capital preservation. Treat prediction accuracy as supporting evidence. Evaluate data quality, historical coverage and usage rights before subscription cost. Keep providers interchangeable and follow the [acquisition-first roadmap](ROADMAP.md).
