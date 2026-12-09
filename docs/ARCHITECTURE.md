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
        API["api (future FastAPI for React dashboard)"]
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
    API --> ANA
    API --> MON
    API --> PRT
    API --> RSK
```

### Module Responsibility & Boundary Matrix

| Module | Primary Responsibility | Allowed Dependencies | Strictly Forbidden |
| --- | --- | --- | --- |
| `core` | Config, env loading, execution modes, structured logging, shared primitives | Stdlib, Pydantic | Any domain/trading/broker module |
| `market_data` | Canonical contracts (`Instrument`, `MarketCandle`, `MarketEvent`, etc.), validation | `core` | Provider SDKs, `storage`, `strategies`, `execution` |
| `ingestion` | External market data adapters (FYERS, CSV/vendor loaders) | `core`, `market_data` | `strategies`, `portfolio`, `risk`, `execution` |
| `storage` | Parquet datasets, DuckDB analytical views, future PostgreSQL repos | `core`, `market_data` | `strategies`, `risk`, `execution` |
| `features` | Leakage-free technical, statistical, and derivatives feature engineering | `core`, `market_data` | `execution`, live broker feeds, future timestamps |
| `models` | Regime detection, probability/expectancy ML models | `core`, `market_data`, `features` | `execution`, `risk`, `portfolio` mutation |
| `strategies` | Signal generation (single-instrument & multi-leg structures) | `core`, `market_data`, `features`, `models` (read-only) | `execution`, broker SDKs, direct order placement |
| `research` | Experiment orchestration, walk-forward splits, purging/embargo, sweeps | `storage`, `features`, `models`, `strategies`, `backtesting`, `analytics` | `execution` (live/paper adapters) |
| `backtesting` | Chronological event-driven simulation, cost/slippage/expiry simulation | `core`, `market_data`, `strategies`, `portfolio`, `risk`, `analytics` | Live broker adapters |
| `portfolio` | Capital allocation, position/margin/Greeks accounting, `OrderIntent` creation | `core`, `market_data` | Direct broker execution |
| `risk` | Independent pre-trade & portfolio risk gating, kill switch | `core`, `market_data`, `portfolio` (read-only) | `strategies`, `models` |
| `execution` | Order state machine, paper simulator, broker adapters behind ports | `core`, `market_data`, `risk` (enforces `RiskDecision`) | `strategies`, `models` (must never bypass `risk`) |
| `analytics` | Cost-adjusted performance metrics, drawdown, expectancy, reports | `core`, `market_data` | `execution` |
| `monitoring` | Data freshness checks, reconciliation drift detection, alerts, kill switch trigger | `core`, `risk`, `execution`, `portfolio` (read-only) | `strategies` |
| `api` | Future FastAPI REST/WebSocket layer for dashboard | `analytics`, `monitoring`, `portfolio`, `risk` (read/control services) | Bypassing `risk` or embedding strategy logic |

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

## 6. Phase 1A & Phase 1B Implementation Layout

- **Implemented in `src/quantedge/market_data/`:** `instruments.py` (versioned `Instrument`/`InstrumentSpecification`), `registry.py` (point-in-time `InstrumentRegistry`, separated from universe membership), `sessions.py` (`Asia/Kolkata` -> UTC `SessionSchedule` & explicit `ExchangeCalendar`), `candles.py` (`CANDLE_POLARS_SCHEMA`, `CANDLE_ARROW_SCHEMA`, `Int64 * 10_000` helpers, boundary `CandleRecord`), `validation.py` (vectorized Polars validator with `REJECT`/`QUARANTINE`/`WARNING`), and `aggregation.py` (direct `O(N)` session-aware `1m -> 5m/15m/30m/60m/derived-1d`).
- **Implemented in `src/quantedge/storage/`:** `parquet_poc.py` (atomic ZSTD Parquet writer requiring `report.is_clean`, Polars predicate-pushdown reader, parameterized DuckDB query/summary proof of concept; full historical warehouse deferred to Phase 1C).
- **Implemented in `src/quantedge/ingestion/` (Phase 1B, `v0.3.0`):**
  - `contracts.py` & `exceptions.py`: Provider-independent `HistoricalDataProvider`, `ProviderSymbolResolver` (`RegistrySymbolResolver` with range-aware `resolve_provider_symbol_for_range`), `ProviderCapabilities`, `AuthenticationState`, `HistoricalCandleRequest`, `HistoricalCandleResponse`, and `RequestProvenance`.
  - `http.py`: Minimal `HttpTransport` port + `HttpxTransport` (TLS verified, read-only, suppresses `httpx` request chaining).
  - `rate_limiter.py`: Thread-safe `MultiWindowRateLimiter` (`1s`, `60s`, `24h`) with conservative Standard (`4/s`, `40/m`, `4,000/d`) and Prime (`8/s`, `400/m`, `400,000/d`) defaults and persistence snapshot hooks.
  - `fyers_auth.py`, `fyers_client.py`, `fyers_adapter.py`: Official FYERS v3 manual OAuth authorization-code flow (hidden `getpass` redirect input, `0600` persisted single-use expiring CSRF `state` and daily tokens in `secrets/`), read-only `GET /data/history` REST client (`parse_float=Decimal`, `HTTP 422 / code=-50` -> `InvalidHistoryRequestError`), and canonical normalizer (`EQUITY` & `INDEX`, `1m` & `1d` only).
  - `probe.py`: Bounded read-only `CoverageProbe` workflow used to validate Phase 1B.2 live FYERS coverage.

## 7. Verified Provider Findings & Open Phase 1C External Requirements

| Requirement | Verification Status | Observed Facts vs Unresolved Assumptions / Phase 1C Needs |
| --- | --- | --- |
| **FYERS v3 Auth & Endpoints** | **Verified (docs + live 2026-12-09)** | `generate-authcode`, `validate-authcode`, `/data/history`, daily `06:30 IST` expiry, single-use OAuth flow verified end-to-end. |
| **FYERS Data Rate Limits** | **Verified in docs (2026-12-09)** | Docs: Standard `5/s, 50/m, 5,000/d`; Prime `10/s, 500/m, 500,000/d`; `100d` intraday & `366d` daily request span. Empirical 24-attempt probe succeeded under conservative `4/s, 40/m, 4,000/d`; ceiling boundaries intentionally not stress-tested. |
| **FYERS Timestamp & Session Semantics** | **Empirically verified (Phase 1B.2)** | `1m` uses **bar-open UTC** (`09:15 IST = 03:45 UTC`); `1d` uses **`00:00:00 UTC`** (mapped by adapter to `ExchangeCalendar` / NSE `09:15–15:30 IST`). Recent Dec 2026 `1m` responses emit 10 post-close bars/day (`15:30–15:39 IST`, quarantined as `OUTSIDE_SESSION_BOUNDS`). |
| **Historical Intraday & Daily Depth** | **Partially verified (6 symbols)** | Standard plan `1m` capped at ~`365` days (`200 OK` at `364d`, `HTTP 422 / -50` at `366d`); `1d` returned `3+` years (`2023-11-09..12-08`). Full-universe depth and Prime `1m` depth remain unverified. |
| **Corporate Actions & Raw vs Adjusted** | **Partially verified (Split/Bonus only)** | Confirmed retroactive `1:1` bonus adjustment (`RELIANCE` `2024-10-28`, `HDFCBANK` `2025-08-26`, rounded to `0.01` INR); **cash-dividend adjustment remains unverified** (`AdjustmentStatus.UNVERIFIED` retained) and raw unadjusted prices are unavailable from FYERS. |
| **NSE Exchange Calendars & Special Sessions** | **Unresolved external source (Assumed schedule fallback)** | Holiday skip (`2025-08-27`) and low-volume Diwali session (`2024-11-01`) observed; authoritative NSE holiday/special-session feed needed in Phase 1C. |
| **Historical Specs, Constituents & Delistings** | **Unresolved external source** | Probe covered 6 active Nifty 50 symbols only; survivorship-free Nifty 50/500 membership, historical specs, and delisted tickers must be sourced in Phase 1C. |
| **Licensing, Retention & Cloud Auth** | **Pending owner legal/ops review** | Confirm FYERS historical storage/retention rights after subscription expiry and daily 2FA workflow for future cloud deployment. |
