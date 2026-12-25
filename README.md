# QuantEdge

**QuantEdge** is a production-oriented quantitative research and automated algorithmic trading platform designed for the Indian stock market (NSE cash equities, indices, futures, and options).

Its primary objective is **robust, risk-adjusted profitability after transaction costs** — prioritizing correctness, statistical rigor, maintainability, security, and capital preservation over development speed.

**v0.12.0 — Verified Local Research Dashboard.** The CLI reports `phase-8a5b-verified-local-research-dashboard`. Independent audit Phase 8A.5B returned **GO** scoped strictly to local, loopback-only, read-only research inspection across Phases 8A.1–8A.4 (42 `GET`-only FastAPI endpoints and a React 19 + TypeScript + Vite dashboard under `dashboard/`).

**v0.11.0 capabilities preserved:** Verified synthetic operational monitoring and safeguards (`phase-6a4-verified-synthetic-operational-monitoring-and-safeguards`).

- Offline health inspection assesses feed freshness, connectivity evidence, heartbeat progress, reconciliation, persistence and risk state at explicit cutoffs.
- The durable synthetic warehouse checks operational readiness before matching and admitting BUYs. Protective exits retain independent authorization.
- The persistent alert store projects committed decisions in order and retains incidents across restart. Notification delivery uses a synthetic sink. The release rejects hardlinked alert databases and sidecars.
- Real broker connectivity, external notifications, authoritative execution, paper trading and live trading remain disabled. Licensed data, production recovery and intrabar execution uncertainty remain open. [Audit and release verification](docs/PROGRESS.md) · [Execution scope](docs/RISK_EXECUTION_MATRIX.md)

The v0.7.0 research and ML capabilities are also included.

- Experiment tracking provides bounded parameter search, verified artifacts, resume and Pareto inspection.
- Walk-forward validation uses trading-session windows, frozen selections and independent out-of-sample folds.
- Point-in-time ML datasets keep features separate from financial labels and purge outcomes that cross partition cutoffs.
- Training fits preprocessing on eligible training rows and selects models on validation before test evaluation.
- The research-only model registry preserves provenance and supports bounded feature-only inference. Pickle loading is restricted to explicitly trusted local research artifacts.

All quantitative research and ML verification for this checkpoint used synthetic data. Real-market predictive performance and profitability are unverified. Authoritative research, real ingestion and archival, paper trading and live execution remain gated. FYERS prohibits paper and virtual trading, including private real-time forward-testing, and use of its data to facilitate trading through another broker. Upstox and NSE enquiries remain pending. Global Datafeeds reports paper and virtual trading restrictions. Formal equity data rights, including authorized storage, retention, processing and any independent-broker use, require provider-specific review. This checkpoint is limited to synthetic research. Production readiness and real-market profitability remain unverified. [Provider readiness](docs/PROVIDER_READINESS.md)

The existing causal feature engine, strategy plugins, passive baselines and execution diagnostics remain available for exploratory research. Provider-adjusted history cannot supply raw execution prices. Calendar, instrument-lifecycle, corporate-action and constituent evidence, protection latency and market realism remain open requirements. Licensed News and Event Intelligence and real-data dependency resolution remain on the [Roadmap](docs/ROADMAP.md). See the [release verification record](docs/PROGRESS.md).


---

## Core Architectural Principles

- **Modular Monolith** with explicit domain boundaries and dependency inversion (`src/quantedge/`).
- **Multi-Instrument Ready**: Core contracts and instrument definitions accommodate `EQUITY`, `INDEX`, `FUTURE`, and `OPTION` instruments, even while Phase 1 data acquisition focuses on NSE cash equities and indices.
- **Shared Core Logic**: Backtesting, paper trading, and future live execution share canonical contracts, strategy interfaces, portfolio accounting, and independent risk gates.
- **Fail-Closed Safety**. Governed synthetic entries require a current independent risk approval. The execution report identifies the governed, partial-risk or legacy exploratory profile.
- **Strict Temporal & Financial Integrity**: Explicit distinction between `event_time`, `availability_time`, and `processing_time`; `Decimal`-based monetary accounting (no unrestricted `float` arithmetic for cash, prices, or PnL).

---

## Technology Stack

- **Language & Tooling**: Python 3.12, `uv`, `pytest`, `ruff`, `mypy` (strict mode)
- **Validation & Settings**: `pydantic`, `pydantic-settings`
- **Data & Analytics**: `polars`, `numpy`, Apache Parquet, `duckdb`, `pyarrow`, `httpx`, `pandas` (interop only)
- **Local operational inspection** uses the optional FastAPI and Uvicorn extra. PostgreSQL, React + TypeScript and Docker remain planned.
- **Primary Market Data Provider (Phase 1B Verified Foundation)**: FYERS v3 read-only REST integration behind provider-independent `ingestion` ports (24-attempt live probe verified on Standard plan; bulk ingestion pending Phase 1C)

---

## Quickstart (Phase 1B)

1. Copy the environment template (do not commit `.env`):

   ```bash
   cp .env.example .env
   ```

2. Sync the Python 3.12 environment and dev tools:

   ```bash
   uv sync
   ```

3. Run the CLI commands:

   ```bash
   uv run quantedge version
   uv run quantedge health-check
   ```

4. Manual FYERS v3 read-only daily authentication (requires `QUANTEDGE_FYERS_*` in local `.env`):

   ```bash
   uv run quantedge fyers-auth-status
   uv run quantedge fyers-auth-url
   uv run quantedge fyers-exchange-auth
   ```

   `fyers-exchange-auth` prompts via hidden interactive input (`getpass`) for the full redirected `https://` URL so authorization codes never appear in shell history or process arguments, validates single-use expiring CSRF `state`, and persists the daily token (`0600` file permissions) outside Git.

5. Run verification checks:

   ```bash
   uv run pytest
   uv run ruff check .
   uv run ruff format --check .
   uv run mypy src
   ```

---

## Local read-only API

Install the optional API dependencies and start a local research server. Give it the path to an existing synthetic alert store to inspect monitoring evidence.

```bash
uv sync --locked --extra api
uv run --locked --extra api quantedge api-serve --host 127.0.0.1 --port 8000 \
  --alert-store /path/to/existing/alerts.sqlite
```

Query the endpoints from a second terminal.

```bash
curl http://127.0.0.1:8000/api/v1/system/status
curl http://127.0.0.1:8000/api/v1/monitoring/status
curl 'http://127.0.0.1:8000/api/v1/monitoring/alerts/active?limit=20'
curl 'http://127.0.0.1:8000/api/v1/monitoring/alerts/history?limit=20&offset=0'
```

System status works without an alert store. Monitoring endpoints return a sanitized HTTP 503 when the store is absent, unavailable or invalid. A legacy store can still serve alert history while status reports `rebuild_required`. The monitoring status exposes the last projected sequence and the age of the last decision. Event lag is unknown because the API does not verify the primary journal head.

The server accepts only `127.0.0.1` or `::1` as bind addresses and trusts local processes. System and monitoring responses describe synthetic research. The historical data routes inspect the locally configured warehouse and related stores. [Response contracts](docs/DATA_CONTRACTS.md#phase-8a1-local-read-only-api-100)

### Inspect locally acquired historical data

Start the same server with `--config /path/to/local.toml` when the warehouse is outside the default data directory. The existing `warehouse_root`, `warehouse_catalog_path`, `reference_db_path` and `ingestion_ops_db_path` settings select the local stores. Use data you are authorized to hold and inspect.

```bash
curl http://127.0.0.1:8000/api/v1/warehouse/datasets
curl -G 'http://127.0.0.1:8000/api/v1/warehouse/datasets/DATASET/VERSION/candles' \
  --data-urlencode 'instrument_id=NSE:EQ:RELIANCE' --data-urlencode 'timeframe=1m' \
  --data-urlencode 'start=2025-10-20T09:15:00+05:30' \
  --data-urlencode 'end=2025-10-20T15:30:00+05:30' --data-urlencode 'limit=500'
curl http://127.0.0.1:8000/api/v1/quality/datasets/DATASET/VERSION/reports
curl 'http://127.0.0.1:8000/api/v1/reference/calendar?start=2025-10-20&end=2025-10-31'
curl http://127.0.0.1:8000/api/v1/ingestion/plans
```

Standard pages allow 1–100 items. Candle pages allow up to 2,000 and return OHLC as exact decimal strings. Inspect `next_offset` to continue, and use the returned snapshot identity and readiness evidence when interpreting results. [Endpoint and response reference](docs/DATA_CONTRACTS.md#phase-8a2-historical-inspection-api-100)

Run API-inclusive checks with `uv run --offline --locked --extra api pytest` and `uv run --offline --locked --extra api mypy src` after the dependencies are cached.

### Local read-only dashboard (Phase 8A.4, v0.12.0)

The React 19 + TypeScript + Vite dashboard under `dashboard/` consumes all 42 `GET`-only endpoints through a strict loopback proxy (`127.0.0.1:5173` → `http://127.0.0.1:8000`) with exact `Host`/`Origin` pairing, Fetch Metadata (`Sec-Fetch-Site`) validation, `cors: false`, `followRedirects: false`, zero execution/mutation controls, and exact string-encoded `Decimal` display formatting.

```bash
# Terminal 1 — Start the loopback-only read-only API (optional stores selected via flags/--config)
uv run --locked --extra api quantedge api-serve --host 127.0.0.1 --port 8000 \
  --config configs/research.toml \
  --alert-store /path/to/alerts.sqlite \
  --experiment-registry /path/to/research.sqlite \
  --model-registry /path/to/model_registry

# Terminal 2 — Install dependencies (once) and start the Vite dev server
npm --prefix dashboard install
npm --prefix dashboard run dev
```

Open `http://127.0.0.1:5173/` locally. Set `QUANTEDGE_API_URL` only to an explicit `http://` loopback target (`127.0.0.1`, `[::1]`, or `localhost`). Optional stores (`--alert-store`, `--experiment-registry`, `--model-registry`, warehouse/reference/ingestion paths in `--config`) fail closed with sanitized HTTP `503` when omitted or missing. Regenerate OpenAPI TypeScript contracts after API changes with `npm --prefix dashboard run codegen`.

**Approved Scope & Remaining Limitations:** Cleared strictly for local loopback read-only research inspection. Remote deployment, authentication, PostgreSQL, Docker, authorized vendor acquisition, operator mutation controls, paper trading, and live execution remain outside `v0.12.0` and blocked. Visual verification was completed via isolated headless Chrome `159.0.8154.113` screenshots (`DevToolsActivePort` was unavailable on the user's running Chrome).

---

## Documentation Index

| Document | Purpose |
| --- | --- |
| [AGENTS.md](AGENTS.md) | Permanent rules and safety invariants for all contributors and coding agents |
| [docs/PROJECT_SPEC.md](docs/PROJECT_SPEC.md) | Functional/non-functional requirements, multi-instrument scope, and exclusions |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | System boundaries, dependency graph, Mermaid workflows, and derivatives integration |
| [docs/DATA_CONTRACTS.md](docs/DATA_CONTRACTS.md) | Versioned domain schemas, timestamps, precision/rounding, and derivatives fields |
| [docs/DESIGN_DECISIONS.md](docs/DESIGN_DECISIONS.md) | Architecture Decision Records (ADRs) with rationale and trade-offs |
| [docs/DEVELOPMENT_RULES.md](docs/DEVELOPMENT_RULES.md) | Coding standards, dependency hygiene, secrets, and Git workflow |
| [docs/RESEARCH_METHODOLOGY.md](docs/RESEARCH_METHODOLOGY.md) | Validation protocols, leakage/bias prevention, cost modeling, and holdout discipline |
| [docs/RISK_POLICY.md](docs/RISK_POLICY.md) | Pre-trade/portfolio controls, derivatives risk, kill switch, fail-closed policy |
| [docs/TESTING_POLICY.md](docs/TESTING_POLICY.md) | Unit, integration, contract, regression, replay, and recovery testing requirements |
| [docs/ROADMAP.md](docs/ROADMAP.md) | Phased delivery roadmap from Phase 0 through conditional live deployment |
| [docs/PROGRESS.md](docs/PROGRESS.md) | Current status, completed work, open blockers, and next recommended action |

## Evaluate a synthetic backtest

Create a three-session synthetic demonstration in a new directory. The command prints its warehouse, run ID and report ID. The fixture includes an offline synthetic price-return benchmark.

```bash
uv run python -m scripts.demo_phase2d reports/phase2d-demo
uv run quantedge analytics-validate-config --risk-free-rate 0 --annualization-factor 252
uv run quantedge analytics-evaluate-run --warehouse-root reports/phase2d-demo --run-id RUN_ID --benchmark reports/phase2d-demo/benchmark.json
uv run quantedge analytics-inspect-report --warehouse-root reports/phase2d-demo --report-id REPORT_ID
uv run quantedge analytics-diagnostics --warehouse-root reports/phase2d-demo --report-id REPORT_ID
```

Use `--config PATH` for an AnalyticsConfig JSON document. Run the standalone analytics benchmark with `uv run python -m scripts.benchmark_phase2d_analytics WAREHOUSE RUN_ID`. Pass `--scaled-rows 0` to skip the separate large synthetic scan. The methodology, units and worked examples are in [Research methodology](docs/RESEARCH_METHODOLOGY.md).
