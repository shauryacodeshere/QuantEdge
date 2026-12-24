# QuantEdge

**QuantEdge** is a production-oriented quantitative research and automated algorithmic trading platform designed for the Indian stock market (NSE cash equities, indices, futures, and options).

Its primary objective is **robust, risk-adjusted profitability after transaction costs** — prioritizing correctness, statistical rigor, maintainability, security, and capital preservation over development speed.

**v0.10.0 — Verified Synthetic Durable Execution Recovery.** The CLI reports `phase-5d9-verified-synthetic-durable-execution-recovery`. The independent Phase 5D.9 audit returned GO for the scoped synthetic release with 680 offline tests passing.

- An opt-in SQLite journal records synthetic orders, fills, charges, reservations, accounting and risk state. Verified checkpoints and full-chain replay preserve committed evidence and recover without duplicating fills or charges.
- Synthetic broker reconciliation verifies complete, causal account snapshots before allowing new exposure. Governed warehouse recovery reconstructs strategy and feature state from the sealed dataset under a local process lease.
- Phase 5D.8 hardened emergency command identity, broker chronology and fill classification, checkpoint accounting and DP fee verification, WAL and journal ownership, strategy module provenance, and the completed-journal boundary.
- F8 remains open for real-broker reconciliation and clearing, distributed recovery and broader runner adoption. Strategy provenance binds the defining module and declared configuration. Imported external helpers and runtime closure state remain outside that binding. F9 retains protection latency, minute-bar ordering and liquidity uncertainty. [Execution scope](docs/RISK_EXECUTION_MATRIX.md) · [Release verification](docs/PROGRESS.md)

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
- **Operational State & UI (Future Phases)**: PostgreSQL, FastAPI, React + TypeScript, Docker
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
