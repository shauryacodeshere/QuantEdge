# QuantEdge

**QuantEdge** is a production-oriented quantitative research and automated algorithmic trading platform designed for the Indian stock market (NSE cash equities, indices, futures, and options).

Its primary objective is **robust, risk-adjusted profitability after transaction costs** — prioritizing correctness, statistical rigor, maintainability, security, and capital preservation over development speed.

> **Development checkpoint v0.5.0** — Owner-approved synthetic research through Phase 2E. QuantEdge includes offline performance analytics and verified replay evidence. The final integrated run covered 1,012,500 synthetic candles and the suite passed 171 tests.
> Research mode remains the default. Written FYERS licensing clarification, external reference data and the real historical ingestion pilot remain pending.

---

## Core Architectural Principles

- **Modular Monolith** with explicit domain boundaries and dependency inversion (`src/quantedge/`).
- **Multi-Instrument Ready**: Core contracts and instrument definitions accommodate `EQUITY`, `INDEX`, `FUTURE`, and `OPTION` instruments, even while Phase 1 data acquisition focuses on NSE cash equities and indices.
- **Shared Core Logic**: Backtesting, paper trading, and future live execution share canonical contracts, strategy interfaces, portfolio accounting, and independent risk gates.
- **Fail-Closed Safety**: Strategies cannot place orders directly; every `OrderIntent` must receive an explicit `RiskDecision` approval before execution; uncertainty rejects rather than trades.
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
