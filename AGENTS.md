# AGENTS.md — Permanent Engineering & Safety Rules for QuantEdge

This repository contains **QuantEdge**, a production-oriented quantitative research and automated algorithmic trading platform for Indian financial markets (NSE cash equities, market indices, futures, and options).

Every AI coding agent and human contributor **must** follow these rules unconditionally.

---

## 1. Mandatory Pre-Work Reading

Before modifying any file, changing architecture, or adding features:

1. Read `docs/PROGRESS.md` to understand completed work, active blockers, and current phase boundaries.
2. Read `docs/ARCHITECTURE.md` and `docs/DEVELOPMENT_RULES.md` to confirm module boundaries and dependency direction.
3. Read `docs/DATA_CONTRACTS.md` before touching any domain model, schema, or persistence format.
4. Read `docs/DESIGN_DECISIONS.md` so you do not inadvertently reverse an established Architecture Decision Record (ADR).

---

## 2. Module Boundaries & Dependency Inversion

- QuantEdge is a **modular monolith** under `src/quantedge/`.
- Respect the dependency rules documented in `docs/ARCHITECTURE.md`:
  - `strategies` and `models` **must never** import `execution` or directly submit broker orders.
  - `portfolio` proposes `OrderIntent` objects; `execution` **must never** accept an order without a valid, approved `RiskDecision` from `risk`.
  - `risk` **must remain independent** of `strategies` and `models`.
  - `ingestion` and `execution` communicate with external providers/brokers strictly through domain ports/adapters defined in `market_data` / `execution`.
  - Research workflows (`research`) and live execution (`execution`) must remain logically separated.

---

## 3. Data Contracts & Public Interface Stability

- **Never silently change public interfaces, CLI signatures, or data contracts.**
- Any breaking or additive change to a contract in `docs/DATA_CONTRACTS.md` must include explicit schema versioning, migration notes, and an ADR entry in `docs/DESIGN_DECISIONS.md`.
- Maintain multi-instrument extensibility (`EQUITY`, `INDEX`, `FUTURE`, `OPTION`) in contracts and registries. Never hardcode equity-only assumptions into shared interfaces.

---

## 4. Financial Integrity & Statistical Rigor

- **Never fabricate financial data, historical prices, corporate actions, option chains, or research/backtest results.**
- **Never introduce look-ahead bias or future-data leakage.** Respect `event_time`, `availability_time`, and `processing_time` across feature engineering, model training, backtesting, and labeling.
- **Never use unrestricted binary floating-point arithmetic (`float`) for monetary accounting, prices, cash balances, PnL, margin, or fills.** Follow the fixed-precision `Decimal` / integer minor-unit rules in `docs/DATA_CONTRACTS.md`.
- Follow `docs/RESEARCH_METHODOLOGY.md` strictly: never tune parameters on the untouched holdout set.

---

## 5. Risk, Security & Live Capital Protection

- **Never expose API credentials, tokens, or secrets** in code, logs, tests, documentation, or error messages. Use `pydantic.SecretStr` and structured log redaction.
- **Never commit `.env`, private keys, raw broker responses containing credentials, or local datasets** to Git.
- **Never enable `live` execution mode** without explicit written approval from the project owner and completion of all prerequisite phases (`RISK_POLICY.md` and `ROADMAP.md`).
- **Never weaken, bypass, or disable risk controls silently** (position limits, drawdown stops, stale-data rejection, kill switches, or fail-closed defaults).
- **Never execute real financial transactions or create paid cloud resources** without explicit owner approval.

---

## 6. Testing, Documentation & Decision Hygiene

- Write unit, contract, and regression tests (`docs/TESTING_POLICY.md`) for all critical functionality before marking work complete.
- Record all significant architectural choices in `docs/DESIGN_DECISIONS.md` (with context, alternatives considered, and consequences).
- Update `docs/PROGRESS.md` after each completed task with verified test/lint/type-check results and next recommended actions.
- Explain important technical decisions, trade-offs, and statistical caveats clearly to the project owner so the owner retains full understanding and ownership of the codebase.
- **Request explicit owner approval before making major architectural changes**, changing numerical risk limits, or advancing across major roadmap phases.
- Do not push to remote repositories or commit changes automatically without owner approval.
