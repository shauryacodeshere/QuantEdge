# QuantEdge — Project Progress Log

- **Current Phase:** Phase 0.1 — Independent Code Review Remediation *(Phase 0 Complete)*
- **Last Updated:** 2026-12-09
- **Default Execution Mode:** `research` (`live` execution disabled and blocked)

---

## 1. Completed Work

### Phase 0: Architecture & Project Foundation
- Migrated placeholder `src/quant_edge` to `src/quantedge` and established modular-monolith boundaries across all 15 packages.
- Configured `pyproject.toml` (`pydantic`, `pydantic-settings`, `pytest`, `ruff`, `mypy` strict), `.env.example`, and `configs/research.toml`.
- Authored `AGENTS.md`, `README.md`, and all ten `docs/` specifications including multi-instrument derivatives readiness (`EQUITY`, `INDEX`, `FUTURE`, `OPTION`).
- Implemented `quantedge.core` (`config.py`, `exceptions.py`, `logging.py`) and minimal `quantedge.cli` (`version`, `health-check`).

### Phase 0.1: Independent Code Review Remediation
- **Configuration Immutability & Unified Loading (`src/quantedge/core/config.py`):**
  - Made `AppSettings` immutable (`frozen=True`, `case_sensitive=False`, `env_ignore_empty=True`, `hide_input_in_errors=True`), blocked `model_construct()`, and overrode `model_copy()` to enforce full re-validation.
  - Replaced custom dotenv parsing with unified `pydantic-settings` / `python-dotenv` loading (`_BootstrapConfigLocation` + `settings_customise_sources` with `_TomlDictSettingsSource`).
  - Sanitized `ValidationError` and TOML parsing errors (`include_input=False`, no raw values echoed) and suppressed unsafe exception chaining (`from None`) so uncaught config tracebacks cannot leak raw inputs or TOML snippets.
- **Recursive Log Sanitization (`src/quantedge/core/logging.py`):**
  - Added `LogSanitizer` shared by `SecretRedactingFilter`, `JsonLogFormatter`, `TextLogFormatter`, and `_SafeStreamHandler` to redact nested dicts/lists/tuples/sets, `SecretStr`, custom objects (including failing `__str__`), mapping/positional args, logger names, execution-mode metadata, exception tracebacks, authorization headers, bearer tokens, URL userinfo/query params, and raw/escaped/URL-encoded variants of configured secrets across both JSON and text outputs.
  - Protected formatting failures (`_safe_get_message`, `_safe_format_exception`, `_SafeStreamHandler.handleError`) from dumping unsanitized records to stderr while preserving normal numeric/string formatting.
- **Git Exclusions (`.gitignore`):**
  - Changed `data/` to `data/*` so `!data/.gitkeep` and `!data/README.md` remain trackable while datasets remain ignored (verified via `git check-ignore`).
- **Contract & Governance Clarifications (`docs/DATA_CONTRACTS.md`, `docs/DEVELOPMENT_RULES.md`, `docs/DESIGN_DECISIONS.md`):**
  - Clarified `bar_open_time`/`bar_close_time`, `event_time == bar_close_time`, `availability_source` (`OBSERVED | ESTIMATED_RULE | UNKNOWN`), `ingestion_time` vs `processing_time`, session-aware aggregation, exact `Decimal` accounting vs vectorized Polars/NumPy validation, paise (`100`) vs four-decimal (`10,000`) scaling (Phase 1A benchmark), and raw vs point-in-time corporate-action adjustment.
  - Added ADRs `ADR-008` through `ADR-011`.
- **Automated Boundary & Regression Tests:**
  - Added `tests/unit/test_architecture_boundaries.py` (AST-based dependency rule enforcement) and expanded `test_config.py` and `test_logging.py`.

---

## 2. Pending Tasks

- **Phase 0.1 Complete** — awaiting owner review and optional Git commit approval.
- **Phase 1 (Next Phase — Do Not Start Without Owner Approval):**
  - Implement canonical Pydantic/Polars contracts in `market_data`.
  - Verify FYERS historical API capabilities (1m depth, daily data, indices, rate limits, corporate actions).
  - Build `ingestion` + `storage` (Parquet + DuckDB) for NSE cash equities (Nifty 50) and indices.

---

## 3. Open Blockers & Unresolved Questions

1. **FYERS API Verification (External):** Historical 1-minute equity coverage depth, corporate-action adjustments, expired F&O contract availability, and option-chain history are unverified until Phase 1 testing with owner-supplied credentials.
2. **Numerical Risk Thresholds:** All numerical limits in `docs/RISK_POLICY.md` are placeholders pending explicit owner sign-off prior to Phase 5/6.
3. **Corporate Action & Survivorship Data Source:** Need to confirm whether FYERS provides split/bonus/constituent history or whether NSE corporate-action / bhavcopy feeds must be paired as a secondary ingestion adapter in Phase 1.

---

## 4. Next Recommended Action

1. Review Phase 0 deliverables, documentation, and verification results.
2. Approve initial Git commit of Phase 0 foundation (if desired).
3. Authorize Phase 1 kickoff: implement `market_data` domain contracts and run a read-only FYERS historical data coverage evaluation.
