# QuantEdge — Development Rules

These engineering standards govern day-to-day software development across QuantEdge.

---

## 1. Python & Typing Standards

- **Target Runtime:** Python 3.12 (`>=3.12,<3.13` in `pyproject.toml`).
- **Strict Type Checking:** `mypy src` runs in `strict = true` mode. Every function, method, and public attribute must carry explicit type annotations. Avoid `Any` unless interfacing with untyped external libraries at an isolated adapter boundary (and document why).
- **Formatting & Linting:** `ruff check .` and `ruff format --check .` must pass before any task is considered complete.
- **Domain Modeling:** Use Pydantic `BaseModel` (`frozen=True` or validated immutable models where appropriate, `extra="forbid"`) for configuration and boundary contracts; use `Enum` for finite state/mode values instead of raw magic strings.

---

## 2. Module & Dependency Discipline

- Respect the dependency matrix in `docs/ARCHITECTURE.md`.
- Keep modules decoupled using Python `Protocol` interfaces (dependency inversion) for data feeds, storage repositories, strategies, and broker adapters.
- Never place business logic, trading rules, or risk calculations inside CLI handlers, FastAPI routes, or scripts.
- Keep `src/quantedge/core/` free of domain/trading dependencies.

---

## 3. Financial & Temporal Coding Rules

- Use `decimal.Decimal` for all prices, fees, taxes, cash, margin, and PnL. Construct `Decimal` from strings or integers (e.g., `Decimal("0.05")`), **never** from floats (e.g., avoid `Decimal(0.05)`).
- Always use timezone-aware `datetime` objects in UTC (`datetime.now(timezone.utc)`). Reject naive `datetime` objects at contract boundaries.
- Never compute rolling indicators, normalization statistics (mean/std/quantiles), or labels using data beyond the current bar's `availability_time`.

---

## 4. Secrets, Configuration & Logging

- Configuration precedence: explicit `config_file` / keyword overrides > environment variables (`QUANTEDGE_*`, case-insensitive) > local `.env` (gitignored, parsed via `python-dotenv` / `pydantic-settings`) > TOML config file (`configs/*.toml`) > safe code defaults.
- `AppSettings` is immutable (`frozen=True`). **Never** use unvalidated construction APIs (`model_construct()`, `object.__setattr__()`) for operational settings.
- Future execution entry points (`execution`, `api`) **must** independently verify execution authorization (phase gate, owner approval, reconciliation status) rather than trusting configuration state alone.
- Secrets (API keys, app secrets, access tokens, DB passwords) **must** use `pydantic.SecretStr` and **must never** be logged, printed, serialized to artifacts, or placed in exception messages.
- Log redaction in `quantedge.core.logging` is **defense-in-depth** only and does **not** guarantee protection of unknown credentials. Authentication payloads, OAuth callbacks, and raw sensitive broker/API responses must never be passed to loggers.
- Use `quantedge.core.logging` structured JSON logging rather than bare `print()` statements inside library code.

---

## 5. Package & Dependency Management (`uv`)

- Use `uv` exclusively for dependency management (`uv add`, `uv sync`, `uv run`). Do not manually install untracked packages into `.venv` with `pip`.
- Only add runtime dependencies when the phase implementing that capability begins. Keep Phase 0 dependencies minimal.

---

## 6. Version Control & Documentation Discipline

- Never commit `.env`, API credentials, datasets (`data/`), logs (`logs/`), or generated backtest reports (`reports/`).
- Do not commit or push changes automatically without owner approval.
- Update `docs/PROGRESS.md` after every meaningful milestone, and add an ADR to `docs/DESIGN_DECISIONS.md` whenever introducing or altering an architectural pattern.
