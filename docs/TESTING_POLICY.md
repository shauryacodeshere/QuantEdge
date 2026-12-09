# QuantEdge — Testing Policy

- **Document Version:** 1.0.0
- **Test Runner:** `pytest` (strict markers, isolated unit tests, deterministic fixtures)

---

## 1. Testing Tiers

### 1.1 Unit Tests (`tests/unit/`)
- Fast, deterministic, zero network/broker/filesystem-side-effect tests.
- Cover configuration validation, execution mode safety guards, secret redaction, pure financial math (`Decimal` rounding, lot/tick alignment), feature transformations, signal logic, and individual risk rules.
- Every bug fix must include a regression unit test.

### 1.2 Contract & Schema Tests (`tests/unit/` or `tests/integration/`)
- Validate every canonical contract in `docs/DATA_CONTRACTS.md` (equities, indices, futures, options):
  - Reject naive/non-UTC timestamps, `high < low`, negative volumes, `float` leakage where `Decimal` or scaled `Int64` is required, `INDEX` marked tradable, `OPTION` missing strike/expiry/option_type, or invalid `lot_size`.
  - Verify point-in-time `InstrumentRegistry` resolution (including historical ticker changes and reuse), immutable `provider_symbols`, ambiguous mapping rejection, deterministic JSON round-trip, `ExchangeCalendar` session boundaries/special sessions, session-aware `1m` aggregation (including `SHORTENED_SESSION_INTERVAL` vs `INCOMPLETE_BAR`, mixed-source tagging, and `:derived_1d` separation), explicit `PriceInputUnit` encoding, clean storage gates, and Parquet/DuckDB round-trips.
  - Keep performance/encoding benchmarks (`scripts/benchmark_price_encoding.py`, `scripts/benchmark_validation_aggregation.py`) separate from the default `pytest` suite.

### 1.3 Integration Tests (`tests/integration/`)
- Verify cross-module workflows using local synthetic/fixture Parquet datasets, DuckDB queries, and deterministic mocked provider transports (zero real network calls or credentials in default CI):
  - `ingestion` normalization (`FyersHistoricalDataProvider` + `FyersRestClient` over `HttpTransport` mock) -> `market_data` validation (`validate_candles`) -> `storage` Parquet/DuckDB POC.
  - Auth failures (`-15`, `-16`, `-17`, expired tokens, `0644` permissions), single-use expiring OAuth CSRF `state`, hidden interactive CLI auth exchange (`getpass`) with no argv/log/traceback/header leakage, plan/permission errors (`403`), rate limits (`429` + `Retry-After`), network timeouts, `no_data`, malformed JSON, conflicting duplicates, `AdjustmentStatus.UNVERIFIED` tagging, historical provider-symbol boundary rejection, and Standard/Prime config switches.
  - `features` -> `strategies` -> `portfolio` -> `risk` -> `backtesting` pipeline (Phase 2+).
  - Multi-leg `OrderIntent` routing through `risk` to `execution` paper simulator (Phase 6/7+).

### 1.4 Look-Ahead & Leakage Regression Tests
- Dedicated tests proving zero future leakage:
  - **Truncated-History Invariance:** Running feature calculation and strategy signal generation on `[t_0, t_k]` must produce **byte-for-byte identical** features and signals at `t_k` as running on `[t_0, t_N]` ($N > k$).
  - Multi-timeframe joins (e.g., `1d` onto `1m`) must never expose same-day `1d` close values prior to daily bar `availability_time`.

### 1.5 Deterministic Event Replay Tests
- Given an identical event stream, config hash, and seed, `backtesting` and `paper` replay must produce identical `OrderIntent`, `RiskDecision`, `Fill`, and `PortfolioSnapshot` sequences.
- Must cover corporate actions (splits/bonuses), derivatives expiry/rollover, and partial fills.

### 1.6 Failure-Recovery & Fail-Closed Tests
- Simulate adverse operational conditions and verify safe behavior:
  - Stale or out-of-order market data -> `risk` rejects opening orders (`STALE_DATA`).
  - Duplicate `idempotency_key` -> `execution` prevents duplicate submission.
  - Process crash mid-order -> restart reconciliation restores order/position state before allowing trading.
  - Kill switch activation -> blocks all new risk-increasing orders immediately and persists state.
  - Broker mismatch during reconciliation -> transitions to fail-closed halt.

---

## 2. Quality Gates per Task

Before any task or pull request is accepted:
1. `uv run pytest` passes with zero skipped critical assertions.
2. `uv run ruff check .` passes with zero warnings/errors.
3. `uv run ruff format --check .` passes.
4. `uv run mypy src` passes in strict mode.
5. In Phase 0+, CLI `quantedge version` and `quantedge health-check` execute cleanly without contacting external brokers.
