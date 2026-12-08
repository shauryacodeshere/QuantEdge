# QuantEdge — Project Progress Log

- **Current Phase:** Phase 1A.1 — Correctness and Performance Patch *(Version `0.2.0` — Complete)*
- **Last Updated:** 2026-12-09
- **Default Execution Mode:** `research` (`live` execution disabled and blocked)

---

## 1. Completed Work

### Phase 0 & Phase 0.1 *(Tagged `v0.1.0`)*
- Established modular-monolith architecture, governance docs, `quantedge.core` (immutable config, unified loading, recursive log sanitization), minimal CLI, and AST boundary tests.

### Phase 1A & Phase 1A.1: Canonical Contracts, Validation & Remediation
- **Dependencies (`pyproject.toml`, `uv.lock`):** Added `polars`, `numpy`, `duckdb`, and `pyarrow` for Python 3.12 arm64.
- **Canonical Contracts & Registry (`src/quantedge/market_data/`):**
  - `instruments.py` & `registry.py`: Versioned `Instrument`, `InstrumentSpecification` (with time-versioned `symbol` overrides and immutable `MappingProxyType` `provider_symbols`), `DerivativeMetadata`, point-in-time `InstrumentRegistry` (ticker change/reuse, overlap detection, schema-versioned deterministic JSON).
  - `sessions.py`: `Asia/Kolkata` -> UTC `SessionSchedule` and explicit `ExchangeCalendar` (no assumed weekday trading; synthetic holidays and special sessions; `1m`, `5m`, `15m`, `30m`, `60m`, `1d`).
  - `candles.py`: `CANDLE_POLARS_SCHEMA`, `CANDLE_ARROW_SCHEMA`, `CandleRecord`, `Int64 * 10_000` helpers (`ADR-012` approved in principle) with explicit `PriceInputUnit` (`RAW_INR` vs `SCALED_1E4`), isolated 50-digit `Decimal` context, and overflow/precision guards.
  - `validation.py`: Vectorized Polars validator (`REJECT`, `QUARANTINE`, `WARNING`) enforcing schema versions, `quality_flags`, non-empty identifiers/provenance, `us`/UTC timestamps, subsecond alignment, multi-timeframe duration rules, spec validity windows, row-identity preservation across joins, `availability_time`/`timestamp_provenance`/`quality_flags` duplicate conflict checks, and per-adjustment missing-bar diagnostics.
  - `aggregation.py`: Direct `O(N)` session-relative `1m` -> `5m/15m/30m/60m/derived-1d` aggregator (zero bucket-join multiplication), `Int128` volume overflow checks, `SHORTENED_SESSION_INTERVAL` (`is_complete=True` when full) vs `INCOMPLETE_BAR` (`is_complete=False`, `UNKNOWN`/`None` availability), `MIXED_SOURCES` protection, and `DERIVED_FROM_INTRADAY` tagging.
- **Benchmarks (`scripts/`):**
  - `benchmark_price_encoding.py`: Benchmarked `int64_10000` (`0.0202s` construct, `0.0133s` read, `0.0187s` Polars agg, `0.0140s` DuckDB agg at 1M rows) vs `decimal_18_4` (`0.0479s` construct, `0.0189s` read, `0.0267s` Polars agg, `0.0169s` DuckDB agg at 1M rows).
  - `benchmark_validation_aggregation.py`: Benchmarked on 1,012,500 rows (`arm64` 8 GB M2, 3-run median): validation `0.9730s`, `5m` agg `0.9661s`, `60m` agg `0.4111s`, `1d` agg `0.3601s`, partitioned `60m` agg `0.3919s` (`7.77 MiB` Python heap, `1734.30 MiB` cumulative RSS).
- **Package Release Metadata:** Bumped package version to `0.2.0` across `pyproject.toml`, `quantedge.__version__`, `uv.lock`, and CLI output.
- **Minimal Storage POC (`src/quantedge/storage/parquet_poc.py`):**
  - Atomic ZSTD Parquet write requiring `report.is_clean` (plus optional/required full domain validation), naive-datetime rejection on readers, and parameterized DuckDB summary separated by `(instrument_id, timeframe, adjustment_status)`.

---

## 2. Pending Tasks

- **Phase 1A.1 Complete** — awaiting independent review and owner approval for Phase 1B.
- **Phase 1B (Next Phase — Do Not Start Without Owner Approval):**
  - Verify FYERS API historical 1-minute equity & index depth, bar timestamp conventions, rate limits, and corporate-action / NSE calendar alignment.
  - Design provider-independent `ingestion` port contracts and FYERS/NSE adapter spike.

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
