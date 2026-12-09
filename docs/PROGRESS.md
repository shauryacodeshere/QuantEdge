# QuantEdge — Project Progress Log

- **Current Phase:** Phase 1B — Provider Abstraction, FYERS Integration & Bounded Live Verification *(Complete, `v0.3.0`)*
- **Last Updated:** 2026-12-09
- **Default Execution Mode:** `research` (`live` execution disabled and blocked)

---

## 1. Completed Work

### Phase 0 & Phase 0.1 *(Tagged `v0.1.0`)*
- Established modular-monolith architecture, governance docs, `quantedge.core` (immutable config, unified loading, recursive log sanitization), minimal CLI, and AST boundary tests.

### Phase 1A & Phase 1A.1 *(Tagged `v0.2.0`)*
- Canonical contracts & registry (`src/quantedge/market_data/`), `Int64 * 10_000` fixed-point encoding (`ADR-012`), `O(N)` session-aware aggregation, vectorized validation, atomic Parquet/DuckDB POC (`src/quantedge/storage/`), and 1M-row benchmarks (`0.9730s` validate, `0.9661s` 5m agg, `0.4111s` 60m agg, `0.3601s` 1d agg).

### Phase 1B (`v0.3.0`): Provider Abstraction, Security Hardening & Bounded FYERS Verification
- **Dependency (`pyproject.toml`, `uv.lock`):** Added `httpx>=0.27,<1.0` for a minimal, strictly typed read-only REST client (`ADR-014`); bumped package metadata to `0.3.0`.
- **Configuration & CLI (`core/config.py`, `cli.py`, `.env.example`):**
  - Added validated FYERS non-secret configuration (`fyers_plan`, `fyers_token_file`, `fyers_api_base_url`, timeouts, retries, max request day limits, optional rate-limit overrides).
  - Updated CLI phase label to `phase-1b-ingestion-foundation` while keeping `health-check` strictly offline (`broker_connectivity_checked: false`, `market_data_verified: false`).
  - Added local auth CLI commands: `fyers-auth-url`, `fyers-exchange-auth` (interactive `getpass` hidden redirect input), and `fyers-auth-status`.
- **Provider-Independent Contracts (`src/quantedge/ingestion/contracts.py`, `exceptions.py`, `http.py`, `rate_limiter.py`):**
  - Defined `HistoricalDataProvider`, `ProviderSymbolResolver` (`RegistrySymbolResolver` with `resolve_provider_symbol_for_range`), `ProviderCapabilities`, `AuthenticationState`, `HistoricalCandleRequest`, `HistoricalCandleResponse`, `RequestProvenance`, `HttpTransport`, and `MultiWindowRateLimiter` (conservative Standard & Prime defaults).
- **FYERS Adapter, Auth Security Patch & Empirical Fixes (`fyers_auth.py`, `fyers_client.py`, `fyers_adapter.py`, `probe.py`, `ADR-015`–`ADR-017`):**
  - Implemented FYERS v3 manual OAuth auth flow (`06:30 IST` daily expiry, `0600` local token storage + `0600` single-use expiring CSRF `state`), read-only `GET /data/history` REST client (`parse_float=Decimal`, backoff + jitter + `Retry-After`, `HTTP 422 / code=-50` -> `InvalidHistoryRequestError`), canonical normalizer (`EQUITY`/`INDEX`, `1m`/`1d`, `AdjustmentStatus.UNVERIFIED`, `1D` midnight-UTC session mapping), and bounded `CoverageProbe` workflow.
- **Phase 1B.2 Cumulative HTTP Attempt Reconciliation (`2026-12-09`):**
  - **Network-enabled live HTTP calls to `api-t1.fyers.in`:** **24 / 24** total (`1` Step 1 `RELIANCE 1m` sanity + `22` Step 2 probe matrix + `1` Step 3 `RELIANCE 1m` 364-day depth check; `0` network retries triggered; `20` returned `200 OK`, `4` returned `HTTP 422 / code=-50`).
  - **Local sandboxed socket-blocked attempts (never reached network):** **25** `ProviderNetworkError: ConnectError` attempts (`1` Step 1 + `23` Step 2 under `max_attempts=23` cap with `max_retries=1` + `1` Step 3).
- **Empirically Verified Findings vs Remaining Assumptions:**
  - *Empirically Verified:* Live auth (`AUTHENTICATED`, `200 OK`) across `NSE:RELIANCE-EQ`, `NSE:TCS-EQ`, `NSE:HDFCBANK-EQ`, `NSE:SBIN-EQ`, `NSE:INFY-EQ`, `NSE:NIFTY50-INDEX`; `1m` bar-open UTC timestamps (`09:15 IST = 03:45 UTC`); Dec 2026 `1m` payloads include `15:30–15:39 IST` post-close bars (`385/day` vs `375` regular; quarantined by `ExchangeCalendar`); Dec 2025 `1m` ended at `15:29 IST` (`375/day`); `1d` midnight-UTC epochs (`00:00:00 UTC`) aligned to NSE session bounds (`ADR-017`); `NIFTY50` zero volume normalized to `None` + `NULL_VOLUME`; Standard `1m` lookback cutoff around `365` days (`200 OK` at `364d`, `422 / -50` at `366d`); `1d` depth >= `3` years (`2023-11-09..12-08`); retroactive `1:1` bonus adjustment (`RELIANCE` `2024-10-28`, `HDFCBANK` `2025-08-26`) rounded to `0.01` INR.
  - *Assumed / Unverified:* Cash-dividend adjustment behavior (`AdjustmentStatus.UNVERIFIED` preserved), unadjusted raw price availability, full-universe >3y `1d` depth, Prime `1m` depth beyond 1 year, illiquid mid/small-cap zero-trade intervals, official NSE holiday & special-session feeds, point-in-time Nifty 50/500 constituents & delistings, and FYERS retention/licensing terms.

---

## 2. Pending Tasks

- **Phase 1B Complete (`v0.3.0`)** — awaiting owner approval before beginning Phase 1C.
- **Phase 1C (Pending Owner Approval):** Production historical Parquet/DuckDB warehouse, regular-session (`09:15–15:30 IST`) vs post-close (`15:30–15:39 IST`) ingestion filtering/quarantine policy, persistent cross-process rate-limit quota ledger, verified NSE holiday & Muhurat calendars, dividend/corporate-action verification, delisted instruments, point-in-time Nifty 50/500 constituent ledger, and licensing sign-off.

---

## 3. Outstanding Limitations & External Requirements

1. **Corporate-Action Adjustments:** Split/bonus adjustment is empirically confirmed (`0.01`-INR rounding), whereas cash-dividend adjustment remains unverified (`AdjustmentStatus.UNVERIFIED`) and raw unadjusted equity history is not provided by FYERS.
2. **Special Trading Sessions & NSE Calendars:** Holiday skips (`2025-08-27`) and reduced-volume Diwali Muhurat trading (`2024-11-01`) were observed in data, but official NSE holiday & special-session schedules remain external Phase 1C dependencies. Regular-session validation also flags recent `15:30–15:39 IST` post-close bars as `OUTSIDE_SESSION_BOUNDS`.
3. **Historical Constituents & Delisted Instruments:** Verification covered 6 surviving Nifty 50 symbols only; survivorship-free point-in-time Nifty 50/500 membership and delisted symbols remain unimplemented.
4. **Historical Coverage Depth:** FYERS Standard `1m` history is capped around `365` rolling days (`422 / -50` beyond 1 year), and only 3-year `1d` lookbacks on 4 liquid symbols were tested; full-universe coverage and Prime `1m` depth remain unverified.
5. **Data Licensing & Operational Auth:** FYERS API v3 retention/storage terms post-subscription and daily manual `06:30 IST` 2FA login requirements for future automated/cloud runs remain unresolved governance items.
6. **Numerical Risk Thresholds:** All `[OWNER_APPROVAL_REQUIRED]` limits in `docs/RISK_POLICY.md` remain pending.

---

## 4. Next Recommended Action

1. Review Phase 1B finalization, `v0.3.0` metadata, Git status, and proposed commit message.
2. Approve and commit/tag Phase 1B (`v0.3.0`) if satisfied.
3. Authorize Phase 1C implementation and confirm policy for `15:30–15:39 IST` post-close bars, NSE holiday/constituent/corporate-action external sources, and whether >1y `1m` intraday depth is needed.
