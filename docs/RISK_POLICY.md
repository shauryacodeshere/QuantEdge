# QuantEdge — Risk Management Policy

- **Document Version:** 1.0.0
- **Core Mandate:** Risk management is strictly independent of alpha generation and operates **fail-closed**. Capital preservation supersedes trade frequency or short-term return targets.

> **Governance Notice:** All specific numerical risk thresholds below are marked `[OWNER_APPROVAL_REQUIRED]`. Numerical parameters must never be finalized or relaxed without explicit approval from the project owner.

---

## 1. Independence & Fail-Closed Architecture

- The `risk` module receives `OrderIntent` proposals from `portfolio` and reads current `PortfolioSnapshot` and market-data health state.
- `strategies` and `models` **cannot** submit orders directly and **cannot** override `RiskDecision`.
- **Fail-Closed Behavior:** If any required input is missing, stale, inconsistent, or raises an unexpected exception (e.g., missing portfolio equity, missing instrument lot size, unverified broker reconciliation, NaN/Inf risk metric, or clock skew), `risk` **must reject** all new risk-increasing orders (`RiskDecision(status=REJECTED)`) and allow only verified risk-reducing/exit orders if safe, or halt entirely via the kill switch.

---

## 2. Core Risk Controls

### 2.1 Position Sizing
- Position size is determined by `portfolio` using volatility/risk-budget sizing (e.g., fixed fractional risk per trade capped by notional/margin ceilings) and verified independently by `risk`.
- Quantities must be positive integers aligned to `Instrument.lot_size` (`1` for NSE cash equity; contract lot size for F&O).
- **Per-trade max risk (% of total equity):** `[OWNER_APPROVAL_REQUIRED]`
- **Max single-instrument position notional (% of equity):** `[OWNER_APPROVAL_REQUIRED]`

### 2.2 Portfolio Exposure & Concentration
- Enforce caps on:
  - **Gross exposure** (sum of absolute position notionals / equity): `[OWNER_APPROVAL_REQUIRED]`
  - **Net directional exposure** (net signed notional / equity): `[OWNER_APPROVAL_REQUIRED]`
  - **Sector / single-underlying concentration** (aggregated across cash equity + futures + delta-adjusted options sharing the same `underlying_id`): `[OWNER_APPROVAL_REQUIRED]`
  - **Intraday vs overnight exposure** (stricter overnight limits for gap risk): `[OWNER_APPROVAL_REQUIRED]`

### 2.3 Maximum Daily Loss
- Track intraday `daily_realized_pnl + daily_unrealized_pnl` net of estimated transaction costs.
- When daily loss breaches the configured threshold (`[OWNER_APPROVAL_REQUIRED]`), `risk` automatically rejects all new opening `OrderIntent`s for the remainder of the trading day and triggers an automated flatten/alert protocol per owner configuration.

### 2.4 Maximum Drawdown
- Track rolling drawdown from `peak_equity` (high-water mark).
- Define two tiers:
  - **Soft drawdown throttle** (reduce position sizing multiplier, e.g., 50%): `[OWNER_APPROVAL_REQUIRED]`
  - **Hard drawdown circuit breaker** (halt automated trading and activate kill switch pending owner review): `[OWNER_APPROVAL_REQUIRED]`

### 2.5 Liquidity & Market-Impact Constraints
- Reject or cap orders whose quantity exceeds a maximum participation fraction of recent average bar volume (`[OWNER_APPROVAL_REQUIRED]`) or minimum average daily turnover (`[OWNER_APPROVAL_REQUIRED]`).
- Enforce maximum allowable bid-ask spread (`[OWNER_APPROVAL_REQUIRED]`) and `max_slippage_bps` price-collar limits (`[OWNER_APPROVAL_REQUIRED]`).
- For illiquid option strikes, enforce minimum open interest and volume thresholds (`[OWNER_APPROVAL_REQUIRED]`).

### 2.6 Duplicate-Order Prevention
- Every `OrderIntent` carries a deterministic `idempotency_key` (derived from `strategy_id`, `instrument_id`, bar `event_time`, side, and sequence).
- `risk` and `execution` reject duplicate `idempotency_key` submissions within the active cooldown/deduplication window (`[OWNER_APPROVAL_REQUIRED]`), and enforce a maximum order-rate limit per minute and per session (`[OWNER_APPROVAL_REQUIRED]`).

### 2.7 Stale-Data Rejection
- Compare `MarketEvent.event_time` / `availability_time` against system clock (for `paper`/`live`) and verify market session status.
- If market feed age exceeds maximum staleness tolerance (`[OWNER_APPROVAL_REQUIRED]`), or if sequence gaps/corrupt OHLC invariants are detected, `risk` rejects all opening orders fail-closed.

### 2.8 Emergency Kill Switch
- Dual-trigger kill switch:
  1. **Manual Kill Switch:** CLI command, API endpoint, or local sentinel flag immediately halts new order submission and optionally cancels all open orders / flattens positions.
  2. **Automated Kill Switch:** Triggered on hard drawdown breach, runaway order loop, repeated broker rejections, unrecoverable reconciliation drift, or critical feed failure.
- Once tripped, the kill switch persists across process restarts and requires explicit owner reset.

### 2.9 Broker Reconciliation
- Before starting `paper`/`live` trading and periodically during active sessions (`[OWNER_APPROVAL_REQUIRED]` interval):
  - Reconcile local `Order`, `Fill`, `Position`, and cash/margin ledger against broker state.
  - Any unexplained discrepancy in position quantity, open order status, or cash balance immediately blocks new opening trades (`UNKNOWN_RECONCILE` / kill-switch alert) until resolved.

---

## 3. Instrument-Specific & Derivatives Risk Controls (Future Phases)

Because QuantEdge is designed to support NSE futures and options in addition to cash equities, `risk` supports policy specialization by `instrument_type`:

### 3.1 Margin & Collateral Management
- Track SPAN + Exposure margin, cash-to-collateral ratio (NSE 50:50 cash/collateral rule awareness), and intraday MTM margin buffers.
- Maintain minimum free-margin reserve (`[OWNER_APPROVAL_REQUIRED]` % of total capital) to absorb MTM swings and prevent forced broker square-off.

### 3.2 Portfolio-Level Greeks & Tail Exposure
- Aggregate and cap net portfolio Greeks across all derivatives sharing an underlying and portfolio-wide:
  - **Net Delta notional limit:** `[OWNER_APPROVAL_REQUIRED]`
  - **Net Gamma / Short-Gamma stress limit** (particularly near expiry): `[OWNER_APPROVAL_REQUIRED]`
  - **Net Vega limit** (volatility spike sensitivity): `[OWNER_APPROVAL_REQUIRED]`
- Prohibit uncovered (naked) short option exposure unless explicitly authorized by an owner-approved risk policy (`allow_naked_short_options = False` by default).

### 3.3 Multi-Leg Execution & Partial-Fill Risk
- Multi-leg option/spread `OrderIntent`s must declare `execution_atomicity`:
  - `ATOMIC_OR_UNWIND` or `SEQUENTIAL_HEDGED_FIRST` (execute protective/illiquid leg before short leg when configured).
- If one leg fills and a hedge leg fails/rejects/partially fills beyond tolerance (`[OWNER_APPROVAL_REQUIRED]` seconds), `execution` + `risk` trigger an automated protective unwind or hedge-completion order and halt new multi-leg entries.

### 3.4 Expiry, Exercise & Settlement Risk
- Enforce pre-expiry cutoff windows (`[OWNER_APPROVAL_REQUIRED]` minutes/days before expiry) to block opening trades in expiring contracts and close or roll positions subject to physical delivery risk (NSE stock F&O physical settlement margin surge).
- Account for STT differences on exercised ITM options in India.

---

## 4. Live-Trading Authorization Gate

`execution_mode = "live"` is **disabled by default** and **blocked in Phase 0**. Live trading may only be enabled in a future phase after **all** of the following conditions are met:

1. Phases 1–6 (Data, Backtesting, Research, ML/Models, Independent Risk, and Paper Trading) are implemented and verified against `TESTING_POLICY.md`.
2. Strategy has passed untouched final holdout evaluation (`RESEARCH_METHODOLOGY.md`) and sustained successful `paper` trading validation (`[OWNER_APPROVAL_REQUIRED]` minimum trading days).
3. All `[OWNER_APPROVAL_REQUIRED]` risk limits are explicitly configured and signed off by the project owner.
4. Broker reconciliation, emergency kill switch, and crash-recovery tests pass end-to-end.
5. Explicit multi-factor startup guard (environment flag + explicit owner confirmation token/acknowledgment) is satisfied.

> **Phase 2C Clarification:** `PositionSizingPolicy` and cash/concentration parameters introduced in `portfolio` during Phase 2C (`FIXED_NOTIONAL`, `PERCENT_OF_EQUITY`, `STOP_DISTANCE_RISK`, optional `max_single_position_pct` / `max_gross_exposure_pct` research bounds) are configurable **synthetic/research-only** sizing aids and cash-reservation checks. They do **not** constitute approved production numerical limits (`[OWNER_APPROVAL_REQUIRED]` remains locked) and do not replace the independent Phase 5 `risk` gatekeeper (`RISK_POLICY` daily loss limits, drawdown circuit breakers, stale-data blocks, or persistent kill switch).

## Provisional research settings

Express risk budgets, exposure caps and loss thresholds as percentages of portfolio equity under documented research conventions. Daily and weekly losses use the corresponding opening equity baseline. Drawdown uses the equity high-water mark.

| Control | Proposed research setting |
| --- | --- |
| Planned risk per trade | 0.25–0.5% |
| Combined planned open-position risk | Maximum 2% |
| Individual stock exposure | Maximum 10% |
| Sector exposure | Maximum 25% |
| Daily and weekly loss halts | 1.5% daily and 3% weekly |
| Drawdown review and halt | Review at 5%, halt at 10% |
| Leverage | None initially |

These values are proposed research inputs. Live policies require explicit owner approval. The preferred 15% research drawdown screen is a strategy evaluation criterion. Simulations applying the proposed 10% halt must enforce it independently. Stop-loss orders cannot guarantee a maximum realized loss because gaps, liquidity and latency can change fills. Live trading remains disabled pending explicit authorization and sufficient validation.
