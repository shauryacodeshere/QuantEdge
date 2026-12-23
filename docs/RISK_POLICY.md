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

## Phase 5A.1 pre-trade validation

The independent evaluator accepts a single-leg, long-only INR cash-equity backtest proposal with an explicit versioned policy and decision-scoped evidence. Policy supplies the maximum ages for market and account data and an opt-in reduction setting for exits. The provisional numerical risk settings above are separate research proposals.

- New buys require an observed raw price, dated tradable instrument evidence, a planned tick-aligned stop below the decision reference and any entry limit, and the portfolio accountant's reservation estimate inclusive of fees and any applicable slippage buffer. The stop is a planning input. The approval does not attach or guarantee a protective order.
- Sells qualify as risk-reducing through current, unreserved eligible inventory and reconciled working orders. A backed exit can proceed without a market quote or cash estimate because those inputs are unused. A stop-limit sell requires its limit at or below its trigger. Missing, future-known or stale account evidence, competing reservations that exceed holdings, and duplicate working submissions block admission. Explicitly enabled reductions round down to a whole lot.
- A pre-trade approval is a point-in-time verdict. The opt-in simulator entry point rebuilds evidence and still submits through the existing accountant and simulator checks.

Standard strategy replay, managed exits and coordinated pairs retain their current paths. Expiring approvals, durable deduplication, atomic reservations across concurrent callers, and revalidation after partial fills or state changes remain open before enforcement can cover every path. Portfolio sizing, exposure and loss limits, kill switches, paper and live authorization remain separate controls.

## Phase 5A.2 independent sizing and exposure

Research callers explicitly opt into policy schema `1.1.0` and supply four equity fractions for per-trade planned risk, instrument exposure, gross exposure and combined planned open risk. They may supply fractions up to one. The earlier `1.0.0` admission contract retains its original checks. None of the provisional percentages above is a configured default or live limit.

- The evaluator caps a buy at its requested quantity, rounded down to whole lots. Market entries use the accountant's slippage-buffered reference for entry-to-stop risk. Limit entries use the limit. New position value uses the greater of the entry bound and the observed market mark. Planned stop distance excludes exit slippage and charges. Planned loss can be exceeded through price gaps, delayed protection and execution costs.
- Marked equity uses ledger cash plus holdings at fresh observed raw marks, rounded to paise per holding. The instrument and gross caps count held shares at their marks and unfilled buys at their entry bounds. Combined planned risk counts held shares from mark to planned stop, unfilled buy shares from entry bound to planned stop and the proposed addition from entry bound to its stop. Each held position needs a current plan, known by the decision time, covering its entire quantity. Unresolved or already breached stop evidence blocks additions.
- Cash sizing uses the accountant's exact consideration, fees and applicable slippage reserve for each candidate quantity. Settled cash available for a new buy already excludes pending reserves and restricted sale proceeds. Pending fees and reserved capital therefore affect cash once and do not add a second position notional. Working sells do not free projected cash or exposure before filling. An unmatched pending buy or an unreconciled reservation blocks additions. Partial fills can require fresh evidence or leave an underfunded remainder that blocks further buys.
- Backed exits retain the existing inventory and working-order checks even if the exposure snapshot, marks or buy cash quotation are missing. Approval and reduction authorize the evaluated quantity at one decision point. They do not install protection, reserve cash or guarantee execution.

Only the opt-in simulator boundary uses this policy. Existing accounting and execution admission still apply and may be stricter. Stale approvals, concurrent submissions, risk changes during partial fills and mandatory integration of all order paths remain open. Sector, correlation and strategy-allocation limits remain separate work.

## Phase 5B.1 sector and correlated exposure

Research policy `1.2.0` adds independently enabled sector and positive-correlation caps as fractions of current marked equity. Each eligible buy takes the strictest whole-lot result across these caps and the earlier cash, trade-risk, instrument, gross and combined-risk limits. Existing holds contribute fresh marked notional and pending buys contribute the remaining quantity at their entry bound. Multiple records for the same instrument contribute to one notional total. Pending sells do not release exposure. The accounting ledger retains authority over cash and reservations.

- Sector membership uses a pinned taxonomy and observed, verified classification evidence for the proposal and every instrument with exposure. Resolve the latest effective date already known by the decision, then the latest availability for that date. A conflicting latest record, an expired classification or an unverified classification blocks new exposure. Classifications effective after the decision's exchange-local date or available after the decision are ineligible.
- The correlation cap covers the proposal instrument itself plus each exposed instrument whose direct Pearson correlation with the proposal meets the strictly positive configured threshold. Membership is inclusive at the threshold and does not extend through indirect links. Each instrument contributes once even if it has both held shares and pending buys. Negative and weak estimates provide no offset. A portfolio without other exposed instruments is evaluated on its own notional and needs no pair estimate.
- Pair estimates use fractional simple returns of the configured timeframe, matched on both interval endpoints. A lookback in elapsed seconds limits interval starts. All samples must have been observed and available by the decision. Missing intervals are left unfilled. Pairs require an explicit minimum count and a recent latest matched interval. A missing series, an invalid/overlapping history, an insufficient or stale pair, or zero variance blocks new exposure. The caller must omit returns that cross unresolved input discontinuities or corporate actions. These estimates can shift sharply and do not guarantee future diversification.

Inventory-backed exits use the existing exit validation regardless of missing concentration evidence. Sector limits and empirical dependence remain research controls. Protection activation, stale approvals, simultaneous admission, partial-fill revalidation and mandatory integration across order paths remain open.

## Phase 5B.2 strategy capital and planned-risk allocation

Research policy `1.3.0` requires an explicit capital and planned-risk ceiling for each named strategy, the intraday and positional groups, and a portfolio cash reserve floor. All limits are fractions of decision-time marked equity. Each strategy has one group mapped to the explicit order product, with INTRADAY mapped to intraday and DELIVERY mapped to positional. Strategy and group ceilings may overlap. They do not earmark or transfer cash. A strategy must satisfy its own and its group's ceilings and all enabled portfolio controls. No numerical limits are enabled by default.

- Held capital uses current marked value. Pending buy capital uses the greater of the remaining buffered consideration and the recorded cash reserve. Proposed capital uses the greater of the new projected notional and the accountant's exact cash quote, inclusive of fees. The cash reserve floor uses settled cash remaining after the exact quote. Existing reservations are already deducted from settled cash available for the proposed buy.
- Strategy and group planned risk use held mark-to-stop and pending entry-to-stop distances. Shared-instrument held shares use the existing plan for the full holding and are split by surviving acquisition-lot quantities. Historical fill cost and estimated stop loss are separate. The planned-risk limit offers no guarantee of maximum realized loss.
- The simulator joins each surviving acquisition lot to its recorded buy order and fill ID. It uses the accountant's admitted product and the order's strategy ID for pending buys. Missing or inconsistent ownership, including seeded holdings without a matching buy order, blocks new allocated exposure. Inventory-backed sells retain the existing account-wide reservation and FIFO lot-consumption behavior. A sell's strategy label does not confer ownership of the lot it consumes. Pending sells do not release budgets.
- A single-cutoff research batch processes exits first. Within each side class, lower numeric priority runs first, then lexical strategy ID and intent ID. Duplicate IDs or idempotency keys within the batch are rejected before submission. Each admission sees the actual cash and pending orders left by earlier submissions. The batch is sequential and has no concurrency or atomic rollback guarantee.

Protection activation, stale approvals, concurrent admission, partial-fill revalidation and mandatory integration across execution paths remain open.

## Phase 5C.1 portfolio loss limits

Research policy `1.4.0` requires explicit daily and weekly loss limits, ordered drawdown warning, review and emergency thresholds, a valuation age limit and operator IDs. Existing sizing remains required. Concentration and allocation controls may be configured alongside loss controls. The provisional percentages are separate from policy configuration.

Daily opening equity is the previous verified regular session close carried forward to the new session. The first session of the calendar week uses the same close as its weekly baseline. This counts overnight changes in the period in which they first become observable. Initial setup is explicit at the verified opening of the first trading session of an exchange-local ISO week. The monitor requires an eligible close and observed evidence of intervening closed dates before rolling a baseline. A missing or changed close boundary or a missed trading session blocks new exposure. A journal with missing continuity requires reconstruction from verified chronological evidence. No new reference value is substituted. The high-water mark spans all observed sessions and survives recovery and operator reset.

Loss is the nonnegative decline divided by its baseline. Equity comes from the accountant's cash plus marked holdings and reconciles to opening book equity plus net realized and net unrealized P&L. Transaction costs are already reflected in these values. Cash availability and settlement rules remain separate. Snapshots and underlying marks must meet age and causality checks. Hard decisions use inclusive thresholds.

- Persisted emergency halts take precedence, followed by weekly halts, daily halts, evidence failures, review, warning and normal. Valid nonpositive equity and hard drawdown trigger an emergency. Authorized operators may trigger a manual emergency and trusted system callers may record an emergency with a reason.
- Daily and weekly triggers latch through their own periods, even if equity recovers. A verified rollover clears the relevant latch and immediately tests the new period. Warning and review reflect current drawdown and allow otherwise eligible orders. Invalid evidence blocks entries while it remains unresolved.
- An emergency stays active across sessions and restarts. Reset requires an allowed operator ID and a recorded explanation, a fresh valid recovered valuation at the reset cutoff, drawdown below the hard threshold, cleared period latches and no pending buys. It preserves the prior peak and period baselines. Operator identity is a trusted local research input.
- Halted accounts can still submit inventory-backed exits. Cancelling outstanding buy remainders is a separate simulator action. Operators must invoke it before allowing pending orders to proceed to another execution step. It releases buy reservations, preserves filled inventory and leaves sell orders eligible. The halt itself has no liquidation step.

The opt-in simulator requires a monitored valuation at the proposed decision cutoff and checks that it still matches accounting before permitting a new buy. The caller must supply verified calendar evidence and feed each valuation and required closing boundary. Production enforcement still needs protection activation, stale approval handling, concurrent admission, partial-fill revalidation, strategy ownership and mandatory integration across execution paths.

## Phase 5C.2 mandatory synthetic risk enforcement

The governed replay requires sizing, sector and correlation controls, strategy and group allocation, and persistent loss limits in the bound policy. It supports explicit-stop delivery IOC entries and one verified owner per live instrument position under the current FIFO ledger. Entry scale-ins, simultaneous ownership, coordinated targets and intraday run in the separate historical simulator profile or require further governed integration. Advisory policy selection and generic direct entry are unavailable on a governed simulator.

The approval includes the requested intent, scoped portfolio and reservations, valuation evidence, policy and loss checkpoint. Local serialization covers approval through order acceptance. Before matching, a material economic change, loss checkpoint change, stale quote, lost reservation or invalid price prevents the outstanding buy from filling. An earlier fill can invalidate a competing buy even when it was admitted against shared headroom. Governed IOC remainders are cancelled after the first opportunity rather than repriced. The fill remains in the ledger. A still-eligible stop can gap through its trigger and transact at the modeled opening price.

A recognized entry immediately creates one stop for its filled quantity. The earliest eligible bar starts at or after recognition. Abnormal protection installation or a failed cancellation stops new exposure on that simulator. A cancellation failure preserves the order and reserve for retry. On an observed persistent halt, the governed batch automatically attempts buy cancellation and retains protective sells. It never retroactively changes a fill. Local cancellation changes the simulator's state and cannot establish when an external venue would acknowledge cancellation.

The [execution matrix](RISK_EXECUTION_MATRIX.md) defines owner-authorized market replacement during an emergency and the handling of unknown ownership. Sub-bar adverse price paths, entry-bar exposure, synthetic execution assumptions, crash recovery of working orders and broker-level guarantees remain unresolved.

### Phase 5D.1A interim enforcement

Authoritative warehouse execution remains closed pending integration of mandatory risk controls. Authoritative signal-only replay retains its data and research governance requirements. An attached loss monitor binds ordinary admission and pending entry matching, including in the partial-risk profile. Buy cancellations run through the existing lifecycle and a failed cancellation preserves its reservation while blocking subsequent buy activity. Inventory-backed protective sells remain eligible. The [execution matrix](RISK_EXECUTION_MATRIX.md) documents how each route is reported.

### Phase 5D.1B reservation-aware matching

The governed synthetic matcher now gives co-batched entries a fresh decision against recognized holdings and outstanding quantities. Current market, reference and stop evidence must still qualify at recognition. A matching candidate can use its own reserve while other orders remain charged to their budgets. Recognized fees and the resulting equity change feed all portfolio limits. A smaller eligible quantity can fill while the IOC remainder cancels. Unexpected book changes, reservation discrepancies and newly recorded halts block matching. The simulator uses modeled event time, exit precedence and the established admission sequence to resolve ties.

### Phase 5D.1C protection failure response

After a committed fill, failure to reserve the intended stop blocks new exposure and journals a system emergency halt. Recognized fills, fees and settlement obligations remain in the ledger. Failed BUY cancellation retains the order and cash reservation and leaves it ineligible to match. Existing backed exits remain eligible subject to their regular checks. Recovery can submit one inventory-backed market exit for the uncovered whole-lot quantity after fresh evidence. Working or partially filled recovery orders continue to carry reservations. Recovery completion leaves the emergency halt in force.

### v0.8.0 release scope

Governed local synthetic delivery binds the complete independent risk policy. The partial-risk profile covers configured checks or a loss-monitor attachment and retains ordinary raw admission and DAY gap-up fills subject to existing simulator constraints. Its valuation cadence depends on the caller. Both profiles carry explicit execution fingerprints, and authoritative warehouse execution remains blocked. See the [audit disposition and execution boundaries](RISK_EXECUTION_MATRIX.md).

Phase 5D.2A can explicitly bound closing observation delay for local governed replay. A verified economic close finalizes only at the processing cutoff with complete, timely evidence. A pending or expired close blocks new exposure and preserves existing latches. A stop awaiting activation does not support another risk-increasing decision. A full observed bar can still be required after activation, leaving the elapsed and intrabar exposure visible. [Execution matrix](RISK_EXECUTION_MATRIX.md)

Owner-selective governed delivery verifies each held strategy's active stop before accepting risk. The portfolio uses the lowest verified stop as its conservative shared-instrument bound. Separate owner allocation uses each owner's actual reserved stop. Orders that await protection eligibility or liquidation cannot support new exposure. Emergency exits remain tied to an explicit verified owner. [Execution matrix](RISK_EXECUTION_MATRIX.md)

### Phase 5D.2C intraday and emergency controls

The opt-in local synthetic profile requires the full governed policy, causal close handling, verified session evidence, explicit intraday allocation and owner-selective product accounting. Both admission and pre-match checks enforce the exclusive entry cutoff. Recognition at the cutoff is too late for a new intraday fill. Existing cash, fees, exposure and planned-risk constraints apply across products. Pending liquidation supplies no new-entry stop evidence.

An explicit operator listed by the loss policy can request account-wide or owner/product-scoped liquidation at a processed cutoff. The portfolio halt applies globally and its pending BUYs are cancelled. Scope limits which existing protective SELLs may be handed off. A failed cancellation or replacement preserves reservations and committed fills, blocks additional exposure and records the failure. Reset requires inventory and fault reconciliation. Unresolved intraday holdings remain visible at session end, with rollover blocked. Exchange and broker square-off, margin and settlement rules still require authoritative evidence.

Phase 5D.2D applies the same complete independent risk policy to the synthetic warehouse adapter. Exposure-increasing intents receive current independent admission and eligible working BUYs receive matching-time checks. Positive entry clock delays, managed strategy order routes and unsupported evidence fail closed. An operator command is an explicitly authorized synthetic input, effective after recognition at its stated processing cutoff. It preserves the existing portfolio halt, owner reservations and conservative liquidation semantics.

The Phase 5D.4 close mark rule uses the lesser of configured closing grace and maximum valuation age. The final observation must already be available when processed. Eligible delayed evidence can support valuation and future risk context. Matching the closed session remains gated. The synthetic DP fee follows the first qualifying seller convention and portfolio controls continue to use aggregate charged costs.
