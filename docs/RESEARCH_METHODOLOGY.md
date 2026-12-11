# QuantEdge — Quantitative Research Methodology

- **Document Version:** 1.0.0
- **Core Principle:** A backtest is not proof of edge; it is a falsification test. Assume every apparent alpha is spurious until proven robust out-of-sample after full transaction costs.

---

## 1. Chronological Data Splitting

- Random train/test splitting (e.g., standard k-fold CV) is **forbidden** for financial time series due to autocorrelation and regime leakage.
- Every dataset must be partitioned strictly chronologically into:
  1. **Development / Training Window** (feature exploration, model fitting)
  2. **Walk-Forward Validation Windows** (hyperparameter selection, strategy selection)
  3. **Untouched Final Holdout Window** (one-time out-of-sample confirmation; see Section 11)
- Record exact `train_start`, `train_end`, `test_start`, `test_end` UTC timestamps in `ExperimentMetadata`.

---

## 2. Walk-Forward Validation

- All candidate strategies and ML models must undergo **expanding-window** or **rolling-window walk-forward validation**:
  - Train/calibrate strictly on `[t0, t_k]`.
  - Evaluate out-of-sample on `(t_k + embargo, t_{k+1}]` without re-tuning on that window.
  - Stitch out-of-sample folds to assess stability across differing Indian market regimes (trending bull, high-volatility selloff, low-volatility range-bound).

---

## 3. Purging and Embargo

- When training ML models or multi-bar horizon predictors (e.g., forward return labels over horizon $H$):
  - **Purging:** Remove any training observations whose label evaluation window overlaps with the validation/test start time.
  - **Embargo:** Enforce a post-validation/pre-test buffer interval $\Delta_{\text{embargo}}$ to prevent serial correlation leakage between adjacent folds.
- Multi-timeframe features (e.g., 1d indicators joined onto 1m bars) must join strictly on `availability_time <= current_bar.availability_time` (e.g., previous completed daily close, **never** same-day daily close during intraday bars).

---

## 4. Survivorship Bias Prevention

- **Equities (Nifty 50 / Nifty 500):** Never evaluate historical strategies using *today's* index constituent list projected backward. Track point-in-time index membership history (`constituent_from`, `constituent_to`) as well as delisted, merged, or suspended stocks.
- **Derivatives (Future Phases):** Never test F&O strategies only on currently active expiries. Historical research must include **expired contracts** and full historical strikes/expiries as they existed at each `event_time`.

---

## 5. Corporate-Action Handling

- Raw unadjusted prices exhibit artificial drops on splits, bonuses, and large dividends; adjusted prices obscure actual tradable tick sizes and capital requirements.
- QuantEdge policy:
  - Maintain raw exchange prices and a separate verified corporate-action ledger (splits, bonuses, rights, dividends, mergers).
  - Use split/bonus-adjusted series for continuous return/indicator computation (via `CorporateActionLedger.adjust_raw_candles` using exact `Fraction`/`Decimal` ratios from `RAW` input only, keeping cash dividends strictly in `TOTAL_RETURN_RESEARCH` and never inventing formulas for rights/mergers/demergers), while executing simulated fills and lot/tick checks using unadjusted (or explicitly factor-scaled) point-in-time contract prices and quantities.
  - Never auto-adjust `AdjustmentStatus.UNVERIFIED` provider series (e.g., Phase 1B.2 FYERS series where split/bonus adjustment was observed on two symbols but dividend/raw conventions remain unverified).
  - Flag unverified corporate-action jumps (e.g., >20% overnight gap without recorded action) as data-quality blockers.

---

## 6. Point-in-Time Data Discipline

- Every dataset record must respect `availability_time`.
- Fundamental data, index rebalancing announcements (`HistoricalConstituentRegistry.constituents_known_as_of`), F&O lot-size revisions, instrument lifecycle events (`Instrument.trading_status_on`), and corporate actions may only influence decisions on or after their public `availability_time` (unknown historical availability stays `UNKNOWN`, never substituted by `ingestion_time`).
- Regular-session research subsets must exclude post-close (`15:30–15:39 IST`) and unverified-session bars via `filter_regular_session_candles`, and authoritative research datasets require `GovernanceStatus.is_authoritative_research_ready == True` plus an explicit `ReferenceSnapshot`.
- Event-driven backtest replay (`quantedge.backtesting`, Phase 2A) enforces a strictly monotonic `SimulationClock`, rejects `UNKNOWN` availability fail-closed, forbids `AUTHORITATIVE_BACKTEST` over synthetic/unverified data, prevents same-bar open execution of bar-close signals (`earliest_executable_time_utc >= decision_time_utc > bar_open_time_utc`), and ties every result to a deterministic `result_fingerprint_sha256`, sealed `snapshot_digest`, and `QualityReportRef`.
- **Event-Driven Execution Timing & Limitations (`quantedge.backtesting`, Phase 2B Audit):**
  - **Candle-Based Execution Limitations:** Bar-level OHLCV simulation lacks exchange L2 order-book depth and intrabar tick timestamps; conservative default simulation requires `require_limit_cross=True` (`allow_limit_touch_fill=False`), applies adverse `Decimal` tick-aligned slippage, and assumes fills occur strictly via bar participation caps rather than exact queue positions.
  - **Fill Recognition Timing:** QuantEdge explicitly distinguishes (1) order submission (`created_at_utc`/`accepted_at_utc`), (2) `earliest_executable_time_utc` (`>= accepted_at_utc`), (3) assumed execution opportunity (`fill_time_utc`, `bar_open_time_utc` for market/gap or `bar_close_time_utc` for intrabar triggers/limits), (4) candle availability (`bar.effective_availability_time_utc`), (5) fill recognition (`recognized_at_utc = max(effective_availability, fill_time)`), and (6) strategy visibility (`visible_to_strategy_at_utc >= recognized_at_utc`). Because completed candle OHLCV determines volume caps and trigger validity, strategy callbacks occurring before `recognized_at_utc` cannot observe fills.
  - **IOC & DAY Approximation:** On OHLC bars, `IOC` evaluates once against its first eligible completed `execution_timeframe` bar and cancels any unfilled/deferred remainder at `bar_close_time_utc` (recognized/visible at `effective_availability_time_utc`). `DAY` orders expire cleanly at verified session close / trading-day rollover while preserving partial fills.
  - **Inventory & Protective Exit Limitations:** Short selling remains disabled (`SELL` capped by long holdings; standalone sells reserve unreserved holdings and release them upon cancellation/expiration/partial fills). Coordinated stop+target exits via `submit_protective_exit_pair()` prevent double-liquidation across single-bar and multi-bar partial exits by cancelling remaining unbacked exits once holdings reach `0`, but represent bar-level inventory coordination rather than real-time exchange OCO guarantees.
- Point-in-time queries across versioned reference truths (`CorporateActionLedger.records_known_as_of`, `HistoricalConstituentRegistry.records_known_as_of`, `ExchangeCalendar.describe_date_as_of`) must evaluate the highest revision whose `availability_time_utc <= known_as_of_utc` so later restatements do not overwrite earlier historical state.
- Downstream datasets must clear workflow-specific `ResearchReadinessAssessment` gates (`EXPLORATORY_ANALYSIS`, `REPRODUCIBLE_BACKTESTING`, `POINT_IN_TIME_STRATEGY_RESEARCH`, `EXECUTION_PRICE_SIMULATION`, `TOTAL_RETURN_RESEARCH`); high raw candle coverage alone never implies research readiness when calendar, constituent, availability, adjustment, or licensing gates are incomplete.
- Future continuous futures series (for indicators) must use documented rollover rules (e.g., open-interest crossover or $N$ days before expiry) without peeking at future volume/OI peaks.

---

## 7. Transaction Costs & Slippage Modeling

Every research report must display **gross** vs **net-of-cost** performance using realistic NSE cost components:
- Brokerage charges (flat/percentage per executed order/leg).
- Securities Transaction Tax (STT) — asymmetric for delivery vs intraday equity, futures vs options (buy vs sell / exercise).
- Exchange transaction charges (NSE CM / NSE F&O turnover fees).
- SEBI turnover fees & stamp duty (state/central statutory schedules).
- GST on brokerage and exchange/SEBI fees.
- **Slippage & Market Impact:** Modeled explicitly as a function of bid-ask spread, bar volatility, and participation rate relative to bar volume (and option spread/liquidity for derivatives).
- **Sensitivity Mandate:** Any strategy that becomes unprofitable under a **1.5x–2.0x** cost/slippage stress multiplier is rejected as fragile.

---

## 8. Multiple-Testing Bias

- Testing dozens of indicators, parameter combinations, or ML architectures inflates false discoveries.
- Mandatory controls:
  - Log **all** experiment trials (including failed runs) in `ExperimentMetadata`.
  - Track total effective number of trials $N_{\text{trials}}$ per research hypothesis.
  - Evaluate **Deflated Sharpe Ratio (DSR)** / **Probabilistic Sharpe Ratio (PSR)** and bootstrap confidence intervals when comparing multiple parameter sets.
  - Penalize strategies that rely on narrow parameter "spikes" instead of broad parameter plateaus.

---

## 9. Overfitting Prevention

- Prefer simple, economically interpretable hypotheses with minimal free parameters before introducing ML complexity.
- Limit feature dimensionality relative to independent trade sample size.
- Require minimum trade count thresholds across multiple market regimes before considering statistical significance.
- Prohibit post-hoc rule additions tailored solely to eliminate specific historical drawdown days.

---

## 10. Robustness Testing

Before a strategy can advance past research:
1. **Parameter Stability:** Performance remains positive across $\pm 20\%$ perturbations of key parameters.
2. **Cost & Latency Stress:** Strategy remains viable under stressed slippage (1.5x–2.0x) and simulated 1-bar execution delay.
3. **Sub-Period & Regime Breakdown:** Verify returns are not driven by a single lucky month, single outlier stock, or single volatility spike.
4. **Monte Carlo Trade Resampling / Block Bootstrap:** Estimate distribution of expected max drawdown and ruin probability.
5. **Derivatives-Specific Stress (Future):** Test across implied-volatility regime shifts, expiry-week gamma spikes, and wide option bid-ask spreads.

---

## 11. Untouched Final Holdout Evaluation

- Reserve a contiguous chronological block (e.g., the most recent 15%–20% of available history, or at least 6–12 months) as an **untouched final holdout**.
- Researchers and optimization loops **must not** inspect, plot, or tune against the holdout set during development.
- The holdout set is evaluated **once** when a strategy is frozen for promotion. If it fails holdout criteria, the strategy is retired (or any redesign requires collecting fresh forward out-of-sample data before re-testing).

---

## 12. Paper-Trading Validation

- Passing historical holdout is necessary but **insufficient** for live deployment.
- Every promoted strategy must run in `paper` execution mode against live NSE market feeds for an owner-approved observation period to verify:
  - Live data feed alignment vs historical bars.
  - Real-time latency, order-state transitions, and slippage realism.
  - Zero look-ahead discrepancies between backtest fills and live paper fills.

---

## 13. Future Research Reference — FYERS Automate (Phase 3 & Phase 4)

During Phases 3 and 4, QuantEdge will review **FYERS Automate** solely as a curated source of candidate strategy hypotheses, feature ideas, and platform risk/execution patterns—never as pre-validated alpha.

Candidate ideas to evaluate:
- Opening range breakout (ORB) strategies.
- Gap-up and gap-down patterns.
- Cross-sectional momentum and Nifty 500 top-gainer strategies.
- ROC and ATR momentum signals, Money Flow Index (MFI) filters, MACD trend continuation, and linear regression reversal.
- Volatility and market regime filters.
- Structured entry/exit rules, execution algorithms, and risk-control mechanisms.

**Mandatory Research Safeguards:**
- **Zero Profitability Assumption:** No curated or vendor-published strategy may be assumed profitable.
- **Full Validation Gate:** Every candidate must undergo point-in-time feature construction, realistic NSE transaction-cost and slippage modeling, multiple-testing adjustment (DSR/PSR), walk-forward validation, and one-time untouched holdout evaluation (`Sections 1–12`).
- **Vectorized Screening vs Event-Driven Validation (Phase 2A Audit Note):** Future Phase 3 parameter searches may use vectorized Polars/NumPy screening for coarse exploratory pruning over large grids (where full ~`7,120` candles/s event-driven DTO replay across 1M+ multi-symbol rows would be bottlenecked), **but** vectorized screens must never replace full chronological event-driven `Strategy -> Portfolio -> Risk -> Fill` simulation for costed sizing, causality, and promotion decisions.
- **Portfolio Accounting & Cost Realism Caveats (Phase 2C):**
  - *RAW Execution vs Adjusted Backtests:* Portfolio fill & cash accounting requires unadjusted `AdjustmentStatus.RAW` prices in `AUTHORITATIVE_BACKTEST`. Backtesting with unadjusted FYERS `AdjustmentStatus.UNVERIFIED` or split-adjusted prices while simultaneously executing real share quantities distorts cash/share ratios and blocks held-position corporate-action `ex_date` crossings (`UnsupportedCorporateActionError`); dividends, splits, and broker settlement remain explicitly outside the simplified Phase 2C cash ledger until verified corporate-action cash/share adjustments are introduced.
  - *Transaction Costs & Settlement Timing:* Synthetic fee schedules (`FeeSourceStatus.SYNTHETIC_TEST`) are prohibited in `AUTHORITATIVE_BACKTEST`. `T_PLUS_1_RESTRICTED` delivery proceeds prevent unrealistic intraday compounding on unsettled sale proceeds unless `PARTIAL_IMMEDIATE_80PCT` (explicitly parameterized) is selected.
- **Scope Boundary:** No strategies from FYERS Automate are implemented, scraped, or tested during Phase 1B/2C; derivatives remain deferred until Phase 7.

## Phase 2D performance methodology 2D.1

**Population and reliability.** Evaluate a completed accounting run in INR. Read the initial and terminal observations and every intermediate row from its verified Parquet history. Strict mode rejects stale or incomplete valuations. The exploratory `allow_stale` policy accepts flagged stale marks and reports their count. Missing valuations, negative wealth, inconsistent cash and unsupported external flows fail evaluation under either policy. At every row, equity must equal cash plus positions and initial capital plus net realized and unrealized P&L. Opening seeded inventory without a reconciled opening capital base is unsupported.

**Sampling.** Simple interval return is ending equity divided by beginning equity minus one. Equal timestamps with the same equity retain the final state for the next interval and produce no extra return. The observation stream preserves overnight moves. Daily statistics use actual session closes supplied by the replay calendar in exchange-local time. The first performance interval can start at opening capital, including a mid-session start. Only successive certified closes enter standardized daily risk and daily benchmark samples. A missing close interrupts the chain. Partial-edge dates are reported. Older runs lacking closing-valuation attribution cannot supply verified daily statistics, even when they contain nominal session bounds. Month and year performance summaries compound successive observed day-end marks, including partial edge periods. Their start and end identify partial reporting periods. Monthly and annual risk sampling additionally requires the configured window to span the calendar period and no flagged partial dates. Whole-run compounded growth uses the terminal-to-opening wealth ratio, which telescopes exactly in the supported no-external-flow model.

**Annualization.** CAGR uses actual elapsed seconds divided by 86,400 × 365.2425. By default it requires 30 elapsed days. Short runs retain their absolute return. The default zero annual risk-free rate and zero minimum acceptable return are research assumptions. Convert each annual rate to a periodic rate with `(1 + annual_rate) ** (1 / A) - 1`. A defaults to 252 for session returns, 12 for monthly returns and 1 for yearly returns. Observation sampling requires an explicit A. Sample volatility uses n−1 degrees of freedom and scales by √A. Sharpe uses mean periodic excess return divided by its sample standard deviation, times √A. Sortino uses mean excess over the periodic target divided by the square root of the mean squared negative shortfall over **all** observations, times √A. The default minimum is two observations. Full-run Calmar uses CAGR divided by absolute maximum observed drawdown.

**Worked risk example.** With two periodic returns of −1% and +3%, zero targets and A = 4, the mean is 1% and sample variance is 0.0008. Annual volatility is 5.65685%, Sharpe is 0.707107, downside deviation is 0.707107%, and Sortino is 2.828427. The negative shortfall contributes 0.0001 and the positive return contributes zero before dividing by two.

**Drawdown.** Observe equity against its running peak including the opening observation. A recovered or equal high starts a new peak clock. The first strictly deepest trough wins ties. Track the worst percentage loss and largest INR decline separately. Duration uses elapsed seconds or observed local session-date steps. Underwater time runs from the peak to recovery or terminal observation. Recovery duration is measured from the deepest trough of a recovered episode. For 100, 100, 50, 50, 100, 300, 210 on successive days, the worst drawdown is 50% from the second 100, with a three-day full episode. The largest monetary loss is 90 from 300 to 210 and remains unrecovered. Candle observations bound the resolution. Intrabar extremes between marks are unknown.

**Trades and charges.** A completed episode starts when an instrument's long inventory leaves zero and ends when it returns to zero. Sum authoritative net realized exit deltas within the episode, including partial exits and intervening purchases. Holding duration uses recognition timestamps. Open episodes contribute no realized trade classification. Win and loss rates divide by all completed episodes including break-even trades, which also interrupt streaks. For net episode P&Ls of +20, −10 and 0 INR, win rate is one third, profit factor is 20/10 = 2, payoff ratio is 2, and expectancy is 10/3 INR. Profit-factor inputs sum positive and negative **net** episode P&Ls. Cost components come from accounting. Slippage is already embedded in execution prices. No fee-free simulation is inferred.

**Capital use.** Average exposure, cash allocations, invested time, position count and equity use the preceding observation weighted by elapsed wall time, including overnight gaps. The final observation has zero dwell time and participates in maxima. Zero elapsed duration leaves averages undefined. Long-only net exposure equals marked long holdings. Reserved and unsettled cash are components of total cash. Two-sided turnover divides total bought plus sold notional by time-weighted mean equity. Aggregate snapshots cannot determine historical instrument concentration.

**Benchmark.** Offline levels require source, version, price-return or total-return convention, session-local identity, timezone-aware observation and availability timestamps, and a verified point digest. This is retrospective attribution. The report retains the benchmark identity and convention. Intersect exact start/end instants for each daily return. Do not forward-fill levels. Missing endpoints and aligned sample size are reported. Compound wealth on matched intervals only. Noncontiguous comparisons cannot supply a full-window benchmark CAGR. Tracking error is the sample standard deviation of daily active returns times √A. Information ratio is mean active return divided by that standard deviation times √A. Regression uses daily portfolio and index excess returns against the same periodic risk-free rate. Beta is covariance divided by index variance. Annual alpha is the fitted periodic intercept multiplied by A, and R² is squared correlation. These benchmark statistics always use session returns, with an explicit benchmark session factor when supplied. The compatibility default inherits the portfolio factor for session sampling and uses 252 for other portfolio frequencies.

**Interpretation.** A zero denominator produces an explicit undefined or unbounded status. Insufficient, missing, unsupported and inapplicable results carry reason codes. Synthetic diagnostics do not establish profitability, execution readiness or permission to trade.

### Phase 2E.2A closing evidence and statistical reliability

Replay records the nominal close and the effective valuation time for the batch that completes all configured instruments' eligible final execution-timeframe bars. Delays follow replay availability policy. A late close must remain on its exchange-local date and precede later-session activity. The history row is read at its actual valuation timestamp. Daily comparisons use nominal economic close endpoints, including for standard offline benchmark levels. A missing close interrupts the statistical chain. The next valid close establishes a baseline and the following valid close produces a return.

For wealth 100 at the open, 110 at the first close and 121 at the second close, total performance is +21%. The two performance intervals are +10% each. Daily risk and benchmark comparison have one eligible close-to-close interval. A mid-session start produces an initial partial performance interval. Month/year performance retains observed movement over partial periods or gaps without inventing intermediate closing levels. A standardized month or year needs a complete calendar window, certified endpoints and no flagged dates within the period.

A calculated CAGR over less than 365.2425 days carries an extrapolation warning. The mathematical sample minimum and the configurable reliability warning threshold (30 observations by default) are independent. Warnings use the selected portfolio frequency and the actual number of benchmark-aligned close-to-close intervals. Crossing the warning threshold establishes no statistical guarantee.
