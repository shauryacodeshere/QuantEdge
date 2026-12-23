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
  - Use the decision-scoped `build_adjustment_view` API for verified split and bonus research views. Rebuild each feature history with the action inventory and raw observations available at its own decision cutoff. Applying a single retrospective factor series across earlier decisions leaks later actions into absolute prices, volumes and liquidity features.
  - Split and bonus adjustments use reciprocal price and share-volume factors. Derived share volume can be fractional after a reverse split. Use original prices and observed quantities for execution, fees, liquidity and accounting. Preserve missing volume, and withhold views requiring dividend, rights, merger or demerger methodology.
  - The legacy price-only helper remains available for existing exploratory callers. Its output does not supply decision-scoped evidence for this methodology.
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

- Reserve the final contiguous 10% provisionally under the 60/20/10/10 split. Freeze actual boundaries before development and extend the data window when regime coverage or effective sample size is insufficient.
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

### Phase 3A rolling feature availability

Only complete canonical buckets with a visible observed calendar entry can enter a window. Replay applies its configured effective availability rule before feature evaluation. Unknown availability is unavailable to the feature engine. Estimated candle availability requires permission and is marked across the lookback. A future row fails the batch before state advances. Duplicate observations in one decision are rejected, and subsequent late, duplicate or overlapping observations cannot change an emitted feature or enter the current window.

Gaps and incomplete or unusable inputs reset the affected rolling state. The default resets at each exchange session boundary. Optional adjacent-session carry requires a complete previous session tail, the opening bucket of the next session, and explicit observed closure records for intervening dates. Missing trading sessions, scheduled intraday breaks and unverified calendar gaps interrupt the window. View lookups return only the current decision's latest result for that instrument and timeframe. Cross-timeframe inputs require the explicit Phase 3B.2 alignment policy below.

Provider-adjusted or unverified adjustment bases require explicit compatible specifications and carry the retrospective adjustment limitation in their manifest. An as-of candle timestamp cannot establish when a retrospectively adjusted price or volume first became known. Absolute price, volume, liquidity and threshold research remains subject to ADR-040 and its independent raw-execution and point-in-time evidence requirements.

### Phase 3B.1 core indicator conventions

| Indicator | Initialization, calculation and first valid sample |
|---|---|
| SMA and ROC | Existing SMA averages N closes. ROC uses the existing fractional N-period return, (close − prior close) / prior close, from N + 1 closes. |
| EMA | The first value is the mean of N closes. Subsequent values update with alpha 2/(N+1). |
| RSI | Wilder-smoothed mean gains and losses start with N close-to-close changes (N + 1 closes). The formula is 100 × mean gain / (mean gain + mean loss). Defaults to 14. All gains give 100, all losses give 0, and a flat window gives 50. |
| MACD | Fast and slow close EMAs use SMA seeds. The line is fast minus slow, first valid at the slow period. The signal is an EMA seeded with the first signal-period MACD values. Histogram is line minus signal. Signal and histogram warm up at slow + signal − 1 closes. Defaults are 12/26/9. |
| True range and ATR | The first valid OHLC bar after reset uses high − low. Later bars take the largest of high − low, absolute high − prior close, and absolute low − prior close. ATR seeds with the mean of N true ranges and smooths with Wilder alpha 1/N. Defaults to 14. |
| Bollinger bands | SMA ± multiplier × population standard deviation of N closes. The middle is SMA. Defaults are 20 and 2. Constant prices collapse the bands to SMA. |
| Return volatility | Sample standard deviation (N−1 denominator) of N simple close-to-close returns, requiring N + 1 closes. The default is 20 returns. The timeframe specifies the return frequency. There is no annualization. Constant returns produce zero. |
| Z-score | (Close − window mean) / population standard deviation over N closes, default 20. A constant window emits zero. |

A missing candle, incomplete candle, invalid close, or unusable availability resets the instrument/timeframe window under Phase 3A rules. Missing or inconsistent open/high/low resets the range calculations while eligible close-only features continue. Nonpositive closes are invalid before percentage division. With adjacent-session carry enabled, true range includes overnight repricing only if the prior session tail and current opening bucket satisfy the existing verified continuity requirement. Missing trading sessions and mid-session gaps start a new range series. A late candle cannot repair or overwrite an emitted indicator. A recursive feature carries estimated provenance from its seed and subsequent updates until reset. Rolling-window provenance ages out once the contributing samples leave the window.

For closes 10, 11 and 10, EMA(2) emits 10.5 then 10.1666667. For a valid session carry from close 100 to a bar with high 111 and low 109, true range is 11. If the prior true range was 2, ATR(2) seeds at 6.5. Without continuity the new bar starts at high − low = 2.

### Phase 3B.2 advanced indicator conventions

All calculations use methodology 1.0 and complete, eligible candle buckets. The shared contiguous stream policy applies to OBV, MFI and directional smoothing. The default resets at the session boundary. Verified adjacent-session carry may include an overnight change when explicitly enabled. A missing observation interrupts the chain. VWAP and same-slot RVOL follow their own session rules.

| Indicator | Calculation and validity |
|---|---|
| Approximate candle session VWAP | Sum volume × (high + low + close)/3 and divide by cumulative volume, in price units. Start at the canonical session open and span documented breaks. Zero-volume candles contribute no weight. Zero cumulative volume is unavailable. Missing volume, invalid OHLC or a missing bucket makes the rest of that session unavailable. The typical-price approximation cannot recover trade-level VWAP. |
| Trailing relative volume | Divide current volume by the mean of the previous N contiguous valid volumes, default 20. The first result requires N prior bars. Zero is a volume observation. A zero mean is unavailable. Missing volume resets the baseline. |
| Same-slot relative volume | Divide current volume by the mean of the last N eligible volumes at the same IST bucket-opening minute on the same instrument and timeframe, default 20. Count full-width regular-session intraday buckets. Skip missing slots and exceptional sessions. Evaluate before appending this candle. A zero mean is unavailable. |
| OBV | Start at zero. Add current volume for a higher close, subtract it for a lower close, and hold for a flat close. Output is in traded-volume units. Zero volume has no effect. Missing volume resets OBV. |
| MFI | Assign current typical price × volume to positive or negative flow according to the change in typical price. A flat typical price contributes to neither. Output is 100 × positive flow ÷ total directional flow over N transitions, default 14. First valid at N + 1 eligible OHLCV candles. Positive-only and negative-only flow yield 100 and 0 respectively. No directional flow yields 50. Missing volume or invalid OHLC resets the chain. |
| +DI, −DI, ADX | Use the larger positive movement from high advance and low decline, with ties contributing zero. Smooth TR, +DM and −DM with the mean of N transitions and Wilder alpha 1/N. DI is 100 × smoothed movement ÷ smoothed TR. DX is 100 × absolute DI difference ÷ DI sum. ADX seeds at the mean of N DX samples and uses Wilder alpha 1/N. Default N is 14. DI needs N + 1 candles and ADX needs 2N. Zero TR gives zero DIs and zero DI sum gives zero DX. Missing or invalid OHLC resets smoothing. |
| Rolling Pearson and beta | Use N consecutive paired fractional close returns, default 20 and minimum 2. Pearson divides centered cross-products by the product of centered norms. Beta divides the same cross-products by benchmark centered squares. A constant benchmark makes both unavailable. A constant asset gives unavailable correlation and zero beta when benchmark variance is positive. |
| Benchmark-relative returns | Arithmetic excess is asset return minus benchmark return. Geometric relative return is (1 + asset return)/(1 + benchmark return) − 1. Units are fractions for one matched interval. A zero benchmark growth denominator is unavailable. |
| Opening gap | Divide the first canonical bucket's open by the verified prior trading session's eligible final close, then subtract one. Require raw prices, point-in-time action coverage and observed closure records for intervening dates. Missing prior close, missing action evidence and identified action discontinuities have distinct reasons. Emit at the completed opening candle's effective availability. |
| Session progress | Divide scheduled elapsed active trading seconds at candle close by scheduled active seconds, using the observed calendar revision visible at the decision. Exceptional sessions use their own segments. Breaks contribute no seconds. Without calendar evidence the result is unavailable. |

A backward join requires the dependency's close at or before the target close and its actual effective availability at or before the decision. At equal closes, stage eligible inputs in the same decision before joining. Freshness applies to both dependency timestamps. An unusable latest observation interrupts the lookup. Benchmark return pairs require exactly matching start and end closes. The paired rolling window restarts on a mismatch. Delayed source inputs cannot reissue earlier target rows.

With typical prices 101 and 110 and volumes 1 and 3, candle VWAP is 107.75. A slot volume of 60 against prior slot volumes 10 and 20 gives relative volume 4. Asset and benchmark returns of 20% and 10% yield 10 percentage points of arithmetic excess and about 9.09% geometric relative return. Adding a pair of 0% and 0% gives correlation 1 and beta 2.

Provider-adjusted prices and volume retain their retrospective basis limitations. Time-based availability does not establish the historical vintage of adjusted inputs. Opening-gap coverage must come from verified reference evidence for authoritative research.

### Phase 3C deterministic regime conventions

Trend direction uses (fast EMA − slow EMA) ÷ slow EMA, a fractional spread. The default direction band is [−0.005, 0.005]. Values below the band are bearish and values above it are bullish. Equality enters the neutral band. Positive, warmed-up EMA values are required. Trend strength measures ADX independently of direction. The default weak and strong cutoffs are 20 and 25, with weak below 20 and strong above 25. The inclusive band is transitional. Strength is unknown while ADX warms up.

Volatility uses normalized ATR (Wilder ATR ÷ close) or an explicitly selected candle-frequency sample return volatility feature. Neither measurement is annualized. Keep the last N contiguous eligible volatility measurements, default 100. Compute quantiles on the prior window before adding the current measurement. Sort ascending and interpolate linearly at zero-based index (N − 1)p between its adjacent values. Defaults are p = 0.25 and p = 0.75. A value below the lower quantile is low and above the upper quantile is high. Equality is normal, including when the cutoffs coincide. For prior values 0.01 and 0.03 the default cutoffs are 0.015 and 0.025. A current value of 0.04 is high and joins the reference only after classification. Warm-up needs a full prior reference and one current eligible measurement.

No hysteresis and one observation to confirm are the defaults. With hysteresis enabled, a confirmed outer label survives toward the center by its margin. Entry into the other outer label requires crossing its boundary by the same margin. From the middle label, extend both boundaries outward by the margin. Direction uses fractional spread units, strength uses ADX points, and volatility multiplies the quantile band width by its configured margin factor. Confirmation requires consecutive eligible observations agreeing on the same candidate for each dimension. An initial pending label stays unknown, and an already confirmed label remains visible during a pending change only while current evidence is sufficient. With a 10% direction threshold, 2.5 percentage points of hysteresis and two confirmations, a neutral state needs two spreads above 12.5% to turn bullish. A confirmed bullish state requires two readings at or below 7.5% to move back to neutral, unless the bearish threshold is crossed.

Each stream uses native, completed feature values at the same close. Freshness tests nominal close and effective availability against the decision with the same rule as backward feature alignment. An asset or lower-timeframe tick without a native benchmark observation cannot confirm a benchmark label. Unknown labels distinguish insufficient warm-up or missing dependencies, stale age and invalid values. A bad or stale native input resets its dimension and clears the volatility reference when the volatility input is affected. An unrelated decision with no native row only affects what that decision can see. The next native gap or session reset follows the existing feature continuity policy. Historical adjusted data retains its vintage and adjustment limitations. These thresholds are research conventions. The labels describe observations and carry no probability or sizing interpretation.

### Phase 3D.1 baseline intraday hypotheses

The plugins run independently on exploratory raw-price cash-equity replay. Each uses a completed native candle with observed availability and an exchange schedule visible at that decision. The entry deadline is the earlier of the configured minutes after session opening (default 120) and the accounting square-off cutoff (default five minutes before close). A working entry must be recognized strictly before the deadline. Signals default to a one-minute timeframe, two consecutive confirmations and a 60-second maximum candle-close age. Delays advance the earliest eligible execution bar. Missing or ineligible candles break setup continuity. Estimated inputs cannot qualify an entry or feature-based exit. Warm-up feeds indicator state and allows opening-range construction, but it never emits orders or counts entry confirmations.

| Strategy | Setup and entry | Exit |
|---|---|---|
| Opening Range Breakout | Observe every eligible candle from the session opening through the 15-minute default range. Freeze the maximum high once the final range candle is complete. Confirm consecutive closes strictly above that high. An incomplete range cannot qualify. One signal consumes that breakout until a later eligible close returns to or below the range high. | A fill-relative protective stop or pre-close square-off. |
| VWAP Trend Following | Require the fast EMA above the slow EMA (defaults 9 and 21). A close at or just below approximate candle VWAP arms a pullback, within a default 0.3% VWAP tolerance. Confirm consecutive closes strictly above VWAP with the EMA trend intact. A close below the tolerance or loss of the EMA trend cancels the setup. | A fill-relative protective stop, a completed close at or below valid VWAP, fast EMA at or below slow EMA, or pre-close square-off. Missing feature evidence leaves the standing protection in place. |
| Statistical Mean Reversion | Within a 20-close SMA and population Z-score window, arm at Z ≤ −2. Confirm consecutive rising closes with Z ≥ −1 while price remains below the current mean. Reaching the mean before confirmation cancels the setup. | A fill-relative protective stop, a resting limit at the SMA fixed at the entry decision, a timed exit after 30 minutes from actual entry execution, or pre-close square-off. The replay can act on the duration only after the fill is recognized and an eligible execution opportunity arrives. |

The optional trailing RVOL floor uses 20 prior eligible candles by default. VWAP can also require a minimum ADX with default period 14. Optional regime filters require fresh, sufficient bullish direction for breakout and VWAP, or weak trend strength for mean reversion. Missing, stale, invalid or estimated filter evidence blocks entry. All filter minima are inclusive, and the optional filters default off.

Initial stop distance is 1% of the signal close by default. An optional ATR multiplier overrides that distance and requires positive native ATR (default period 14). The portfolio rounds the distance up to the instrument tick and sizes from the configured INR risk budget divided by that distance, rounded down to a whole lot. Available cash, estimated fees, single-position and gross-exposure limits may reduce size. Working buy notional counts toward estimated gross exposure. The stop level is rounded down from the actual fill price less the planned distance. The mean limit is rounded up from the target. If the entry fill is already at or above that target, submit an ordinary market exit when eligible. A stop distance and a risk budget are planning inputs. Gaps, slippage, charges, execution delays and insufficient volume can increase actual losses.

Research examples from the synthetic integration fixtures include a 48-share breakout entry at ₹103 and gap-stop fill at ₹97, despite a ₹100.95 trigger. A 23-share VWAP entry at ₹105 exits at ₹102 after trend invalidation. A 43-share reversion entry at ₹92 reaches a ₹93.70 limit and fills at the ₹94 opening price. The fixtures use shortened windows to make replay events easy to inspect. Results from programmed paths do not establish a tradeable edge.

### Phase 3D.2 baseline delivery hypotheses and passive controls

The strategies use completed observed daily candles for decisions and a separate intraday timeframe for execution. The fixed equity universe is declared with a source and a known-at timestamp no later than replay start. Tradability is checked for the decision date. This is a nominated ex-ante basket, so the caller must substantiate historical membership and avoid selecting survivors. The named analytical benchmark is a separate replay instrument. An index can contribute observations and features while retaining its non-tradable status.

| Strategy | Entry and selection | Exit and terminal treatment |
|---|---|---|
| EMA Trend Following | Compare native daily EMA(20) and EMA(50), configurable. Enter on the first positive fast-minus-slow spread after a nonpositive spread on the immediately preceding observed trading session. Both readings must be valid. Optional entry gates are a minimum ADX (period 14 by default) and sufficient observed bullish benchmark direction for the same close. | A negative spread after a nonnegative spread on adjacent eligible sessions exits. Initial stop defaults to 2 × ATR(14) below the actual fill. Optional trailing stop proposes close − multiplier × ATR, rounded down to a tick. Only higher effective stops replace the current stop. A market exit is requested after 90 elapsed calendar days by default, measured from entry execution once the fill is known. |
| Relative Strength Momentum | Compound the existing geometric benchmark-relative return over 20 consecutive matched daily intervals by default. Rank descending by that fractional score, with instrument ID ascending for ties. Optional absolute momentum requires a strictly positive ROC over the same lookback. The optional benchmark regime gate requires sufficient observed bullish direction. The default rebalance uses the Friday close and skips weeks without an eligible Friday. Weekdays and top K (default three) are configurable. | Exit held names outside the selected top K. Cancel working entries that drop out. Count current holdings and working orders against K and defer new allocations when a slot has yet to clear. Use an initial ATR stop with the same default 2 × ATR(14) convention. |
| Buy-and-hold | At the first common eligible active session close, earmark equal cash budgets across the configured basket. The configurable total allocation fraction defaults to 100% of available cash. Each leg is sized with estimated charges, whole lots and exposure caps. Entry gaps, partial fills and rejections can change realized weights. Unallocated cash stays in the portfolio, without retries or rebalancing. | Keep acquired shares through the evaluation window and value them at the last session's observed execution-timeframe closing mark. Exit charges are recognized only when an actual exit fills. |
| Cash-only | Hold the initial capital in cash throughout the same replay window. Supported interest is zero. | Terminal cash equals initial capital, with no market exposure or charges. |

Daily feature windows carry only across verified adjacent exchange sessions. Missing or invalid inputs interrupt warm-up. Crossover comparison needs two adjacent warmed spreads. Momentum needs its configured number of consecutive exact matched intervals, positive ATR for each ranked candidate, and full nominated-universe coverage at a single nominal close. The common cutoff defaults to 900 seconds after that close. Readings can arrive separately before the cutoff. If a benchmark arrives after a dependent daily evaluation, the missing aligned return stays missing and the cohort cannot use it. No fill, rank or regime is carried forward as a substitute. Warm-up decisions advance feature and ranking state and suppress orders.

Entry orders use one eligible IOC opportunity within a configurable seven-calendar-day wait. Sizing uses the existing available cash, fees and exposure caps. All delivery sale proceeds remain restricted until the explicit synthetic or verified settlement calendar releases them. A held position is protected only after its fill is recognized and the new order reaches an eligible bar. Stops carry through observed session transitions using the simulator's delivery-only carry lifetime. A gap can execute below the stop level. A triggered remainder remains marketable. A tightened stop cannot apply to the candle that produced it. Terminal inventory is marked without an invented sell, and unresolved working orders are cancelled and recorded. A terminal holding requires a fresh observed closing mark.

Known corporate actions affecting the covered trading universe during the replay are rejected before strategy execution. Explicit action coverage and a clearing calendar distinguish missing evidence from an empty event ledger. Distribution reinvestment and share/cash adjustments are outside these baseline hypotheses. Gross returns are trading P&L before recognized charges divided by opening capital. Net returns use the fully reconciled terminal equity, including open holdings and unsettled cash.

### Phase 3D.3B integrated synthetic comparison

Use one sealed synthetic market snapshot per scale, with identical capital, replay dates, eligible equity universe, price-return index and observed session-close endpoints for the seven strategies. The first ten sessions are causal warm-up. Analytics includes that flat-cash pre-roll in the common sample. Intraday strategies warm up their session-specific features each day and must flatten before close. Delivery strategies carry daily features across observed consecutive sessions, keep restricted settlement and value open positions at the final observed close. Cash-only accrues zero interest. The index supplies observed daily regime and relative-strength dependencies and exact close endpoints for offline analytics. It remains non-tradable.

Comparison outputs preserve native metric statuses, reasons and warnings. Net return uses terminal equity and gross return adds recognized charges back through gross trading P&L. Closed episode statistics describe completed episodes. Open exposures, unsettled balances, two-sided turnover and simulator diagnostics remain visible. Protection measurements use the existing Phase 3D.3A evidence rules. Correct OHLC execution ordering and ledger reconciliation establish deterministic simulator behavior. Market realism still depends on observed intrabar timing, available liquidity, exchange/broker behavior and authorized execution-quality data.

Future news research will compare quantitative-only and sentiment-enhanced variants with the same dates, eligibility and costs. Report a common-coverage ablation and a deployment-coverage result to expose the effect of missing news. Freeze label definitions, event availability, extraction and decay before untouched holdout evaluation. Separate observed neutral sentiment from no qualifying article or an uncovered source interval.

### Phase 3E.1 experiment interpretation

Use a pinned replay configuration, a shared registered feature set covering all trial configurations, and a fresh strategy instance per trial. Treat the registry as an audit of search exposure, including failed attempts and objective rejections. Valid analytics metrics drive hard constraints and Pareto evaluation. Unavailable metrics fail the relevant constraint or objective. An exploratory non-dominated front remains in-sample evidence. This infrastructure does not establish an untouched holdout or authorize tuning against one.

For a prepared synthetic EMA bundle, use the offline experiment commands from the checkout that produced its source identity.

```sh
uv run --offline --locked quantedge experiment-plan --bundle bundle.json
uv run --offline --locked quantedge experiment-run --bundle bundle.json --registry trials.sqlite --warehouse warehouse
uv run --offline --locked quantedge experiment-status --bundle bundle.json --registry trials.sqlite
uv run --offline --locked quantedge experiment-resume --bundle bundle.json --registry trials.sqlite --warehouse warehouse
uv run --offline --locked quantedge experiment-results --bundle bundle.json --registry trials.sqlite --warehouse warehouse
```

Pass `--trial-id` to status for individual trial evidence. A restart can reuse a verified replay whose ID reached SQLite. A replay orphaned before that write can require another attempt. Before large-scale real-data optimization, review orphan discovery and whether uniform subsets are required instead of the seeded traversal.

### Phase 3F.1 chronological evaluation

Rolling training windows advance by the configured step. Expanding windows retain the original first session. The separation gap excludes its sessions from training evaluation. Test warm-up can read immediately preceding sessions, including the gap, only after parameter selection has been persisted. Training starts flat at its first session and has no additional pre-window warm-up. Purging keeps only observations whose outcomes are available by the inclusive training close. Strictly forward-only training uses no post-evaluation embargo. A later fold may train on earlier completed test periods under its own chronology.

A replay values terminal holdings at the verified observed close. It creates no synthetic liquidation fill and carries no exposure or order into the next independent test. Pending orders follow existing cancellation and expiry rules. The test begins with fresh capital and records only evaluation equity. Fold costs and closed trades come from the existing analytics definitions. Combined return compounds fold growth, and combined drawdown uses the running peak over the streamed normalized path. Combined risk ratios are unavailable and each fold retains its metric status and warnings.

The initial CLI accepts a bounded synthetic EMA bundle with an observed calendar and full synthetic no-corporate-action coverage. Bundle preparation and command examples are exercised by the integration fixture. Use `walk-forward-plan`, `walk-forward-run`, `walk-forward-status`, `walk-forward-resume` and `walk-forward-results`. Use `--bundle` for every command, `--registry` for all except planning, and `--warehouse` for run, resume and results. Status accepts `--fold-id`.

### Phase 4A.1A financial labels and temporal partitions

A candidate decision uses the calendar session close. The entry reference is that session's observed daily close, available by the decision itself. Later arrivals may support future labels within the configured lag, but cannot rewrite earlier features or supply an earlier decision close. Other timeframes and benchmark and regime features retain their originating methodology and effective availability. Features can keep explicit nulls or exclude rows. No imputation, scaling or selection is fitted.

Fixed-horizon return is future close divided by the entry reference minus one. Binary labels are positive strictly above the configured threshold. Three-class labels are bullish strictly above the upper threshold, bearish strictly below the lower threshold, and neutral at both boundaries and between them. A triple barrier uses fixed return fractions around the decision price. A gap through a barrier resolves at the observed open. A single intrabar touch uses the barrier reference and records the candle close as its outcome timestamp because exact touch time is unknown. A candle touching both barriers after an opening inside the range is ambiguous. A full horizon with no touch resolves at its final close. The first unavailable or invalid required candle prevents looking past it. Overnight moves within the next trading session contribute to the theoretical label and do not imply executable fills or post-cost returns.

Use disjoint train, validation and test session windows, with optional final holdout and explicit gaps. Instruments sharing a decision timestamp share its partition. Features may use past observations across a separation gap. Targets cannot use outcomes or availability after their partition closes. Purged targets are redacted before persistence. The development training reader returns eligible training labels only, and normal reporting exposes no holdout label distributions. The holdout partition is reserved for later authorized evaluation.

### Phase 4A.1B baseline evaluation

Join only the requested label's eligible rows. Reject missing rows or fit median numeric and most-frequent categorical imputation exclusively on training. Optional standard scaling uses a unit scale for constant features. One-hot vocabulary is learned in training, with explicit reject or all-zero handling of unknown categories. Class-balanced weights are fitted by supported classifiers using training labels.

Select once on the chronological validation partition. Regression reports MAE, RMSE, R-squared and directional sign accuracy. Classification reports accuracy, balanced accuracy, macro precision, recall and F1, class support, confusion, ROC-AUC, log loss and binary Brier score. Columns follow the fitted sorted classes. Multiclass AUC uses macro one-vs-rest. Low sample or class support is unreliable and undefined metrics stay null. These checks measure coverage and do not establish statistical independence or executable trading value. Probability calibration requires separate chronological evidence.

### Phase 4A.1C historical inference

A validation-selected model becomes eligible only after its training and validation cutoffs and at or after its explicitly simulated availability. Actual file creation and registry time do not imply historical usability. The synthetic inference commands consume only verified test features. Feature columns retain the training order and their point-in-time methodology. Missing values follow the fitted policy. Future, stale, incompatible or ineligible inputs are rejected. Predictions apply the frozen pipeline on one native thread and do not represent executable actions or calibrated market forecasts.

## Acquisition-first research protocol

Retain Opening Range Breakout, VWAP Pullback (VWAP Trend Following), Mean Reversion, EMA Trend Following and Relative Momentum (Relative Strength Momentum). Compare against buy-and-hold and cash using comparable evaluation windows and capital. Measure parameter stability across neighboring configurations, folds and regimes. Select for repeatable net economic value after costs and for capital preservation.

Use chronological train, validation, test and untouched holdout partitions, provisionally 60/20/10/10. Fit on training, select on validation, and assess frozen choices on development test data. Use walk-forward folds only within development data. Purge outcomes crossing cutoffs, apply separation gaps and use embargoes where overlapping information windows warrant them. Warm up with causally available history and exclude warm-up trades and performance from evaluation. Reserve the final holdout for one evaluation after freezing the complete research specification.

| Provisional screen | Research criterion |
| --- | --- |
| Expectancy | Positive net expectancy, including out of sample and under increased costs |
| Profit factor | > 1.3 |
| Sharpe, Sortino and Calmar | > 1, > 1.5 and > 1 respectively |
| Maximum drawdown | Preferably < 15% |
| Walk-forward consistency | At least 70% profitable folds |
| Sample adequacy | Preferably 200 or more closed trades, with dependence and effective sample size reported |

These criteria guide research judgment. They confer no guaranteed acceptance or live authorization. Require realistic fees, slippage, liquidity and execution delays, with corporate-action and survivorship-bias controls. Resolve protective-order latency and intrabar ambiguity before authoritative validation. Stress-test higher costs, slippage, delays, reduced liquidity, gaps, missing data, parameter perturbations and market regimes.

Start ML research with trade filtering. Compare technical-only, technical-plus-ML and news-enhanced variants on equivalent samples, costs and risk assumptions. News requires explicit licensing, point-in-time availability and leakage controls. Retain additions only with demonstrable incremental out-of-sample economic value. An untouched final holdout and appropriately licensed paper or forward testing are prerequisites to considering live deployment.

### Portfolio loss-control research

The Phase 5C.1 limits use the same net equity as accounting, including unrealized marks and charges. Period loss uses verified closing equity before the period, and drawdown tracks the high-water mark across recorded valuations. The resolution and availability of these valuations bound the observed drawdown and halt timing. Synthetic results assess policy behavior at these boundaries. Live thresholds and execution effects still require independent owner approval and evidence.

The governed synthetic replay evaluates orders against explicit complete policies and records order-level decisions and observed protection latency. Compare planned risk, realized loss and adverse price evidence separately. A simulated stop can execute through its trigger at a gap, while OHLC extremes inside an uncovered candle may have ambiguous timing. The historical warehouse replay does not carry the governed result's execution attestation.

For Phase 5D.2C synthetic intraday experiments, report each owner and product separately and reconcile them to the portfolio. Record scheduled close, observed availability, decision cutoff, earliest eligibility and fill-recognition times. Report working liquidation, actual partial fills, remaining basis, charges and residual inventory as separate evidence. Candle coverage and modeled liquidity constrain square-off. A terminal position valued at an observed mark still incurs market exposure and provides no evidence of an executable exit.

Phase 5D.2D adds an opt-in synthetic warehouse research workflow for compatible signal strategies. Pin the synthetic seal, fixed universe or archived as-of constituents, feature configuration, risk policy, fee and settlement evidence, strategy binding and software identity. For correlation admission use consecutive observed RAW M1 closes with exactly aligned intervals. Missing intervals contribute no return, and late observations cannot revise a committed decision. The run starts with fresh capital before warm-up; strategies see owner-specific inventory and emit no execution requests during warm-up.

Report portfolio drawdown from causally valued observations and keep data coverage limitations alongside charges and owner-level results. Scheduled exits need observed full-bar liquidity. Treat incomplete terminal valuation and residual liquidation as failed evaluation outcomes for research selection. The separate result contract cannot be supplied to the legacy experiment or walk-forward artifact pipelines. Synthetic results support engineering verification. Predictive performance and tradeability require verified real-market evidence.

Use the governed logical research digest to compare independently sealed copies of equivalent synthetic datasets. Use the full physical provenance digest when citing the exact artifact. Coverage includes a valid closing observation processed within the bound grace and valuation age. An accepted late final minute can supply the last same-session return once. The session boundary still breaks the return sequence and prevents an overnight return from being inferred.

Strategy metadata is scoped to the decision cutoff. Use the observed lifecycle timestamp to distinguish an announced future event from its later economic effect. Undated provider aliases, future specifications and source revision records remain gated. The current synthetic DP fee is assigned to the first qualifying owner sell per instrument-day. Strategy-level comparisons can therefore depend on sell order even when the aggregate charge is identical.
