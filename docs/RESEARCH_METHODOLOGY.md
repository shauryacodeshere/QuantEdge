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
  - Use split/bonus-adjusted series for continuous return/indicator computation, while executing simulated fills and lot/tick checks using unadjusted (or explicitly factor-scaled) point-in-time contract prices and quantities.
  - Flag unverified corporate-action jumps (e.g., >20% overnight gap without recorded action) as data-quality blockers.

---

## 6. Point-in-Time Data Discipline

- Every dataset record must respect `availability_time`.
- Fundamental data, index rebalancing announcements, F&O lot-size revisions, and corporate actions may only influence decisions on or after their public `availability_time`.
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
