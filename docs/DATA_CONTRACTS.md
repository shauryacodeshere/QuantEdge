# QuantEdge — Data Contracts Specification

- **Document Version:** 1.0.0
- **Contract Schema Version:** `1.0.0` (SemVer)
- **Validation Framework:** Pydantic v2 (strict validation at boundaries) + Polars/Parquet typed schemas

---

## 1. Cross-Cutting Contract Policies

### 1.1 Temporal Semantics & Timestamp Provenance

To eliminate look-ahead bias and guarantee auditability, QuantEdge separates market occurrence, historical observability, and system processing timestamps:

| Timestamp | Meaning | Required On |
| --- | --- | --- |
| `event_time` | When the market event occurred on the exchange (UTC, ISO-8601). For `MarketCandle`, **`event_time == bar_close_time`**. | All market, signal, and execution contracts |
| `availability_time` | Earliest UTC time the information became observable and usable by a strategy/model without future leakage. For historical replay, `availability_time >= bar_close_time`. | `MarketCandle`, `MarketEvent`, `OptionChainSnapshot`, features |
| `ingestion_time` | Wall-clock UTC time when raw data was downloaded/received from an external provider. **Never confuse `ingestion_time` with historical `availability_time`.** | Raw/normalized ingested datasets |
| `processing_time` | Wall-clock UTC time when QuantEdge validated, transformed, or processed the record in a pipeline or execution run. | All normalized, risk, order, fill, and experiment records |

**Non-negotiable invariants:**
1. All persisted and contract timestamps must be **UTC-aware** (`tzinfo=UTC`). Naive `datetime` objects are rejected at all contract boundaries.
2. During research, feature calculation, ML training, and backtesting at simulation clock `T`, a module may **only** read records where `availability_time <= T`.
3. **Never fabricate historical availability timestamps:**
   - Distinguish **observed** availability (`availability_source = OBSERVED`, captured during live/paper streaming when the message actually arrived) from **estimated** availability (`availability_source = ESTIMATED_RULE`, derived deterministically for historical bars via exchange close + conservative publication delay, or `UNKNOWN` when vendor timing is unverified).
   - Carry explicit `timestamp_provenance` metadata on ingested datasets documenting vendor bar-timestamp convention (e.g., whether vendor returned bar-open IST shifted to bar-close UTC).
4. **Session-Aware Timeframe Aggregation:**
   - Resampling `1m` candles into `5m`, `15m`, `30m`, `1h`, or `1d` bars must convert to **`Asia/Kolkata` (IST, UTC+05:30)** at aggregation boundaries and align strictly to NSE regular session windows (`09:15–15:30 IST`, never bridging overnight gaps, holidays, or pre-open/post-close sessions into regular intraday candles).
   - Aggregated bars inherit `bar_open_time` from the first constituent bar, `bar_close_time` (`event_time`) from the final constituent bar, and `availability_time` from the latest constituent `availability_time`. Incomplete end-of-session bars must set `is_complete = False` or be explicitly tagged.

### 1.2 Financial Precision, Storage Encoding & Vectorized Analytics

**Unrestricted binary floating-point arithmetic (`float`) is prohibited for exact financial accounting.**

QuantEdge separates **exact financial accounting** from **vectorized analytical calculations**:

| Domain Layer | Representation | Precision, Scaling & Validation Policy |
| --- | --- | --- |
| **Exact Financial Accounting** (`Order`, `Fill`, `Position`, `PortfolioSnapshot`, brokerage, taxes, cash, margin, realized/unrealized PnL) | `Decimal` (constructed from `str` or `int`, never `float`) | Minimum 4 decimal places (`0.0001` INR) internally; tick-aligned on order submission (`ROUND_HALF_UP` or side-conservative rounding); `ROUND_HALF_EVEN` to 2 decimal places (`0.01` INR) only at final cash settlement/reporting. |
| **Discrete Contract Boundaries** (`Instrument`, `TradingSignal`, `OrderIntent`, `RiskDecision`, `Order`, `Fill`) | Pydantic v2 models with `Decimal` / `int` fields | Strict per-object Pydantic validation (`extra="forbid"`). |
| **Bulk Historical Market Data Storage** (Parquet / DuckDB analytical tables) | **Phase 1A Benchmark Decision:** Either fixed-point `int64` scaled by `10,000` (four-decimal `1e-4` INR precision, distinct from `100`-unit paise scaling) OR Arrow/Parquet `Decimal(18, 4)` | **Note:** Paise scaling (`100` units per INR) and four-decimal scaling (`10,000` units per INR) are **not interchangeable**—NSE tick/sub-paise calculations and fee accruals require `10,000` (`0.0001` INR) precision. Exact Parquet column encoding (`int64 * 10_000` vs `Decimal(18, 4)`) will be finalized via Phase 1A precision and scan-performance benchmarks. |
| **Vectorized Analytical Calculations** (`features`, `models`, `research` bulk scans) | Polars / NumPy `float64` (finite-checked) or scaled numeric columns | Allowed for rolling indicators, returns, ML features, covariance matrices, and option Greeks where high-throughput vectorized throughput is required. **Avoid per-row Pydantic and Python `Decimal` object overhead** on multi-million-row historical bars; enforce **schema-level and vectorized batch validation** (null checks, `high >= low`, monotonic timestamps, session bounds) in Polars/DuckDB instead. |
| **Quantities & Lot Sizes** | `int` | Cash equities: integer shares (`>= 1` for orders). Derivatives: integer units divisible by active `lot_size`. |

### 1.3 Raw vs Adjusted Prices & Point-in-Time Corporate Actions

- **Raw Exchange Series (`RAW`):** Persisted canonical candles store exact unadjusted exchange prices and volumes as traded on each historical date. Fill simulation, tick alignment, slippage, and capital/margin checks **always** operate on raw point-in-time prices.
- **Point-in-Time Corporate-Action Ledger:** Splits, bonuses, rights, dividends, and mergers are stored as discrete `CorporateActionEvent` records carrying `ex_date`, `announcement_time` (`availability_time`), `action_type`, and `adjustment_factor`.
- **Adjusted Analytical Views (`SPLIT_ADJUSTED` / `TOTAL_RETURN`):** Continuous return and technical-indicator series are computed dynamically (or materialized as versioned views) using **only** corporate actions whose `availability_time <= T` at simulation time `T` (preventing backward leakage of future split/dividend announcements).
- **Schema Evolution & Versioning:** Every contract carries `schema_version: str` (SemVer `MAJOR.MINOR.PATCH`). Additive optional fields increment `MINOR`; breaking changes increment `MAJOR`, require an ADR in `docs/DESIGN_DECISIONS.md`, and require migration readers.

---

## 2. Canonical Domain Contracts

### 2.1 `Instrument` (and Versioned `InstrumentSpecification`)

Represents a cash equity, market index, future, or option.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `instrument_id` | `str` | Stable immutable internal ID (e.g., `"NSE:EQ:RELIANCE"`, `"NSE:IDX:NIFTY50"`, `"NSE:FUT:NIFTY:2026-03-26"`, `"NSE:OPT:NIFTY:2026-03-26:22500:CE"`). |
| `underlying_id` | `str \| None` | Internal `instrument_id` of the underlying asset (e.g., `"NSE:IDX:NIFTY50"` for Nifty futures/options; `None` or self for spot equity/index). |
| `instrument_type` | `Enum` | `EQUITY \| INDEX \| FUTURE \| OPTION` |
| `exchange` | `Enum` | `NSE \| BSE` (initial scope: `NSE`) |
| `segment` | `Enum` | `CM` (Cash Market) \| `FO` (Futures & Options) \| `INDEX` |
| `symbol` | `str` | Canonical exchange symbol (e.g., `"RELIANCE"`, `"NIFTY"`). |
| `isin` | `str \| None` | Standard 12-char ISIN for equities when applicable. |
| `currency` | `str` | ISO-4217 currency code (`"INR"`). |
| `is_tradable` | `bool` | `False` for `INDEX` and expired/suspended instruments; `True` for active tradable contracts. |
| `listing_date` | `date \| None` | First active trading date (prevents survivorship/pre-listing leakage). |
| `expiry_date` | `date \| None` | Mandatory for `FUTURE` and `OPTION`; `None` for `EQUITY` and `INDEX`. |
| `strike_price` | `Decimal \| None` | Mandatory (`> 0`) for `OPTION`; `None` otherwise. |
| `option_type` | `Enum \| None` | `CALL \| PUT` for `OPTION`; `None` otherwise. |
| `exercise_style` | `Enum \| None` | `EUROPEAN \| AMERICAN` (`EUROPEAN` for NSE index/stock options). |
| `settlement_type` | `Enum` | `CASH \| PHYSICAL \| NONE` (`NONE` for non-tradable `INDEX`). |
| `lot_size` | `int` | `>= 1` (`1` for NSE CM equities; contract lot size for F&O). |
| `contract_multiplier` | `Decimal` | Multiplier applied to price * quantity (`Decimal("1")` for standard NSE equity/F&O). |
| `tick_size` | `Decimal` | Minimum price increment (`> 0`, e.g., `Decimal("0.05")`). |
| `spec_effective_from` | `date` | Start date this contract specification version is valid (captures historical NSE lot-size/tick-size changes). |
| `spec_effective_to` | `date \| None` | End date of specification version (`None` if currently active). |
| `provider_symbols` | `dict[str, str]` | Mapping from provider name to vendor symbol (e.g., `{"fyers": "NSE:RELIANCE-EQ"}`). |

**Validation invariants:**
- `instrument_type == INDEX` => `is_tradable is False` and `settlement_type == NONE`.
- `instrument_type == OPTION` => `expiry_date`, `strike_price > 0`, `option_type`, and `underlying_id` must be present.
- `instrument_type == FUTURE` => `expiry_date` and `underlying_id` must be present; `strike_price is None` and `option_type is None`.

### 2.2 `MarketCandle`

Canonical OHLCV bar for equities, indices, futures, and options. Bulk historical datasets use vectorized Polars/Parquet schema validation matching these column definitions rather than per-row Python `Decimal` / Pydantic object instantiation.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `instrument_id` | `str` | References `Instrument.instrument_id`. |
| `timeframe` | `Enum` | `1m \| 5m \| 15m \| 30m \| 1h \| 1d` |
| `bar_open_time` | `datetime (UTC)` | Inclusive start timestamp of the bar interval (`< bar_close_time`). |
| `bar_close_time` | `datetime (UTC)` | End timestamp of the bar interval (`> bar_open_time`). |
| `event_time` | `datetime (UTC)` | **Canonical event time strictly equals `bar_close_time`.** |
| `availability_time` | `datetime (UTC)` | Earliest UTC time bar became observable (`>= bar_close_time`). |
| `availability_source` | `Enum` | `OBSERVED \| ESTIMATED_RULE \| UNKNOWN` |
| `timestamp_provenance` | `str` | Explicit provenance tag (e.g., `"fyers_bar_open_ist_shifted_to_close_utc"`). |
| `ingestion_time` | `datetime (UTC)` | Wall-clock UTC time raw bar was fetched from provider. |
| `processing_time` | `datetime (UTC)` | Wall-clock UTC time bar was validated/persisted. |
| `open` | `Decimal` (or scaled storage numeric) | `>= 0` |
| `high` | `Decimal` (or scaled storage numeric) | `>= max(open, close)` |
| `low` | `Decimal` (or scaled storage numeric) | `<= min(open, close)` and `>= 0` |
| `close` | `Decimal` (or scaled storage numeric) | `>= 0` |
| `volume` | `int` | `>= 0` (0 for indices without volume). |
| `open_interest` | `int \| None` | `>= 0` for `FUTURE`/`OPTION`; `None` for `EQUITY`/`INDEX`. |
| `adjustment_type` | `Enum` | `RAW \| SPLIT_ADJUSTED \| TOTAL_RETURN` |
| `source_provider` | `str` | Provenance identifier (e.g., `"fyers"`). |
| `is_complete` | `bool` | `True` for full closed bars; incomplete bars must never trigger bar-close strategies. |

### 2.3 `MarketEvent` (and Derivatives Extension Fields)

Event envelope emitted into backtesting, paper, and live pipelines.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `event_id` | `UUID` | Unique deterministic or UUIDv7 event identifier. |
| `event_type` | `Enum` | `CANDLE_CLOSE \| CORPORATE_ACTION \| CONTRACT_EXPIRY \| OPTION_CHAIN_SNAPSHOT \| TRADING_HALT \| CLOCK_TICK` |
| `instrument_id` | `str` | Target instrument or underlying index ID. |
| `event_time` | `datetime (UTC)` | Exchange event timestamp. |
| `availability_time` | `datetime (UTC)` | `>= event_time` |
| `processing_time` | `datetime (UTC)` | Ingestion/replay timestamp. |
| `payload` | `MarketCandle \| OptionChainSnapshot \| CorporateActionEvent \| ContractLifecycleEvent` | Typed discriminated union payload. |
| `sequence_number` | `int` | Monotonic per replay/stream session for deterministic ordering. |

*Note on `OptionChainSnapshot` (future derivatives):* Holds `underlying_id`, `underlying_spot: Decimal`, `event_time`, `availability_time`, and a list of `OptionQuote` entries (`instrument_id`, `strike_price`, `option_type`, `expiry_date`, `last_price`, `bid`, `ask`, `volume`, `open_interest`, `implied_volatility`, `delta`, `gamma`, `theta`, `vega`, `iv_model_version`).

### 2.4 `TradingSignal`

Pure analytical output from a strategy; carries **no** broker routing or final share count.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `signal_id` | `UUID` | Unique signal identifier. |
| `strategy_id` | `str` | Registered strategy identifier + version (e.g., `"mean_rev_v1"`). |
| `event_time` | `datetime (UTC)` | Market event time that triggered the signal. |
| `processing_time` | `datetime (UTC)` | Generation timestamp. |
| `legs` | `list[SignalLeg]` | Non-empty list (1 leg for directional equity/future; N legs for multi-leg option structures). |
| `SignalLeg.instrument_id` | `str` | Must reference a **tradable** `Instrument` (`is_tradable=True`). |
| `SignalLeg.direction` | `Enum` | `LONG \| SHORT \| EXIT \| FLAT` |
| `SignalLeg.ratio` | `int` | Relative leg ratio (`>= 1`, e.g., `1:2` ratio spread). |
| `conviction` | `float` | Normalized score in `[0.0, 1.0]`, finite. |
| `expected_edge_bps` | `Decimal \| None` | Optional pre-cost/net expected edge estimate in basis points. |
| `regime_label` | `str \| None` | Optional market regime context at signal time. |
| `valid_until` | `datetime (UTC) \| None` | Signal expiration to prevent stale execution. |
| `metadata` | `dict[str, str \| float \| int]` | Diagnostic attribution only (never read by execution). |

### 2.5 `OrderIntent`

Portfolio-sized proposal submitted to the independent `risk` gate.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `intent_id` | `UUID` | Unique intent identifier. |
| `idempotency_key` | `str` | Deterministic key preventing duplicate broker orders across retries. |
| `signal_id` | `UUID` | Traceability link back to `TradingSignal`. |
| `strategy_id` | `str` | Strategy attribution. |
| `execution_mode` | `Enum` | `BACKTEST \| PAPER \| LIVE` (cannot be `RESEARCH`). |
| `event_time` | `datetime (UTC)` | Triggering market event timestamp. |
| `processing_time` | `datetime (UTC)` | Intent creation timestamp. |
| `legs` | `list[OrderIntentLeg]` | 1 or more legs; multi-leg intents specify `execution_atomicity` (`INDEPENDENT \| SEQUENTIAL_HEDGED_FIRST \| ATOMIC_OR_UNWIND`). |
| `OrderIntentLeg.instrument_id` | `str` | Tradable instrument ID. |
| `OrderIntentLeg.side` | `Enum` | `BUY \| SELL` |
| `OrderIntentLeg.quantity` | `int` | `> 0` (must be multiple of `Instrument.lot_size`). |
| `OrderIntentLeg.order_type` | `Enum` | `MARKET \| LIMIT \| STOP_LIMIT` |
| `OrderIntentLeg.limit_price` | `Decimal \| None` | Required for `LIMIT` / `STOP_LIMIT`; tick-aligned. |
| `OrderIntentLeg.time_in_force` | `Enum` | `DAY \| IOC` |
| `estimated_notional` | `Decimal` | `>= 0` in INR. |
| `estimated_margin_required` | `Decimal` | `>= 0` in INR (equals notional for cash CNC equities; SPAN+exposure for F&O). |
| `max_slippage_bps` | `Decimal` | Guardrail for execution price protection. |

### 2.6 `RiskDecision`

Auditable verdict issued exclusively by `risk`.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `decision_id` | `UUID` | Unique decision identifier. |
| `intent_id` | `UUID` | Links 1:1 to `OrderIntent.intent_id`. |
| `status` | `Enum` | `APPROVED \| REJECTED \| MODIFIED` (if `MODIFIED` is ever enabled, quantity can only be **reduced**, never increased). |
| `approved_quantities` | `dict[str, int]` | Per-leg approved integer quantities (`0` if `REJECTED`). |
| `reason_codes` | `list[str]` | Machine-readable codes (e.g., `["OK"]` or `["DAILY_LOSS_LIMIT_BREACHED", "STALE_DATA"]`). |
| `rule_snapshot` | `dict[str, str]` | Snapshot of active risk limits/metrics evaluated (e.g., daily PnL, drawdown, margin usage, net Greeks). |
| `decided_at` | `datetime (UTC)` | Processing timestamp of risk evaluation. |
| `expires_at` | `datetime (UTC)` | Short validity window; execution rejects expired `RiskDecision`s (fail-closed). |

### 2.7 `Order`

Managed order lifecycle record in `execution`.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `order_id` | `UUID` | Internal QuantEdge order ID. |
| `intent_id` | `UUID` | Originating `OrderIntent`. |
| `risk_decision_id` | `UUID` | **Mandatory** link to valid `RiskDecision` (`APPROVED`). |
| `client_order_id` | `str` | Idempotency identifier passed to broker/simulator. |
| `broker_order_id` | `str \| None` | External broker order ID once acknowledged. |
| `instrument_id` | `str` | Tradable instrument ID. |
| `side` | `Enum` | `BUY \| SELL` |
| `order_type` | `Enum` | `MARKET \| LIMIT \| STOP_LIMIT` |
| `requested_quantity` | `int` | `> 0`, lot-aligned. |
| `filled_quantity` | `int` | `0 <= filled_quantity <= requested_quantity`. |
| `remaining_quantity` | `int` | `requested_quantity - filled_quantity`. |
| `limit_price` | `Decimal \| None` | Tick-aligned `Decimal`. |
| `average_fill_price` | `Decimal \| None` | Volume-weighted average fill price (`Decimal`). |
| `status` | `Enum` | `CREATED \| SUBMITTED \| ACKNOWLEDGED \| PARTIALLY_FILLED \| FILLED \| CANCEL_PENDING \| CANCELLED \| REJECTED \| EXPIRED \| UNKNOWN_RECONCILE` |
| `created_at` | `datetime (UTC)` | Processing timestamp. |
| `updated_at` | `datetime (UTC)` | Last state transition timestamp. |

### 2.8 `Fill`

Immutable execution fill record.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `fill_id` | `UUID` | Unique fill identifier. |
| `order_id` | `UUID` | Parent `Order.order_id`. |
| `broker_trade_id` | `str \| None` | Broker execution ID for deduplication during reconciliation. |
| `instrument_id` | `str` | Executed instrument ID. |
| `side` | `Enum` | `BUY \| SELL` |
| `quantity` | `int` | `> 0` |
| `price` | `Decimal` | `>= 0` exact execution price. |
| `brokerage` | `Decimal` | `>= 0` INR |
| `taxes_and_charges` | `Decimal` | `>= 0` INR (STT, exchange fee, SEBI fee, stamp duty, GST). |
| `total_cost` | `Decimal` | `brokerage + taxes_and_charges` |
| `event_time` | `datetime (UTC)` | Exchange fill timestamp. |
| `processing_time` | `datetime (UTC)` | Local recording timestamp. |

### 2.9 `Position`

Current or historical holding per `instrument_id` (and optional `strategy_id` sleeve).

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `instrument_id` | `str` | Instrument identifier. |
| `instrument_type` | `Enum` | `EQUITY \| FUTURE \| OPTION` |
| `net_quantity` | `int` | Signed quantity (`> 0` long, `< 0` short, `0` flat). |
| `average_entry_price` | `Decimal` | Cost-basis price (`Decimal`). |
| `mark_price` | `Decimal` | Latest valuation price. |
| `realized_pnl` | `Decimal` | Cumulative realized PnL (net of costs) in INR. |
| `unrealized_pnl` | `Decimal` | Mark-to-market unrealized PnL in INR. |
| `margin_blocked` | `Decimal` | `>= 0` INR margin/collateral reserved. |
| `position_delta` | `float \| None` | Net position delta (1.0 * qty for equity/future; option delta * qty * multiplier for options). |
| `position_gamma` | `float \| None` | Position gamma (derivatives). |
| `position_theta` | `float \| None` | Position theta (derivatives). |
| `position_vega` | `float \| None` | Position vega (derivatives). |
| `as_of_time` | `datetime (UTC)` | Valuation timestamp. |

### 2.10 `PortfolioSnapshot`

Point-in-time state of capital, exposures, and risk metrics.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `snapshot_id` | `UUID` | Unique snapshot identifier. |
| `execution_mode` | `Enum` | `BACKTEST \| PAPER \| LIVE` |
| `event_time` | `datetime (UTC)` | Valuation market time. |
| `processing_time` | `datetime (UTC)` | Snapshot persistence time. |
| `cash_balance` | `Decimal` | Available settled/unencumbered cash (INR). |
| `collateral_value` | `Decimal` | Margin collateral value after haircut (INR). |
| `margin_used` | `Decimal` | Active SPAN + exposure margin blocked (INR). |
| `total_equity` | `Decimal` | Net liquidation value in INR. |
| `gross_exposure` | `Decimal` | Sum of absolute notional exposures (INR). |
| `net_exposure` | `Decimal` | Signed net notional exposure (INR). |
| `daily_realized_pnl` | `Decimal` | Session realized PnL (INR). |
| `daily_unrealized_pnl` | `Decimal` | Session unrealized PnL change (INR). |
| `peak_equity` | `Decimal` | High-water mark equity (INR). |
| `drawdown_pct` | `Decimal` | `(peak_equity - total_equity) / peak_equity` (`>= 0`). |
| `portfolio_delta_notional` | `Decimal \| None` | Aggregate delta-adjusted notional exposure. |
| `portfolio_gamma` | `float \| None` | Aggregate portfolio gamma. |
| `portfolio_theta` | `float \| None` | Aggregate daily theta decay. |
| `portfolio_vega` | `float \| None` | Aggregate vega exposure. |
| `positions` | `list[Position]` | Active non-flat positions (and recently closed if needed). |

### 2.11 `ExperimentMetadata`

Reproducibility manifest for every research run, backtest, or model training job.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `experiment_id` | `UUID` | Unique run identifier. |
| `name` | `str` | Human-readable experiment label. |
| `git_commit` | `str` | Git SHA (plus `is_dirty: bool` flag — holdout runs require clean working tree). |
| `created_at` | `datetime (UTC)` | Start timestamp. |
| `execution_mode` | `Enum` | `RESEARCH \| BACKTEST` |
| `config_hash` | `str` | SHA-256 of resolved configuration. |
| `dataset_manifest_hash` | `str` | SHA-256 / version ID of input Parquet snapshot and instrument specs. |
| `universe_id` | `str` | E.g., `"NIFTY50_PIT"` or `"NIFTY_FO"`. |
| `split_type` | `Enum` | `IN_SAMPLE \| WALK_FORWARD \| PURGED_CV \| FINAL_HOLDOUT` |
| `train_start` / `train_end` | `datetime (UTC) \| None` | Chronological training bounds. |
| `test_start` / `test_end` | `datetime (UTC)` | Chronological evaluation bounds. |
| `cost_model_version` | `str` | Exact brokerage/tax/slippage profile used. |
| `random_seed` | `int` | Fixed seed for stochastic components. |
| `metrics_summary` | `dict[str, str \| float]` | Cost-adjusted Sharpe, Sortino, max drawdown, trade count, net CAGR, profit factor. |
| `artifact_paths` | `list[str]` | Relative paths to saved reports/trades (never containing secrets). |
