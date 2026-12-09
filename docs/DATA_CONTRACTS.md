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
   - Resampling `1m` candles into `5m`, `15m`, `30m`, `60m` (`1h` alias), or `1d` bars must convert to **`Asia/Kolkata` (IST, UTC+05:30)** at aggregation boundaries and align strictly to verified session windows (`SessionSchedule` + `ExchangeCalendar`, e.g., `09:15–15:30 IST` regular session or special sessions such as Muhurat trading; never bridging overnight gaps or unverified weekdays).
   - Aggregated bars inherit session-bucket `bar_open_time` and `bar_close_time` (`event_time == bar_close_time`).
   - **Complete vs Shortened vs Incomplete Bars:**
     - A naturally shortened session-ending bucket containing **all** expected constituent 1m bars (e.g., `15:15–15:30 IST` for `60m`, 15 of 15 bars present) is marked **`is_complete = True`** with **`SHORTENED_SESSION_INTERVAL`** and propagates constituent availability conservatively (`max(availability_time)`).
     - Any bucket missing expected constituent bars or containing an incomplete constituent bar is marked **`is_complete = False`** with **`INCOMPLETE_BAR`** and **`availability_source = UNKNOWN` / `availability_time = None`** (never fabricating availability timestamps).
   - **Mixed-Source Aggregation:** If constituent bars originate from multiple providers, `source` is set to `"MIXED_SOURCES"` with **`MIXED_DATA_SOURCE`** rather than attributing the bar to a single provider. Derived daily bars attach `DERIVED_FROM_INTRADAY` and a distinct `:derived_1d` source suffix.

### 1.2 Financial Precision, Storage Encoding & Vectorized Analytics

**Unrestricted binary floating-point arithmetic (`float`) is prohibited for exact financial accounting.**

QuantEdge separates **exact financial accounting** from **vectorized analytical calculations**:

| Domain Layer | Representation | Precision, Scaling & Validation Policy |
| --- | --- | --- |
| **Exact Financial Accounting** (`Order`, `Fill`, `Position`, `PortfolioSnapshot`, brokerage, taxes, cash, margin, realized/unrealized PnL) | `Decimal` (constructed from `str` or `int`, never `float`) | Minimum 4 decimal places (`0.0001` INR) internally; tick-aligned on order submission (`ROUND_HALF_UP` or side-conservative rounding); `ROUND_HALF_EVEN` to 2 decimal places (`0.01` INR) only at final cash settlement/reporting. |
| **Discrete Contract Boundaries** (`Instrument`, `TradingSignal`, `OrderIntent`, `RiskDecision`, `Order`, `Fill`) | Pydantic v2 models with `Decimal` / `int` fields | Strict per-object Pydantic validation (`extra="forbid"`). |
| **Bulk Historical Market Data Storage** (Parquet / DuckDB analytical tables) | **Approved in Principle (ADR-012):** `Int64` fixed-point prices scaled by `10,000` (`1e-4` INR) | Benchmarked on M2 8 GB (`scripts/benchmark_price_encoding.py`): `Int64 * 10_000` uses half the in-memory footprint (8 vs 16 bytes/price), faster construction/Polars aggregation (`0.0187s` vs `0.0267s` at 1M rows), and ~0 Python heap overhead vs `Decimal(18, 4)`. Batch price encoders require explicit `PriceInputUnit` (`RAW_INR` vs `SCALED_1E4`), run inside an isolated 50-digit `Decimal` context, and raise `PricePrecisionError` / `PriceOverflowError` without silent rounding or truncation. |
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
| `delisting_date` | `date \| None` | Last active trading date when known (prevents post-delisting leakage). |
| `expiry_date` | `date \| None` | Mandatory for `FUTURE` and `OPTION`; `None` for `EQUITY` and `INDEX`. |
| `strike_price` | `Decimal \| None` | Mandatory (`> 0`) for `OPTION`; `None` otherwise. |
| `option_type` | `Enum \| None` | `CALL \| PUT` for `OPTION`; `None` otherwise. |
| `exercise_style` | `Enum \| None` | `EUROPEAN \| AMERICAN` (`EUROPEAN` for NSE index/stock options). |
| `settlement_type` | `Enum` | `CASH \| PHYSICAL \| NONE` (`NONE` for non-tradable `INDEX`). |
| `lot_size` | `int` | `>= 1` (`1` for NSE CM equities; contract lot size for F&O). |
| `contract_multiplier` | `Decimal` | Multiplier applied to price * quantity (`Decimal("1")` for standard NSE equity/F&O). |
| `tick_size` | `Decimal` | Minimum price increment (`> 0`, e.g., `Decimal("0.05")`). |
| `spec_effective_from` | `date` | Start date this contract specification version is valid (captures historical symbol/lot/tick changes). |
| `spec_effective_to` | `date \| None` | End date of specification version (`None` if currently active). |
| `symbol` (spec override) | `str \| None` | Optional time-versioned exchange symbol effective during this spec window (`None` inherits `Instrument.symbol`). |
| `provider_symbols` | `MappingProxyType[str, str]` | Immutable mapping from provider name to vendor symbol (e.g., `{"fyers": "NSE:RELIANCE-EQ"}`). |

**Validation invariants:**
- `instrument_type == INDEX` => `is_tradable is False` and `settlement_type == NONE`.
- `instrument_type == OPTION` => `expiry_date`, `strike_price > 0`, `option_type`, and `underlying_id` must be present.
- `instrument_type == FUTURE` => `expiry_date` and `underlying_id` must be present; `strike_price is None` and `option_type is None`.

### 2.2 `MarketCandle`

Canonical OHLCV bar for equities, indices, futures, and options. Bulk historical datasets use vectorized Polars/Parquet schema validation matching these column definitions (`Int64` scaled by `10,000` provisional canonical price encoding) rather than per-row Python `Decimal` / Pydantic object instantiation.

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `schema_version` | `str` | `"1.0.0"` |
| `instrument_id` | `str` | References `Instrument.instrument_id`. |
| `timeframe` | `Enum` | `1m \| 5m \| 15m \| 30m \| 60m \| 1d` (`1h` parsed as alias for `60m`) |
| `bar_open_time` | `datetime (UTC)` | Inclusive start timestamp of the bar interval (`< bar_close_time`). |
| `bar_close_time` | `datetime (UTC)` | End timestamp of the bar interval (`> bar_open_time`). |
| `event_time` | `datetime (UTC)` | **Canonical event time strictly equals `bar_close_time`.** |
| `availability_time` | `datetime (UTC) \| None` | Earliest UTC time bar became observable (`>= bar_close_time`); `None` when `availability_source == UNKNOWN`. |
| `availability_source` | `Enum` | `OBSERVED \| ESTIMATED_RULE \| UNKNOWN` |
| `ingestion_time` | `datetime (UTC)` | Wall-clock UTC time raw bar was fetched from provider (never confused with historical `availability_time`). |
| `timestamp_provenance` | `str` | Explicit provenance tag (e.g., `"fyers_bar_open_ist_shifted_to_close_utc"`). |
| `open` | `Int64` (`1e-4` INR) | `> 0` |
| `high` | `Int64` (`1e-4` INR) | `>= max(open, close)` |
| `low` | `Int64` (`1e-4` INR) | `<= min(open, close)` and `> 0` |
| `close` | `Int64` (`1e-4` INR) | `> 0` |
| `volume` | `Int64 \| None` | `>= 0` when present; nullable for `INDEX` or unavailable volume. |
| `source` | `str` | Data source identifier (derived daily bars append `:derived_1d`). |
| `adjustment_status` | `Enum` | `RAW \| SPLIT_ADJUSTED \| TOTAL_RETURN \| UNVERIFIED` (`UNVERIFIED` when provider corporate-action adjustment behaviour has not yet been empirically verified) |
| `is_complete` | `bool` | `True` for full closed bars; incomplete bars/tails must set `False`. |
| `quality_flags` | `list[str]` | Quality flags (`INCOMPLETE_BAR`, `DERIVED_FROM_INTRADAY`, `NULL_VOLUME`, etc.). |

*Note:* Future F&O candles may add optional `open_interest` via an additive `MINOR` schema bump (`1.1.0`) when Phase 7 derivatives ingestion begins.

**Batch Validation Severity Policy (`market_data.validation`):**
- `REJECT`: Missing/wrong dtypes, non-UTC or non-microsecond timestamps, null required fields, empty/whitespace identifiers or provenance, unsupported `schema_version`, invalid `quality_flags`, invalid enums, `bar_open_time >= bar_close_time`, `event_time != bar_close_time`, inconsistent `availability_time`, non-positive/overflow prices, invalid OHLC relationships, negative volume, unknown `instrument_id`, `DUPLICATE_CONFLICT` (same key differing in OHLCV, `availability_time`, `timestamp_provenance`, `quality_flags`, `source`, `is_complete`, or `schema_version`), invalid timeframe bar duration, or short intraday bar marked complete before session close.
- `QUARANTINE`: `DUPLICATE_IDENTICAL` (excess exact duplicates differing at most in `ingestion_time`), `OUT_OF_ORDER_TIMESTAMPS`, `OUTSIDE_INSTRUMENT_LIFETIME`, `OUTSIDE_SPECIFICATION_WINDOW`, `UNVERIFIED_OR_NON_TRADING_DATE`, `OUTSIDE_SESSION_BOUNDS`, `MISALIGNED_SESSION_BAR` (checked at microsecond precision).
- `WARNING`: `MISSING_EXPECTED_BARS` (checked per `(instrument_id, adjustment_status, trading_date)` — never auto-filled or fabricated).
- **Storage Cleanliness Gate (`storage.parquet_poc`):** `write_candles_parquet` requires `report.is_clean` (rejecting both `REJECT` and `QUARANTINE` rows), supports optional/required `InstrumentRegistry` + `ExchangeCalendar` domain verification, rejects naive `datetime` query boundaries, and groups DuckDB summaries by `(instrument_id, timeframe, adjustment_status)`.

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

---

## 3. Ingestion Boundary Contracts (`quantedge.ingestion`)

Provider-independent ingestion ports keep external API payloads strictly isolated from `market_data`, `storage`, `strategies`, and `execution`:

- **`HistoricalCandleRequest`:** `instrument_id`, `timeframe` (`1m` or `1d` in Phase 1B.1), UTC-aware `start_time_utc < end_time_utc`.
- **`RequestProvenance`:** `provider`, `plan` (`standard | prime`), `request_id`, `requested_at_utc`, `received_at_utc`, `range_from_utc`, `range_to_utc`, `provider_symbol`, `raw_record_count`, `http_status`, `timestamp_convention`, and diagnostic `notes`.
- **`HistoricalCandleResponse`:** Canonical `candles` Polars DataFrame (`CANDLE_POLARS_SCHEMA`), semantic `status` (`OK | NO_DATA | UNAVAILABLE`), `provenance`, and `ValidationReport`.
- **Precision & Provenance Rules for FYERS Normalization:**
  - JSON payloads are parsed with `parse_float=Decimal, parse_int=Decimal` before `decimal_to_scaled_int64()` so IEEE-754 float rounding never corrupts prices prior to `Int64 * 10_000` encoding.
  - `INDEX` candles explicitly set `volume = None` with `NULL_VOLUME` (never inventing index volume).
  - Historical `availability_time` uses `ESTIMATED_RULE` (`bar_close_time`) or `UNKNOWN` (`None`) — never `ingestion_time`.
  - `adjustment_status` remains `UNVERIFIED` by default (`AdjustmentStatus.UNVERIFIED`) with explicit provenance notes: Phase 1B.2 empirical probe verified retroactive split/bonus adjustment across Reliance (`2024-10-28` 1:1 bonus) and HDFC Bank (`2025-08-26` 1:1 bonus) rounded to 2 decimal places (`0.01` INR, non-`0.05` tick multiples), while cash-dividend adjustment remains unverified.
  - **Empirically Verified FYERS Timestamp & Session Behavior (Phase 1B.2, `2026-12-09`):**
    - `1m` epochs represent **bar-open UTC timestamps** (`09:15:00 IST` = `03:45:00 UTC`).
    - Recent Dec 2026 `1m` responses emit **385 bars/day** (`09:15–15:29 IST` = 375 regular bars, plus `15:30–15:39 IST` = 10 post-close bars where `15:30` carries closing volume and `15:31–15:39` are flat synthetic `volume=0` / index `volume=None` bars); Dec 2025 `1m` responses emitted 375 bars (`09:15–15:29 IST`). Adapter preserves raw bars and `validate_candles(..., calendar=...)` quarantines post-close bars as `OUTSIDE_SESSION_BOUNDS`.
    - `1d` epochs arrive at **midnight UTC (`00:00:00 UTC` = `05:30:00 IST`)** on the trading date and are mapped by `FyersHistoricalDataProvider` to verified `ExchangeCalendar` session bounds (or default NSE `09:15–15:30 IST` bounds when unverified) with explicit `timestamp_provenance`.
    - Standard plan `1m` history enforces a **~365-day rolling depth limit** (returning `HTTP 422, code=-50` at 366 days ago, `200 OK` at 364 days ago), whereas `1d` history succeeded back 3+ years (`2023-11-09` to `2023-12-08`).
