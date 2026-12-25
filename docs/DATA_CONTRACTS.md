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

---

## 4. Historical Warehouse Storage Contracts (`quantedge.storage`, Phase 1C.1)

- **Logical Layers (`WarehouseLayer`):**
  - `bronze`: Raw provider payloads & strictly secret-free request metadata (`BronzePayloadSpec` rejects credential/header/token keys).
  - `silver`: Canonical validated OHLCV candles (`CANDLE_POLARS_SCHEMA`, `Int64 * 10_000`), partitioned by `(dataset_id, dataset_version, timeframe, adjustment_status, period, bucket_id)`.
  - `gold`: Derived research datasets and aggregates (`GoldDatasetSpec` / `GoldStore`).
  - `quarantine`: Dirty/rejected batches (`*.parquet` + `*.reasons.json` + SQLite `quarantine_events`) and isolated recovery artifacts (`quarantine/recovery/`).
  - `staging`: Temporary `.parquet.tmp` artifacts invisible to queries during publication.
- **Immutable Files vs Mutable Working Datasets vs Sealed Research Snapshots:**
  - *Physical Parquet Files:* Write-once and immutable once written; never overwritten in place.
  - *Mutable Working Datasets (`DatasetLifecycleState.BUILDING`):* Accept validated incremental appends (`write_silver_candles`) with matching `(layer, source, adjustment_status, candle_schema_version, parent_version, instrument_buckets, daily_buckets)`.
  - *Sealed Research Snapshots (`DatasetLifecycleState.SEALED`):* Frozen via `seal_dataset()` with deterministic `snapshot_digest` (SHA-256 over sorted committed manifest metadata), `manifest_count`, and `sealed_at_utc`. Sealed snapshots reject any further writes (`WarehouseConflictError`) and can be enforced via `CandleQuery(require_sealed=True)`.
- **Logical Identity, Content Equality & Version Lineage:**
  - **Logical candle key:** `(instrument_id, timeframe, bar_open_time, bar_close_time, adjustment_status)`.
  - **Content equality (deduplication vs conflict):** Includes all OHLCV values, `availability_time`, `availability_source`, `timestamp_provenance`, `source`, `is_complete`, `schema_version`, and sorted `quality_flags`; excludes volatile `ingestion_time`. Differing values or availability/provenance metadata on any overlapping key trigger `WarehouseConflictError`.
  - **Parent lineage (`parent_version`):** Explicitly `inherits_parent_records = False` — creating a revised `dataset_version` stores only explicitly published records and does not implicitly inherit or mutate parent records.
- **SQLite Operational Catalog (`catalog.sqlite`, schema `1.1.0`):**
  - Stores `datasets` (lifecycle, health, bucket layout, snapshot digest), `partitions`, `publication_batches` (multi-partition atomicity + batch idempotency), `file_manifests` (`sha256_checksum`, `content_digest`, `publication_state`), `file_instruments`, and `quarantine_events` — never candle rows.
  - Enforces `PRAGMA foreign_keys = ON`, configurable `WAL` + `synchronous = FULL`, `BEGIN IMMEDIATE`, and POSIX `fcntl.flock` single-writer lock (local-host filesystem assumed; unsafe on NFS).
- **Atomic Batch Publication, Recovery & Integrity-Aware Querying (`HistoricalWarehouse`):**
  - Multi-partition writes register a `STAGING` batch -> stage & `fsync` all files -> move all files (`os.replace`) -> atomically commit all manifests + `file_instruments` + batch in one SQLite transaction. Incomplete interrupted batches never become partially visible and are abandoned non-destructively into `quarantine/recovery/`.
  - `CandleQuery.integrity_mode` defaults to `CHECKSUM` (verifying existence, exact size, and SHA-256 on pruned query files without hashing unrelated warehouse files) with an optional `FAST_STAT` mode; queries refuse `CORRUPTED` or unrecovered `STAGING` datasets with `WarehouseCorruptionError`.
- **Governance Ledger (`GovernanceStatus`):** Every dataset explicitly records unresolved external requirements (`fyers_licensing_verified=False`, `cash_dividend_adjustment_verified=False`, `raw_execution_prices_available=False`, `historical_constituents_verified=False`, `official_nse_calendar_verified=False`).

---

## 5. Resumable Ingestion & Bronze Archival Contracts (`Phase 1C.2`)

- **Deterministic Planning (`quantedge.ingestion.planner`):**
  - `IngestionPlanSpec` & `IngestionPlan`: Operates over canonical half-open `[start_time_utc, end_time_utc)` bounds, clamps out active/future candles via `compute_unfinished_candle_cutoff_utc()`, splits at `Instrument.specification_on()` symbol boundaries, translates inclusive provider epochs (`translate_interval_to_provider_epochs`), and records `coverage_verified = False`.
- **Job Lifecycle State Machine (`quantedge.ingestion.jobs`):**
  - `JobStatus`: `PENDING`, `RUNNING`, `RETRY_SCHEDULED`, `COMPLETED`, `PARTIAL_OR_QUALITY_BLOCKED`, `NO_DATA`, `PERMANENTLY_FAILED`, `AUTH_BLOCKED`, `CANCELLED` governed by `ALLOWED_JOB_TRANSITIONS`.
  - Persists interval provenance, fenced worker leases (`lease_owner`, `lease_expires_at_utc`, monotonic `lease_token`), durable pre-dispatch attempt debits, `attempt_count / max_attempts`, `next_retry_at_utc`, sanitized `FailureCategory`, returned vs published row counts and UTC bounds, `bronze_artifact_id`, `warehouse_batch_id`, `quarantine_id`, and `validation_summary`.
  - **Quality-Gate Separation & Recovery Classification:** HTTP `200 OK` responses containing rejected or quarantined rows (`flagged_df.height > 0` or zero clean rows) transition to `PARTIAL_OR_QUALITY_BLOCKED` rather than `COMPLETED`, and post-Silver crash reconciliation (`reconcile_interrupted_jobs`) preserves `PARTIAL_OR_QUALITY_BLOCKED` via `quarantine_events.write_idempotency_key` and `checkpoint_pre_publish`; empty responses transition to `NO_DATA` without inferring market holidays.
- **Persistent Quota Accounting (`quantedge.ingestion.rate_limiter`):**
  - `PersistentSQLiteRateLimiter` tracks `QuotaAttemptOutcome` (`RESERVED_INFLIGHT`, `CONFIRMED_RESPONSE`, `AMBIGUOUS_NETWORK_ERROR`, `CANCELLED_BEFORE_SEND`) in `ingestion_ops.sqlite` across restarts, honoring persisted `Retry-After` cooldowns and monotonic high-water `clock_watermark` rollback protection.
- **Bronze Archival & Lineage (`quantedge.storage`, catalog schema `1.2.0`):**
  - `BronzeArchiveRequest` (`is_synthetic_or_mocked=False` default, `payload_fidelity="CANONICAL_SANITIZED_DECIMAL_JSON"`), `BronzeArtifactRecord`, `BronzeArchiveResult` (`ARCHIVED` | `IDEMPOTENT_REUSED`): Store canonical secret-free Decimal-preserved JSON under `warehouse_root/bronze/` (distinct from byte-for-byte original HTTP wire payloads; rejects binary `float` inside `candles`, credential keys, and bearer/header strings via `validate_bronze_safe_value`), preserve distinct provider revisions via `(request_key, payload_sha256)`, and link into Silver `publication_batches.bronze_artifact_id`.
  - Real provider archival and execution fail closed in `AppSettings` and `IngestionOrchestrator` (even against spoofed `provider_is_mocked=True` over `HttpxTransport`). Non-destructive catalog migration (`1.1.0 -> 1.2.0`) preserves all Phase 1C.1 data in place.

---

## 6. Historical Reference Data & Point-in-Time Contracts (`Phase 1C.3`)

- **Exchange Sessions & Calendar Coverage (`quantedge.market_data.sessions`):**
  - `ExchangeSessionSegment`, multi-segment `SessionSchedule`, `CalendarDayStatus` (`VERIFIED_TRADING`, `KNOWN_CLOSED_WEEKEND`, `KNOWN_CLOSED_HOLIDAY`, `KNOWN_CLOSED_EXCEPTIONAL`, `MISSING_CALENDAR_COVERAGE`), `ExchangeCalendar.from_revision_log()`, `describe_date()`, `has_full_coverage()`, and `SessionClassification` (`REGULAR_SESSION`, `SPECIAL_SESSION`, `POST_CLOSE`, `UNKNOWN_SESSION`).
  - `validate_candles()` rejects bars inside midday gaps of multi-segment sessions (`OUTSIDE_SESSION_BOUNDS`), and `filter_regular_session_candles()` isolates regular-session research subsets while preserving raw `POST_CLOSE_SESSION` (`15:30–15:39 IST`) provider records untouched.
  - `FyersHistoricalDataProvider` defaults to `allow_unverified_daily_fallback=False`, raising `InvalidHistoryRequestError` when `1d` candles arrive without verified `ExchangeCalendar` coverage (or `ProviderResponseError` on verified closed dates); diagnostic opt-in (`allow_unverified_daily_fallback=True`) explicitly attaches `UNVERIFIED_CALENDAR_DATE`.
- **Instrument Lifecycle Events (`quantedge.market_data.instruments` schema `1.1.0`):**
  - `InstrumentLifecycleEvent` (`LISTING`, `SYMBOL_CHANGE`, `TEMPORARY_SUSPENSION`, `RESUMPTION`, `DELISTING`, `MERGER_SUCCESSOR`) and `InstrumentTradingStatus` (`ACTIVE`, `PRE_LISTING`, `TEMPORARILY_SUSPENDED`, `DELISTED`, `MERGED_TERMINATED`) preserve stable `instrument_id` identities, distinguish temporary halts from permanent exit, retain merger lineage (`resolve_successor_chain`) without auto-merging predecessor/successor price series, and enforce termination/suspension checks in `IngestionPlanner`.
- **Corporate Action Ledger (`quantedge.reference_data.corporate_actions`):**
  - `CorporateActionRecord` (`SPLIT`, `REVERSE_SPLIT`, `BONUS`, `CASH_DIVIDEND`, `RIGHTS`, `MERGER_DEMERGER`, `OTHER_UNSUPPORTED`) stores `announcement_date`, `ex_date`, `record_date`, `effective_date`, `availability_time_utc` (never substituted with `ingestion_time_utc`), exact positive share ratios / `Decimal` cash amounts, and revision logs.
  - Pure `Fraction` calculations compute backward factors cleanly for splits/bonuses while refusing invented formulas for rights/mergers and keeping cash dividends separated in `TOTAL_RETURN_RESEARCH`. `adjust_raw_candles()` creates a separate `SPLIT_ADJUSTED` research DataFrame from `RAW` input only, blocking automatic adjustment of `AdjustmentStatus.UNVERIFIED` data and blocking double adjustment.
- **Point-in-Time Historical Index Constituents (`quantedge.reference_data.constituents`):**
  - `IndexConstituentRecord` and `IndexCoverageWindow` separate effective membership intervals from `availability_time_utc`, reject overlapping contradictory intervals (`ReferenceConflictError`), and require explicit complete coverage unless explicitly relaxed (`ReferenceCoverageError`).
- **Operational Reference Repository & Governance (`reference_data.sqlite` schema `1.0.0`):**
  - Stores revisioned calendars, corporate actions, constituents, coverage windows, lifecycle events, `SourceGovernanceRecord` (all permissions default `False`, verification status `UNVERIFIED`, evidence required for any `True`), and SHA-256 `ReferenceSnapshot` records propagated into `GovernanceStatus.reference_snapshot_id` (`is_authoritative_research_ready=False` whenever any blocker or synthetic flag exists).

---

## 7. Data Quality, Coverage Reconciliation & Readiness Contracts (`Phase 1C.4`)

- **Expected Coverage (`quantedge.quality.expected_coverage`):**
  - `ExpectedCoverageSummary` separates `verified_expected_bars` (strictly over verified active trading dates) from `total_expected_bars` (explicitly `None` whenever `unknown_calendar_days > 0`, never fabricating weekday schedules). Multi-segment/shortened sessions and incomplete active sessions (`open_utc < as_of_utc < close_utc`) clip accurately without generating artificial candles.
  - `IngestionPlanner` defaults to `SuspensionPolicy.EXCLUDE`, splitting around temporary suspensions cleanly into `SuspendedIntervalExclusion` metadata while still rejecting pre-listing, permanent `DELISTED`, `MERGED_TERMINATED`, and wholly suspended ranges.
- **Point-in-Time Reference Revision Semantics:**
  - `CorporateActionLedger.records_known_as_of()`, `HistoricalConstituentRegistry.records_known_as_of()`, and `ExchangeCalendar.describe_date_as_of()` / `calendar_as_of()` select the highest revision per `(id, trading_date)` whose `availability_time_utc <= known_as_of_utc`, ensuring later revisions neither erase earlier revisions nor leak backward.
- **Reconciliation & Non-Overlapping Taxonomy (`quantedge.quality.reconciler`):**
  - `IntervalClassification`: `EXPECTED_AND_PRESENT`, `EXPECTED_BUT_MISSING`, `REJECTED_OR_QUARANTINED` (in-session shortfall only), `PROVIDER_REPORTED_NO_DATA`, `KNOWN_MARKET_CLOSURE`, `KNOWN_INSTRUMENT_SUSPENSION`, `UNEXPECTED_OR_OUT_OF_SESSION`, and `UNKNOWN_OR_UNRESOLVED`. Active expected bars partition cleanly (`present + in_session_quarantined + provider_no_data + unexplained_missing == verified_expected_candles`) without double-counting `POST_CLOSE_SESSION` quarantine rows.
  - `MissingIntervalDiagnostic` classifies missing intervals via `MissingCauseCategory` (`INGESTION_NOT_ATTEMPTED`, `INGESTION_JOB_FAILED`, `QUARANTINED_OR_REJECTED`, `PROVIDER_NO_DATA_AMBIGUOUS`, `CALENDAR_UNVERIFIED`, `UNRESOLVED_WITHIN_COMPLETED_JOB`) without equating `NO_DATA` with market holidays.
- **Data Quality Metrics, Research Readiness & Report Store (`quantedge.quality`):**
  - `DatasetQualityMetrics`, `InstrumentQualityMetrics`, `SessionQualityMetrics`: expose `expected_candles`, `coverage_pct` (both strictly `None` when calendar gaps exist), duplicates, conflicts, invalid OHLCV, out-of-session, unknown availability, unverified adjustments, and reference coverage completeness.
  - `ResearchReadinessAssessment` across 5 distinct `ResearchPurpose` profiles (`EXPLORATORY_ANALYSIS`, `REPRODUCIBLE_BACKTESTING`, `POINT_IN_TIME_STRATEGY_RESEARCH`, `EXECUTION_PRICE_SIMULATION`, `TOTAL_RETURN_RESEARCH`), failing closed on synthetic fixtures, unsealed sets, unverified governance, missing availability/constituents/dividends, or non-raw execution series.
  - `QualityReportStore`: persists immutable SHA-256-verified `DatasetReconciliationReport` revisions (schema `1.1.0`, `readiness_policy_version = "1.1.0"`) under `warehouse_root/gold/quality_reports/<dataset_id>/<dataset_version>/` (`QualityReportRevisionEntry`, `manifest_index.json`), freezing `calendar_as_of_utc`, `lifecycle_as_of_utc`, `quarantine_evidence_ids`, `ingestion_evidence` (`IngestionJobEvidenceRecord`), and `ingestion_evidence_sha256` inside both the payload and `report_id` hash so later job mutations cannot alter report interpretation, refusing tampered or missing files (`QualityReportIntegrityError`).

---

## 8. Parquet Compaction & Controlled Pilot Contracts (`Phase 1C.5A`)

- **Compaction Planning & Lineage (`quantedge.storage.compaction`):**
  - `CompactionPolicyConfig`: enforces `target_file_size_bytes <= max_input_batch_bytes <= max_memory_budget_bytes`, `min_eligible_file_count >= 2`, `max_input_file_count`, and `dry_run`.
  - `CompactionPlan` / `PartitionCompactionPlan` / `CompactionGroupPlan`: groups only manifests sharing identical `partition_key` (`timeframe / adjustment_status / period / bucket_id`), `source`, and `candle_schema_version`; partitions below `min_eligible_file_count` remain `CARRY_FORWARD` so the compacted snapshot stays 100% self-contained (`inherits_parent_records=False`, `parent_version=source_version`). Estimated file-count reductions include an explicit `estimate_disclaimer`.
  - `EquivalenceVerificationReport`: checks canonical schema, exact row counts, unique `(instrument_id, timeframe, bar_open_time, bar_close_time, adjustment_status)` keys (`0` duplicates), instrument/time coverage boundaries, order-independent canonical per-instrument XOR/SUM digest (`source_logical_digest == target_logical_digest`), and exact DuckDB `EXCEPT ALL` multiset diff (`multiset_diff_row_count == 0`). Destination `SEALED` status is granted strictly *after* equivalence passes; research-readiness reports must be recomputed cleanly for the new version rather than copied.
- **Controlled Pilot & FYERS Written Governance Mapping (`quantedge.ingestion.pilot`, `configs/pilot_fyers_standard.toml`):**
  - `FyersGovernanceChecklistItem` (`FyersGovernancePermissionKey`): explicitly maps FYERS written responses for local historical storage, post-subscription retention, personal backtesting/ML, private cloud storage, raw price availability, corporate-action formulas, historical volume adjustment, and `15:30–15:39 IST` post-close origin to `GovernanceStatus` and `SourceGovernanceRecord` (all strictly `False` / `UNVERIFIED` until written `written_reference_id` + `verified_at_utc` are recorded).
  - `ControlledPilotSpec` & `PilotPreflightReport`: binds `RELIANCE`, `TCS`, `HDFCBANK`, `SBIN`, `INFY`, `NIFTY50`, `20` verified completed trading sessions, `1m` & `1d`, Standard quota (`4/s, 40/m, 4,000/d`), `max_http_attempts=200`, `AdjustmentStatus.UNVERIFIED`, explicit `PilotAbortConditions`, and hard real-execution/archival locks.

---

## 9. Backtesting Replay, Signal, OrderIntent & External Calendar References (`Phase 2A`)

- **Strategy & Observation Contracts (`quantedge.strategies`):**
  - `CandleObservation` (`@dataclass(frozen=True, slots=True)`): carries `instrument_id`, `timeframe`, UTC `bar_open_time_utc`, `bar_close_time_utc`, `event_time_utc`, `availability_time_utc`, `availability_source`, `effective_availability_time_utc`, fixed-point `Int64 * 10_000` prices (`open_scaled`..`close_scaled` with `.open_decimal()`..`.close_decimal()` accessors), nullable `volume`, `is_complete`, sorted `quality_flags`, and replay `sequence_number`.
  - `ObservationBatch`: groups all simultaneous observations sharing `decision_time_utc == effective_availability_time_utc` without splitting across streaming chunk boundaries.
  - `TradingSignal` / `SignalLeg`: immutable Pydantic v2 contract requiring UTC causality (`earliest_executable_time_utc >= decision_time_utc >= event_time_utc`), finite `Decimal` conviction in `[0, 1]`, and non-tradable `INDEX` exclusion.
- **Portfolio Proposal Contracts (`quantedge.portfolio.contracts`):**
  - `OrderIntent` / `OrderIntentLeg`: immutable Pydantic v2 boundary contracts separating portfolio sizing proposals (`execution_mode` restricted from `RESEARCH`, `Decimal` notional/margin/max-slippage caps, `earliest_executable_time_utc >= processing_time_utc >= event_time_utc`) from Phase 2B accounting and `risk`/`execution`. Boundary ordering enforces `bar_open_time_utc < bar_close_time_utc <= availability_time_utc <= decision_time_utc <= earliest_executable_time_utc <= future_fill_time_utc`.
- **Replay & Reproducibility Contracts (`quantedge.backtesting`):**
  - `BacktestConfig`, `BacktestSimulationPolicy`, `ExecutionTimingPolicy`, `ResearchRunMode` (`SYNTHETIC_EXPLORATORY` vs `RESEARCH_DIAGNOSTIC` vs `AUTHORITATIVE_BACKTEST` blocking synthetic/unverified data, diagnostic bypass flags `ALLOW_UNVERIFIED_CALENDAR` / `exclude_post_close=False` / `FAST_STAT` / `allow_unknown_availability=True`, missing/stale/non-ready `QualityReportStore` reports, and dirty Git working trees), `AvailabilityPolicy` (`OBSERVED_ONLY` vs `ESTIMATED_POLICY_ALLOWED`), `SessionFilterPolicy`, `SimulationClockSnapshot`, `DatasetSnapshotRef`, `QualityReportRef`, `SourceIdentityRecord` (`git_commit_sha`, `working_tree_dirty`, `dirty_paths_count`, `source_code_sha256`, `lockfile_sha256`, `combined_source_digest` excluding credentials/secrets/datasets/personal files), `ReproducibilityManifest`, `ReplayStateSnapshot`, `SimulationDiagnostics`, `BacktestRunIdentity` (separating unique `run_id` + wall clocks from deterministic `result_fingerprint_sha256`), and `BacktestReplayResult`.
- **Candidate NSE Holiday Circular References (Unverified / Not Yet Downloaded):**
  - Candidate annual NSE holiday circulars tracked for Phase 1C.5B/C: `2021: NSE/CMTR/46623`, `2022: NSE/CMTR/50560`, `2023: NSE/CMTR/54757`, `2024: NSE/CMTR/59722`, `2025: NSE/CMTR/65587`.
  - **Caveat:** Annual holiday circulars alone are insufficient for authoritative historical calendar coverage; subsequent amendments, rescheduled settlement/trading days, Muhurat sessions, and exceptional closures or special Saturday trading sessions must also be acquired and verified before unlocking authoritative research datasets.

---

## 10. Order Lifecycle, Fill, Slippage & Liquidity Contracts (`Phase 2B`)

- **Portfolio Proposal Extension (`quantedge.portfolio.contracts`):**
  - `OrderType` includes `MARKET`, `LIMIT`, `STOP_MARKET`, and `STOP_LIMIT`; `OrderIntentLeg.stop_price` (`Decimal | None`) is required on stop orders, forbidden on `MARKET`, and checked alongside `limit_price`.
- **Simulated Order & Fill Contracts (`quantedge.backtesting.orders`):**
  - `OrderStatus`: `CREATED`, `ACCEPTED`, `OPEN`, `TRIGGER_PENDING`, `PARTIALLY_FILLED`, `FILLED`, `CANCELLED`, `REJECTED`, `EXPIRED` with `ALLOWED_ORDER_TRANSITIONS` and `TERMINAL_ORDER_STATUSES` enforced fail-closed by `OrderStateMachine`.
  - `SimulatedOrder`: immutable `BACKTEST`-only order state tracking exact `Decimal` limit/stop/`tick_size`/`average_fill_price`, `lot_size`, `requested_quantity`, `filled_quantity`, `remaining_quantity`, optional `exit_coordination_group`, `processed_fill_ids`, and `earliest_executable_time_utc` (`>= accepted_at_utc`).
  - `FillRecord`: immutable fill event storing `Decimal` `reference_price`, `execution_price`, `slippage_per_share`, `gross_notional` (gross before Phase 2C brokerage/taxes), `bar_open_time_utc`, `bar_close_time_utc`, `fill_time_utc` (bar-level opportunity), `recognized_at_utc` (`>= max(bar.effective_availability_time_utc, fill_time_utc)`), `visible_to_strategy_at_utc` (`>= recognized_at_utc`), `is_partial`, `is_opening_gap_fill`, `is_outside_bar_range`, and explicit `assumption_note`.
  - `ExecutionDiagnostics` & `ExecutionReport`: surface deterministic fill, rejection, cancellation, expiry, stop activation, gap trigger/limit, pre-eligibility bar skips, incomplete/zero-volume/session skips, duplicate-bar skips, inventory reservation rejections / fill-time caps / coordinated exit cancellations, out-of-bar-range fills/rejections, liquidity partial rationing, and all ambiguous intrabar event counters.
- **Replay Metadata & Fingerprints (`quantedge.backtesting.contracts`, Phase 2B Audit):**
  - `BacktestConfig.execution_policy` (`SimulationExecutionPolicy`) participates in `BacktestConfig.config_digest()`, `ReproducibilityManifest.execution_policy_digest`, and `BacktestReplayResult.execution_fingerprint_sha256` + `result_fingerprint_sha256`, failing closed under `AUTHORITATIVE_BACKTEST` on optimistic ambiguity/touch/post-close/unreserved settings.
- **Slippage & Liquidity Contracts (`quantedge.backtesting.slippage`, `quantedge.backtesting.liquidity`):**
  - `SlippageModel` / `ZeroSlippageModel` / `FixedBpsSlippageModel` / `TickBasedSlippageModel`: pure `Decimal` adverse pricing with `ROUND_CEILING` (`BUY`) and `ROUND_FLOOR` (`SELL`) tick alignment clamped cleanly within `limit_price`, paired with `OutOfRangeFillPricePolicy` (`ALLOW_AND_RECORD`, `CLAMP_TO_BAR_RANGE`, `REJECT_FILL`).
  - `LiquidityPolicy` & `BarLiquidityAllocator`: per-`(instrument_id, bar_open_time_utc)` share pool (`floor(bar.volume * max_volume_participation)`, strictly `0` when `volume is None` / `<= 0` / `not is_complete`) shared sequentially via `FIFO_SUBMISSION` across competing orders. Explicit disclaimer notes that OHLC bar volume participation models cap total simulated share volume rather than inferring L2 queue positions.

---

## 11. Portfolio Accounting, Transaction Cost & Read-Only View Contracts (`Phase 2C`)

- **Currency, Product & Accounting Policy Contracts (`quantedge.portfolio.contracts`, `quantedge.portfolio.accounting`):**
  - `INR_CURRENCY = "INR"`, `INR_PAISE_QUANTUM = Decimal("0.01")`, and `round_inr()` (`Decimal.quantize` with explicit `ROUND_HALF_UP`) govern every cash, cost, cost-basis, and equity amount; `OrderIntent.product_type: ProductType | None` (`DELIVERY` / `INTRADAY`) cleanly propagates product intent through `OhlcExecutionSimulator`.
  - `AccountingPolicy`: configures `initial_capital` (`Decimal > 0`), `base_currency="INR"`, `default_product_type`, `holding_intent`, `settlement_policy` (`SaleProceedsAvailabilityMode`: `T_PLUS_1_RESTRICTED` [synthetic default, verification required for authoritative use], `PARTIAL_IMMEDIATE_80PCT`, `IMMEDIATE_RESEARCH_ASSUMPTION`; `settlement_lag_trading_days`, measured in covered clearing business days with an explicit settlement calendar), `overrun_fill_policy` (`CashOverrunFillPolicy`: `REJECT_FILL` / `REDUCE_QUANTITY_TO_AVAILABLE`), `intraday_eod_policy` (`IntradayEodPolicy`: `REJECT_OVERNIGHT_CARRY` / `FORCE_LIQUIDATE_AT_ELIGIBLE_BAR` / `CONVERT_TO_DELIVERY_AND_RECONCILE` [rejected]), `stale_valuation_policy` (`StaleValuationPolicy`: `CARRY_LAST_ELIGIBLE_AND_FLAG` / `REQUIRE_FRESH_WITHIN_WINDOW_OR_FAIL`), and `buy_reservation_slippage_buffer_bps` / `fee_cushion_bps`. `AccountingPolicy` participates in `BacktestConfig.config_digest()`, `ReproducibilityManifest.accounting_policy_digest`, and `result_fingerprint_sha256`.
  - `AUTHORITATIVE_BACKTEST` Fail-Closed Gates: rejects `AdjustmentStatus != RAW`, unverified/missing fee schedules (`FeeSourceStatus != VERIFIED`), and `SaleProceedsAvailabilityMode.IMMEDIATE_RESEARCH_ASSUMPTION`.
- **Transaction Cost Contracts (`quantedge.portfolio.fees`):**
  - `FeeSourceStatus` (`SYNTHETIC_TEST`, `VERIFIED`, `UNVERIFIED`), `FeeAggregationScope` (`PER_FILL`, `PER_ORDER_CAP`, `PER_INSTRUMENT_DAY`), `FeeComponentType` (`BROKERAGE`, `STT`, `EXCHANGE_TXN`, `SEBI`, `GST`, `STAMP_DUTY`, `DP_CHARGES`, `ADDITIONAL`), `EffectiveFeeSchedule` + `FeeScheduleRegistry` (effective date validation, overlap rejection, `VERIFIED` gating), `TransactionCostBreakdown` (separating explicit fee components from `slippage_attribution_inr` so slippage is **never** double-counted in cash), and stateful `TransactionCostEngine` (`snapshot_state` / `restore_state` for atomic rollback, incremental per-order brokerage cap enforcement across partial fills, once-per-instrument-sell-day DP charge deduction, and GST excluding STT & stamp duty). `build_synthetic_nse_equity_fee_schedule()` explicitly marks parameters as `FeeSourceStatus.SYNTHETIC_TEST` (non-authoritative).
- **Cash, Position & Equity Ledger Contracts (`quantedge.portfolio.cash_ledger`, `position_ledger`, `accounting`, `strategies.contracts`):**
  - `CashLedger` (`CashLedgerEntry` types: `INITIAL_CAPITAL`, `BUY_RESERVATION`, `RESERVATION_RELEASE`, `BUY_SETTLEMENT`, `SELL_PROCEEDS_CREDIT`, `TRANSACTION_COST`, `SETTLEMENT_RELEASE`): tracks `total_cash`, `reserved_cash`, `unsettled_cash`, and `available_cash = total_cash - reserved_cash - unsettled_cash`, rejecting negative free cash/overdrafts and enforcing `opening_capital + sum(cash_flows) == total_cash` (documented as a simplified research cash/settlement ledger, not a full broker clearing/margin ledger).
  - `PositionLedger` (`PositionState`, `AcquisitionLot`, `PositionLedgerEntry`): enforces long-only equities, tracks `weighted_avg_price` (`4dp` internal display), `remaining_acquisition_cost` (`2dp`), `remaining_acquisition_fees` (`2dp`, pro-rata allocated across partial exits with exact remainder on full liquidation), `gross_realized_pnl`, `net_realized_pnl`, and retains immutable `AcquisitionLot`s for future FIFO/tax extension.
  - `PortfolioEquitySnapshot`, `AccountingDiagnostics`, `AtomicFillOutcome`, `AccountingReport`, and `PortfolioView` (`quantedge.strategies.contracts`, strictly read-only `as_of_utc <= current_time_utc` snapshot exposed on `StrategyContext.portfolio_snapshot`).


### Phase 2C audit contract

INR amounts use Decimal half-up rounding to one paisa. Buy fills spend the order's own reservation plus available cash. Competing reservations and unsettled proceeds remain unavailable. Partial disposals allocate weighted-average consideration and acquisition fees pro rata. Full liquidation consumes the exact residual. Execution prices include slippage and the separate attribution field has no cash effect.

The complete equity artifact contains sequence, timestamp, cash components, position value, realized and unrealized P&L, costs, exposure and valuation status. A run reference carries physical and logical SHA-256 digests, row count and timestamp bounds. The JSON preview reports its retained count and truncation flag. See ADR-037 for reload and migration.

Authoritative accounting additionally requires raw prices, contiguous dated fee evidence, applicable settlement rules, settlement-calendar coverage and verified non-synthetic corporate-action coverage for every requested instrument and date. An empty action ledger alone supplies no coverage evidence.

## Phase 2D performance report schema 1.0

`AnalyticsConfig` fixes methodology 2D.1, return sampling and annualization, risk-free and target rates, minimum observations and CAGR duration, stale valuation handling, optional benchmark identity/convention, exact-interval alignment, episode attribution, two-sided turnover and duration convention. `PerformanceReport` contains typed returns, risk, two drawdown summaries, trades, costs, exposure and benchmark groups, observed-period returns, diagnostics and the exact source and configuration identities. Metric values are finite Decimals serialized as JSON strings. Returns, drawdowns and allocation ratios are fractions. Monetary values are INR.

New persisted replay records add optional `session_bounds` and `position_fill_entries`. Bounds use UTC exchange-session endpoints. Fill entries are the immutable authoritative position ledger's fill-linked rows in ledger order. Previous files deserialize without migration. They can support absolute and observation-level analytics when their complete equity history exists. Missing session or trade evidence appears in diagnostics. Runs lacking a complete persisted history require a new replay to evaluate.

Report publication uses a single checksummed JSON envelope under `gold/analytics/`. Atomic replacement publishes data and checksum together. The source-run ID and logical fingerprint determine the report lookup ID. Canonical sorted JSON hashes include configuration, material source evidence, metric values and diagnostics. Generated run IDs are excluded from the logical digest. A separately sealed warehouse can have a different dataset identity. Report loading validates schema, payload checksum, logical identity and lookup ID. The source history remains in the backtest store.

### Phase 2E.2A analytics report schema 1.1

New persisted runs add optional `closing_valuations` mapping verified nominal session closes to their specific effective valuation times. Replay records a mapping only when the complete universe has eligible closing bars and the snapshot is complete and fresh. An empty tuple means no qualifying close was observed. An absent field identifies legacy evidence. Analytics reports the legacy limitation and retains independently available full-history performance. Schema 1.0 report envelopes retain their original checksum and logical identity on reload and save.

The report marks session intervals as `open_to_close`, `initial_partial` or `close_to_close`, and month/year intervals as `period` or `partial_period`. Diagnostics separately record `performance_return_count` (session performance intervals), `periodic_return_count` (risk sample) and `aligned_intervals` (benchmark sample), along with both effective annualization factors and frequencies. Config supports `benchmark_session_annualization_factor` and `min_reliable_observations`. Existing explicit portfolio factors retain their frequency. A portfolio observation frequency still requires its own explicit factor.

### Phase 2E.2B integrity and analytics schema 1.2

New persisted replays carry integrity version 1.0, the original signal digest and the accounting evidence used by the canonical fingerprint. A separate digest ties the result to the saved position fills, session bounds, closing valuations, manifest and accounting artifact reference. Analytics verifies these digests before reading equity. The logical result fingerprint remains stable across the choice to persist. When signal collection is disabled, analytics checks the stored signal digest through the result fingerprint. Older replays retain a legacy-unverified status because they lack the required digest inputs and evidence seal.

Analytics schema 1.2 records the implementation source and lockfile digests, Git revision and dirty status where available, package and runtime dependency versions, and methodology. These values participate in the logical report fingerprint. Legacy schema 1.0 and 1.1 reports preserve absent provenance and their original hashes. Open and closed episodes each report net realized P&L and actual transaction charges in INR. Partial exits contribute to the open episode until the position returns to flat.

### FYERS scoped findings and historical OHLCV (Phase 1C.5B.1)

Governance record schema 1.1.0 adds dated written findings with `CONFIRMED`, `DENIED` or `UNRESOLVED` status. The owner-supplied 11 December 2026 response from Rupesh Kumar Jha confirms individual local storage, offline backtesting and statistical/ML development for personal trading or investing without separate activation. Paper and virtual trading are prohibited. That initial response left private VPS storage, post-subscription retention, real-time paper restriction scope and cross-broker signals open. See the written follow-up below. Aggregate operational and archival gates remain separate.

New FYERS equity candles use schema 1.1.0 and `PROVIDER_ADJUSTED` for both prices and historical traded volumes. The provider reports adjustments for splits, bonus issues and cash dividends. Exact factors, reinvestment conventions and revision timing remain unresolved. Schema 1.0.0 candles and manifests preserve their original interpretation. FYERS index status remains unverified. New equity and index batches require separate dataset identities where their adjustment conventions differ. Existing reference repositories can import updated governance as a new record revision using the existing import mechanism.

Provider capabilities carry advertised product depth as a rolling window or dated exchange boundary. Standard advertises one year of one-minute and five years of daily history. Prime NSE advertises one-minute history from 4 December 2017 and daily history from 1 January 1998. Prime BSE advertises both from 28 May 2019. These limits are distinct from request size and instrument-level coverage.

Calendar entries may carry a documented, observed closing-auction window and a list of eligible instrument IDs for that date. The 15:30 through 15:39 IST minute labels correspond to intervals ending by 15:40. Eligible observations receive the closing-auction flag. Unresolved candidates enter quarantine. Regular-session Silver and replay defaults exclude closing-auction activity.

### Phase 3A feature schema 1.0

Each `FeatureSpec` fixes its kind, period count, timeframe, required close input, compatible adjustment basis and methodology version. Sorted canonical specification hashes identify features and reject duplicate registrations. A feature manifest binds the set and policy to dataset ID, version and snapshot digest, provider, universe, run window, declared input policy, effective calendar evidence and implementation source digest. Replay binds that manifest to its logical result fingerprint. Disabled feature configuration omits the new fields to preserve existing replay hashes.

Long-form output keys are manifest ID, feature ID, instrument ID, timeframe, and decision and bar-close timestamps. Rows carry the effective availability timestamp, latest input availability source, an estimated-input indicator for the full valid window, adjustment basis, status, reason, and nullable Float64 value. Audit or Parquet exports carry the manifest alongside the rows. Valid values are finite. Other statuses distinguish insufficient warm-up, missing input, invalid input and unavailable observation. No emission for a key at a decision is represented by an absent lookup in the strategy view.

Return over N periods is (latest close − close N bars earlier) divided by that earlier close and requires N + 1 bars. SMA averages N closes in INR. Deviation is (latest close − SMA) divided by SMA. Return and deviation are fractions. Closes 100, 110 and 121 yield latest one-period return 10%, two-period return 21%, three-period SMA 110.333333, and deviation 32/331, or 9.667674%. Rolling sums accumulate scaled integers and divide once for Float64 output. Historical and incremental outputs use identical calculations and compare exactly for identical batches. Worked expectations use a relative and absolute tolerance of 1e-12.

### Phase 3B.1 indicators, methodology 1.0

The Phase 3A manifest and long-form output schema accept additive indicator kinds and optional parameters. Existing specifications omit the new fields and retain their identifiers. Each scalar output has a distinct feature ID. Request MACD, its signal or its histogram with the same named periods to share one dependency graph. Bollinger middle, upper and lower bands are also separate specs. Default parameters normalize to the same identity as their explicit equivalents. The observation contract still accepts close-only inputs. True range and ATR use the optional typed scaled OHLC extension and validate positive values and a high/low envelope that contains both open and close.

Output rows retain their input timeframe. Specification units are price for EMA, SMA, MACD components, true range, ATR and bands. ROC and percentage deviation are fractions. RSI is on 0–100, Z-score is in standard deviations, and return volatility is a fraction per candle at the configured timeframe. The feature manifest carries the adjustment basis and continues to mark retrospective or unverified series. See the research methodology for initialization and boundaries.

### Phase 3B.2 indicator inputs and dependency alignment

The long-form schema and methodology remain at version 1.0. Each new scalar kind has a deterministic ID. Optional AlignmentSpec binds the dependency timeframe, instrument (defaulting to the target), optional registered non-dependent feature ID, freshness in seconds, session-carry policy and retained point limit. Inputs must share the manifest's dataset, provider, calendar and adjustment basis. Explicit benchmark instruments must belong to the source universe. Replay must include dependency timeframes. Missing, stale, out-of-session and unusable dependencies carry separate reasons. Unmatched return intervals leave the paired statistics unavailable until the window warms up again.

The engine joins a dependency close at or before the target close and effective availability at or before the decision. Both dependency timestamps must meet the freshness cutoff. Equal closes in the same decision are evaluated independent of input ordering. Valid joined rows record the later target and dependency effective availability. The availability-source column describes the target, and the estimated-input flag marks any estimated contributing candle. Dependency policy is part of the feature ID and manifest.

The optional VolumeFeatureObservation port accepts missing volume as None and accepts observed zero as a valid volume. Observations that lack the field can still supply close-based features. OpeningGapEvidence supplies per-instrument, per-session action coverage with a timezone-aware known time, a source reference and a clear or corporate-action outcome. Missing or future-known coverage leaves the feature unavailable. Opening gaps require a raw price basis.

### Phase 3C regime schema 1.0

FeatureConfig optionally registers RegimeSpec records. Each record fixes its scope, timeframe, four native feature IDs, freshness, threshold and transition settings and volatility window. Instrument scope may apply to the configured universe or a named instrument. Benchmark scope requires a named instrument in that same universe. Dependency kinds must be two EMAs with increasing periods, ADX and either normalized ATR or return volatility, all on the same timeframe and adjustment basis. Normalized ATR uses the existing range input contract and divides Wilder ATR by the same candle's close in scaled units. It emits a fraction and shares the ATR smoother for equal periods.

The regime ID hashes the canonical registration, including schema and methodology version. The feature manifest binds all registrations to the source snapshot, adjustment basis, calendar and implementation digest. Older configurations and persisted manifests omit regime registrations and continue to deserialize with the same configuration identity. The existing long-form feature schema remains available. Observer-facing RegimeObservation records are immutable and carry the manifest and regime IDs, scope, instrument, timeframe, decision time, dependency close and availability times, three labels, and separate evidence quality and measured values. Volatility reports the pre-update reference size and, after warm-up, its quantile cutoffs. Evidence records whether estimated inputs contributed to the measurement, including the volatility reference window. Regime labels and observations can be reproduced from the manifest and input stream. Individual observations are exposed in the decision view and have no separate persisted table.

A FeatureStrategyContext can access regime observations through its existing FeatureView. Use the explicit benchmark scope for a benchmark lookup. If there is no native candle for a registered stream in a decision, the view exposes unknown with insufficient or stale evidence. Any retained timestamps on such a record describe the previous observed candle. Multiple eligible native closes in one decision advance distinct samples and publish the latest reading per registration. Older contexts and strategies can keep using their current interfaces.

### Phase 3D.1 intraday strategy schema 1.0

OpeningRangeConfig, VwapTrendConfig and MeanReversionConfig carry versioned parameters in native timeframes, minutes, seconds, fractional distances and indicator units. Strategy IDs include a version and the strategy configuration digest participates in replay provenance. Plugins emit existing single-leg TradingSignals with deterministic identities. Session-capped entry signals carry a validity deadline and decimal-string reference price and stop-distance metadata. Mean reversion can also carry a decimal-string target fixed at the signal. Quantities and order lifecycle are downstream concerns. The existing serialized signal and order contracts retain compatibility.

The optional IntradayStrategyContext publishes an immutable IntradayView for managed replay. It includes observed session bounds and cutoffs, instruments with a working entry or exclusive liquidation, and known entry execution times. Portfolio holdings still come from recognized accounting. Feature and regime inputs must match the same instrument, timeframe, basis and completed candle. Absent or stale evidence cannot create a position or change a working order through an entry signal.

Replay requires a matching execution timeframe, observed session evidence for fills, raw prices, sell reservations, lot-aware liquidity, a stop-risk sizing policy, INTRADAY accounting and causal forced square-off. Existing feature-only and signal-only plugins keep their normal replay path. Baseline intraday replay rejects seeded holdings, external order proposers and authoritative mode.

### Phase 3D.2 delivery strategy schema 1.0

EmaSwingConfig, RelativeStrengthConfig, BuyAndHoldConfig and CashOnlyConfig bind the nominated universe and its availability, daily feature parameters, ranking clocks and portfolio rules to the strategy digest. Managed delivery uses a read-only DeliveryStrategyContext extension with point-in-time session dates and immutable working-order sets. Crossover, ranking and passive entries retain the existing single-leg TradingSignal schema. Decimal-string metadata carries stop distance, trailing candidates, rank evidence or a passive entry cash budget. A FLAT signal with a specific metadata reason can propose tightening protection or withdrawing a pending rank entry. These remain analytical instructions for the replay adapter and carry no broker authorization.

The simulator adds GTC for managed delivery SELL market and stop-market orders. New carry intents and simulated orders use schema 1.1.0. Existing DAY and IOC snapshots keep schema 1.0.0 and retain their lifecycle rules. Carry orders stay inventory-reserved across observed sessions. A changed lot or tick specification makes an outstanding carry fill unsupported. Trailing replacement and terminal cancellation are explicit order audit events. No new persistence store is required. Preparation accepts the existing corporate-action coverage and clearing-calendar contracts.

Persisted analytics report terminal equity through the existing complete equity stream. The delivery replay requires an observed last-session execution-timeframe closing mark and rejects stale terminal holdings. A terminal position retains its realized/unrealized split and unpaid future exit charges are excluded. The cash baseline uses the same equity and analytics contracts.

### Phase 3D.3A protection diagnostics and universe provenance

Managed active replay emits optional protection diagnostics schema 1.0 in the execution report. The execution fingerprint covers this payload. The report keeps per-run counters and maxima plus the 16 most recent completed or censored initial protection intervals. Each interval records entry fill identity, actual filled quantity, execution and recognition times, and the first observed full-bar stop opportunity, liquidation or end of observation. Elapsed durations are integer microseconds. The quantity maximum is per instrument. An eligible stop is a working order for the quantity and can still fail to fill. Subsequent uncovered candles, including after an exit replacement, contribute to the candle counters. Missing, ineligible and non-trading candles provide no price evidence.

Confirmed and ambiguous breaches are separate counts of observed uncovered candles. At entry, the later close can confirm a breach. The entry candle's untimed low supplies only a possible breach or excursion. For inventory carried through a fully uncovered subsequent candle, its low can confirm a breach. For a candle with an earlier liquidation, only evidenced pre-liquidation prices can confirm the breach. Excursion is measured in INR per share against the entry fill. The possible excursion can include unordered extrema. Neither metric causes a simulated fill.

Optional IndexUniverseSelection schema 1.0 identifies the complete fixed index membership effective on the replay start date, selected at a bounded as-of cutoff and bound to the dataset's reference snapshot. Replay requires the matching reference repository to recompute its archived snapshot content identity. The selection hashes observed membership revisions and coverage records recorded by the cutoff. Revisions unavailable at selection time are excluded. Stale or future cutoffs, absent coverage and a mismatch with the complete strategy universe fail closed for authoritative research. Non-tradable indices loaded for analytical features are outside the investment universe. Managed exploratory runs without a selection carry an explicit synthetic or declared provenance label. Existing run schemas still read absent optional fields with their original fingerprints.

### Planned news and event contracts

The following describes a proposed versioned contract for Phase 4 approval. This phase introduces no runtime news schema or migration.

| Proposed record | Required semantics |
|---|---|
| Source and entitlement evidence | Provider, source document or feed ID, official filing or announcement ID where present, license revision and permitted retrieval, retention, research, display and derived use. Include historical coverage and any publication or revision delay. Store source payloads only within the granted rights. |
| Article or announcement revision | Stable source item ID, immutable revision ID, content hash and predecessor. Separate claimed publication time, first observed availability, ingestion time, source revision time and observed availability of the revision. Unknown availability remains unknown. |
| Resolved event | Stable event ID, event class, dated issuer/security/sector/macro links and their evidence, duplicate group, constituent source revision IDs, and point-in-time reference snapshot identity. Preserve conflicting sources and supersession evidence. |
| Feature and extraction evidence | Sentiment direction, relevance, severity, novelty, credibility and recency as separate versioned fields with units, confidence or validity status, and configured decay and lookback. Record model/checkpoint, prompt or rule version, input fingerprints, extraction and decision time, output digest and implementation identity. Missing coverage, no observed qualifying event, invalid scores and observed neutral sentiment remain distinct states. |

Use only available source revisions and entity mappings at decision time. A news feature becomes usable after its input arrives and the extraction is available to the decision path. A later article revision, duplicate merge or entity mapping cannot change earlier decisions. Model evaluation must preserve data vintages and extraction clocks when comparing quantitative-only and sentiment-enhanced features.

### Phase 3D.3B synthetic checkpoint comparison schema 1.0

The offline comparison runner emits one version 1.0 summary with the sealed dataset digest, benchmark point digest, replay window, per-run candle counts, total observations across strategies and measured resource usage. Each row carries the versioned replay configuration, strategy configuration digest, verified result/accounting/execution/analytics fingerprints and the complete existing analytics payload. Existing metric status and reason fields remain intact. Protection is the existing execution report payload when applicable. A null protection payload indicates an inapplicable audit for a passive control. Terminal equity, exposure, reconciliation, retained history and elapsed time belong to each run. Re-sealing the same synthetic price path can assign new file identities, so equal fingerprints are tested on the same seal.

This summary adds no field to replay or analytics schemas. Synthetic cash equity and index data retain their exploratory designation.

### Phase 3E.1 experiment registry schema 1.0

The local SQLite registry stores canonical experiment specifications, base and resolved strategy parameters, trial identities, attempt history and result references. Specifications pin the replay and analytics configurations, dataset and reference snapshot identities, implementation and Git provenance, and auxiliary execution evidence. The replay config binds the evaluation window, capital, fees, sizing constraints and execution policy. Existing replay and analytics stores retain the large artifacts, and the runner verifies their checksums and logical fingerprints before completion or reuse.

Search axes accept discrete integer, decimal, categorical and Boolean values. Decimal candidates serialize as canonical strings. Axes sort by name and candidate order is declared. Cross-parameter rules are numeric less-than comparisons. Grid traversal uses mixed-radix indexing. Seeded random traversal uses a random offset and coprime stride, giving a reproducible permutation without materializing the Cartesian product. It samples without replacement and does not promise uniform sampling over subsets. The runner reports budget completion or space exhaustion.

A local advisory lock prevents concurrent runners against the same registry. Transactional attempts recover interrupted trials up to their attempt budget. A persisted replay whose ID reached the registry can resume artifact verification directly. A kill between replay persistence and recording its ID can leave an orphan artifact. Completed trials are verified and reused. Failed trials and completed evaluations rejected by hard constraints remain available for audit.

### FYERS written follow-up and experiment CLI bundle

The owner-supplied FYERS follow-up confirms Prime-only retention after expiry for personal offline research and backtesting, subject to API terms. Personal historical statistical and ML research is permitted within those terms. Historical equity prices and volumes are provider-adjusted and may be revised retrospectively. Original unadjusted history is unavailable. Exact methodology, private VPS/cloud storage and cross-broker use of derived models remain unresolved. FYERS data may not facilitate trading through another broker. The paper and virtual trading prohibition includes private real-time simulated execution and forward-testing.

The follow-up adds a scoped finding to governance schema 1.1.0 and updates the current checklist. The broader retrieval, retention and archival flags require independent approval. Existing governance records, datasets and manifests require no migration. Upstox and NSE enquiries remain pending.

The version 1.0 synthetic CLI bundle contains a pinned `ExperimentSpec`, base EMA configuration, instrument and calendar evidence, synthetic settlement dates and optional action coverage. Use an existing sealed, standalone warehouse snapshot with synthetic provenance. Planning writes no registry or replay artifacts. Execution is capped at 32 trials, 4,096 candidate configurations, 31 evaluation days, 16 instruments and 100,000 dataset rows. Results include objective evidence, per-constraint outcomes and successive Pareto layers. A failed constraint or unavailable objective excludes the trial from ranking while retaining its completed artifacts.

Search termination reports the budget, exhaustion or both. After reaching the budget in a filtered space, the planner examines at most 32 additional positions. If it cannot establish exhaustion or find another eligible candidate in that span, exhaustion is `unknown`. The SQLite schema and experiment and trial fingerprints are unchanged by the termination status.

### Phase 3F.1 walk-forward contracts

Walk-forward specifications, folds, outcome intervals and reports use schema 1.0. A specification pins the full Phase 3E.1 experiment template and a digest of the observed calendar entries known at the planning cutoff. A fold identity binds ordered training, gap, warm-up and test session boundaries. A partial final test can be rejected or recorded as incomplete with its available session count. It receives no replay. The SQLite registry adds walk experiment, fold and attempt tables alongside existing version 1 trial tables. Existing registries require no manual migration.

Timed replay warm-up is an optional synthetic replay field, `warmup_until_utc`. It is excluded from legacy serialization and configuration fingerprints when absent. It is mutually exclusive with count-based warm-up. Replay availability before the cutoff feeds feature state and the warm-up callback. A prior candle arriving at or after the cutoff is discarded in timed mode. The evaluation cash ledger opens at the cutoff. The warm-up portfolio view stays flat and warm-up valuations are excluded from persisted equity history. Each requested warm-up session needs observed close evidence across the execution universe. Legacy replay behavior is preserved.

The fold registry identifies the training experiment, winning trial and verified training artifact. The selected configuration and its digest are persisted together with a fold-specific selection digest before any test replay. A completed fold also carries the verified test result, execution, accounting and analytics references.

### Phase 4A.1A ML dataset schema 1.0

The immutable specification pins the sealed dataset, observed calendar cutoff and fingerprint, dated instrument registry and optional constituent reference snapshot. The declared universe is known before the horizon. Reference-backed builds use the starting cohort and check its point-in-time membership each decision. Instruments can be excluded once a lifecycle event becomes known. The synthetic CLI accepts a fixed synthetic cohort. The build requires RAW synthetic OHLCV and explicit no-action evidence. It rejects action-bearing inputs, provider-adjusted data and authoritative classifications. Existing datasets and manifests require no migration.

Each partition has a separate feature Parquet file and a separate label Parquet file, joinable by stable instrument and decision row identity. Wide feature columns preserve specified order and carry effective availability and status. The label file records definition name, entry reference in scaled integers, outcome and availability, eligibility and exclusion, and optional class and reference return. Reference returns use signed fixed-point decimal output at 12 places, rounded half-even after classification. Purged labels carry no target value or event. The manifest binds feature and label schemas, ordered label definitions, artifact checksums, counts, source and dependencies. Holdout reports disclose planned boundaries and row counts only. Checksum verification checks all files without decoding rows.

### Phase 4A.1B training artifact schema 1.0

A training specification pins the dataset ID, target, ordered feature names, missing/category policies, evaluation thresholds, bounded candidates, resource limits and seed. A result binds the dataset feature schema, target definition, partition boundaries and checksums, eligible counts, source and dependency versions, fitted candidate checksums, validation metrics and the selected test metrics. The directory identity hashes the frozen selection and final result documents. The selected model hash is verified against its opaque local pickle. Verification never deserializes it. The pickle is trusted local output for a future compatible loader under Phase 4A.1C. It is unsafe to deserialize untrusted copies. Existing dataset manifests remain readable.

### Phase 4A.1C registry and predictions

Model, lifecycle and prediction contracts use schema 1.0. Model identity binds the training artifact and model hashes, the dataset specification, dependency and source provenance, and the local operator's trust and simulated availability attestation. The registry preserves registration and terminal rejection or retirement events. A training artifact cannot be re-registered with different metadata or reused after retirement. Existing training artifacts require no migration. Actual creation time can be supplied as an operator attestation and is unknown when absent. Registration time and simulated historical availability are distinct timestamps.

Prediction requests bind the instrument, source observation and decision times, ordered feature values and availability, model hash, target horizon, and feature schema and methodology fingerprints. Results carry finite regression outputs or class-ordered probabilities, or explicit rejection reasons. Artifacts are written atomically under a canonical SHA-256 filename. Integrity verification checks canonical bytes and the prediction contract. Repeating the same ordered batch on the pinned stack is deterministic. Individual and batch floating-point outputs are compared at absolute tolerance 1e-12.

### Phase 1C.5D local sample diagnostic schema 1.0

A diagnostic binds raw file and inspection-spec SHA-256 digests to explicit provenance, owner-authorized inspection, mapping, instrument IDs, timestamp semantics, units, adjustment basis and coverage window. Budgets cap each file at 8 MiB, decoded Parquet metadata at 32 MiB, samples at 50,000 rows and expected calendar buckets at 150,000. The report distinguishes missing observed buckets, unusable observed buckets, invalid rows, unresolved calendar or adjustment evidence and incomplete observations. It never asserts historical visibility from a file timestamp. Existing warehouse and reference schemas require no migration.

### Phase 5A.1 independent pre-trade schema 1.0.0

`RiskPolicy`, `TradeProposal`, `RiskContext` and `RiskDecision` are immutable additive contracts. Proposals wrap the existing `OrderIntent` and identify the account and planned entry protection separately. Context carries dated instrument evidence, observed market timestamps, portfolio/account snapshot references, currently working orders, reconciled cash and eligible inventory, and a read-only buy reservation estimate tied to the intent. Amounts use INR Decimal, quantities use integer lots and timestamps normalize to UTC. A missing working-order snapshot is distinct from an explicit empty snapshot.

A decision binds the exact serialized proposal, policy and context with canonical sorted-JSON SHA-256 fingerprints. Its own content fingerprint includes ordered check outcomes, stable reason codes, decision time and authorized quantity. Decisions stop at the first blocking check and carry zero authorized quantity on rejection. No migration is needed for existing intents, persisted backtests or historical artifacts.

### Phase 5A.2 risk schema 1.1.0

`RiskPolicy` adds the required `SizingLimits` fractions for schema `1.1.0`. `RiskContext` adds the per-share entry bound and the decision-scoped `ExposureState`, ordered by instrument and order identity. Its settled cash is reconciled against ledger cash, unsettled cash and per-order reserves. Held rows carry quantity, observed raw market evidence, planned stop and its first eligible availability. Pending rows join active buy quantities by order ID. The simulator reconciles holding coverage with the position ledger and pending reservations with the cash ledger. Plans describe stop-based research exposure.

The `1.1.0` decision includes the requested-intent, policy and context digests, the admitted quantity, stable check reasons and, when calculated, a sizing assessment. The assessment records pre-intent held and pending notionals, planned risk, marked equity, per-share entry assumptions and validated cash quotes in evaluation order. Canonical JSON fingerprints bind this evidence. Legacy `1.0.0` risk inputs and digests retain their prior semantics. No migration of order, accounting or replay artifacts is needed.

### Phase 5B.1 risk schema 1.2.0

Risk policy `1.2.0` retains required sizing limits and enables one or both explicit concentration controls. Classification evidence records instrument, taxonomy and sector identities, a reference SHA-256, effective dates, observed availability and verification status. Return history binds the instrument, timeframe, raw basis and source identity to bounded interval rows with exact endpoints, first eligible availability and fractional simple returns. Input budgets are 4,096 classification records, 501 instrument/timeframe histories and 512 rows per history. These records are caller-supplied attestations. A source hash binds the reference identity without independently verifying the source.

The decision context canonicalizes ordering and omits future-effective classifications and unavailable observations before fingerprinting. The sizing assessment carries sector identity and notional, correlated group members and notional, and peer coefficients with matched observation counts, when evaluated. Policy, context and verdict use the existing canonical fingerprints. Legacy risk schemas retain their previous hashes and behavior. Persisted reference, feature, order, accounting and replay schemas require no migration.

### Phase 5B.2 risk schema 1.3.0

Risk policy `1.3.0` requires sizing and allocation and may configure concentration. Allocation includes a unique budget per strategy identifier, a fixed product group, a nonnegative integer priority, group ceilings and a cash floor. Context holds canonical ownership rows keyed by instrument, strategy and product for holdings, and by order ID for pending buys. Held rows bind quantities and an acquisition-lot digest. Existing exposure and reconciliation rules still determine quantities, reservations and stop inputs. The sizing assessment records strategy and group capital and planned-risk usage and headroom, with the cash floor and exact validated quotes. Fingerprints include the allocation policy, evidence and assessment. Earlier risk schema hashes retain their original fields. Portfolio, replay and execution artifacts require no migration.

### Phase 5C.1 pre-trade schema 1.4.0 and loss journal schema 1.0.0

The pre-trade policy adds mandatory loss limits in schema `1.4.0`. The context binds a loss admission result to the policy, portfolio, cutoff and checkpoint fingerprint. Earlier pre-trade fingerprints retain their original fields. The independent journal stores sequence, previous and current checkpoint digests, current state and transition reason, the last eligible valuation, baseline and peak evidence, latch flags and operator actions. The valuation fingerprint normalizes free and reserved cash for matching across unchanged equity at the same cutoff, while retaining cash balance, unsettled cash, aggregate exposure, valuation diagnostics and P&L evidence from the accounting snapshot. Calendar revisions are selected as of the decision. A future snapshot does not contribute a valuation fingerprint.

Initialize creates a new file exclusively at the verified opening boundary. Restore requires the original policy, portfolio and a matching checkpoint and chain pointer. SQLite commits each transition transactionally. Local journal integrity uses checksums and SQLite recovery under a trusted filesystem. Existing portfolio, replay and calendar artifacts require no migration. Keep the research journal in a local ignored output location.

### Phase 5C.2 governed replay result schema 1.0.0

`GovernedReplayResult` identifies synthetic local enforcement separately from historical warehouse replay. It fingerprints the canonical bounded observation stream, execution and risk policies, decisions, loss transitions, terminal equity and execution report. It reports sampled held plus pending exposure and planned risk. These samples use available valuation and stop evidence. The existing order, fill, historical replay, accountant and loss journal schemas require no migration.

### Phase 5D.1A execution report and replay manifest schema 1.1.0

New execution reports and execution-bearing warehouse manifests include the profile in their fingerprinted metadata. Monitored cancellation failures surface through the execution fault field. Reports lacking an execution profile retain their original serialization, digests and research mode. Warehouse and CLI inspection interpret historical execution without a profile as `historical_unattested` and a run without execution evidence as `signal_only`. New analytics records carry the interpreted scope alongside the original source mode. No migration or artifact rewrite is required.

### Phase 5D.1C execution report schema 1.2.0

A governed run with a committed protection failure emits optional `protection_failures` evidence. It identifies the fill, instrument, strategy, intended stop, failure reason, modeled fill time and recognition cutoff. Initial and current held quantities reconcile to working, inventory-backed stop coverage plus uncovered shares. Working stop coverage describes a reservation, with matching subject to the normal market and liquidity restrictions.

Failure duration uses the recognition-to-resolution interval, or the report cutoff for unresolved exposure. The existing initial protection diagnostic separately measures modeled execution to the first full-bar stop opportunity, liquidation, or observation end. The new evidence includes the durable halt digest when written, failed BUY cancellation identities, and recovery attempt, order, fill and unresolved status. Report fingerprints cover the new payload. Reports without this evidence keep their previous version and serialization. No loss-journal or historical artifact migration is required.

### Phase 5D.2A causal closing evidence and protection opportunity

A local governed policy opts in through `LossLimits.closing_grace_seconds` with an integer from 0 to 300. Missing configuration selects the historical same-cutoff semantics and omits the field from policy serialization. The effective deadline also respects the valuation freshness limit. Economic session time comes from the observed exchange calendar. The closing candle must cover the final execution interval and belong to that session. Its observed availability and the actual processing cutoff remain distinct. Bars processed after the close are eligible only for closing valuation within this path.

Loss state 1.1.0 adds optional `pending_close` and a completed close receipt on the equity point. Receipts carry the economic close, the calendar revision digest and each held instrument's price and observed availability. Partial marks and conflicts are journaled atomically. Final valuation and decision time remain the actual processing time, while the receipt anchors the scheduled economic close. Older journal rows decode with absent receipt fields and preserve their original checksums. A changed policy remains hash-bound to its own journal and cannot silently adopt a previous journal as new evidence. Conversion requires chronological reevaluation of the original observed inputs.

Governed result 1.1.0 and execution report 1.3.0 can retain the first eligible opportunity's observed availability and processing time. The interval end identifies its modeled bar open. Entry and exit fills supply modeled execution and recognition times. Order records supply submission and earliest eligibility. Configured stop activation delay is separate from a protection installation failure. The historical report and benchmark paths omit the new fields and retain their fingerprints.

### Phase 5D.2B owner-selective accounting

`AccountingPolicy.owner_selective_lots` enables owner-selective FIFO with the local causal governed delivery profile. Each admitted order binds strategy, instrument, side and delivery product. Lots and position ledger entries carry the originating strategy, order and fill identity. Inventory is fungible within each strategy, instrument and product. A SELL consumes its own reservation and its owner's oldest eligible lots. Remaining lot quantity, price basis and acquisition fees reconcile to the portfolio. Unknown ownership, inconsistent reservations and unowned opening balances fail closed.

Accounting report 1.1.0 carries per-strategy, instrument and product rows. Realized P&L derives from original fill entries. Charges stay with the owner of the charged fill. Each instrument's market value is attributed in canonical owner order by differences of cumulative paise-rounded values. That allocates any rounding residual once and reconciles total realized and unrealized P&L. Cash and unsettled proceeds remain portfolio balances. The report identifies owner inventory and P&L without assigning a separate cash balance.

Execution report 1.4.0 and governed replay result 1.2.0 identify the owner-selective scope. Prior reports and unowned lots decode with ownership fields absent and preserve their existing digests. A legacy position cannot be imported as strategy-owned inventory. New runs need explicit opt-in accounting. Persistent order and inventory recovery remains outside this scope.

### Governed intraday and coordinated liquidation evidence

`GovernedIntradayPolicy` 1.0.0 defines an exclusive entry cutoff and later mandatory square-off start, both in minutes before the last verified continuous segment ends. Opt-in execution policy 1.1.0 pairs with accounting policy 1.2.0 and its owner-selective product flag. A single-product instrument aggregate retains its product value. A mixed aggregate carries a null product, with explicit products on owner lots, reservations and order evidence. Financial entries and owner report rows remain attributable by instrument, strategy and product. Accounting report 1.2.0 carries these semantics.

Simulated order schema 1.2.0 records the product explicitly. Execution report 1.5.0 records calendar and authority fingerprints, handoff outcomes, remaining and reserved quantities, awaiting activation, working liquidation and unresolved exposure. The execution audit trail supplies individual cancellation and fill-recognition timestamps. Governed replay result 1.3.0 binds this evidence and identifies a replay stopped before rollover. Older policies, orders and reports retain their existing decoding defaults and fingerprints. Historical artifacts need no migration.

### Phase 5D.2D governed warehouse result

`GovernedWarehouseResult` 1.0.0 is a separate synthetic research artifact with the fixed scope `fully_governed_synthetic_warehouse`. It binds the sealed dataset identity and complete physical manifest checksums, archived reference content and calendar, universe evidence, synthetic settlement and corporate-action coverage, strategy and software identities, configuration, signals and proposed intents. The underlying replay carries the risk-policy fingerprint, decisions, loss evidence, execution and terminal equity. Execution report 1.6.0 adds pre-match BUY revalidation quantities and reason codes. Earlier versions continue to read with empty revalidation evidence and unchanged fingerprints.

The report records `completed`, `incomplete_terminal_valuation` or `unresolved_exposure`. Reloading checks the status against terminal evidence and recomputes the replay, execution and accounting digests. The outer result digest binds those digests to warehouse and strategy provenance. This JSON contract has its own schema. Historical `BacktestReplayResult` and its Parquet history contract need no migration. Full legacy performance analytics, experiment result reuse and walk-forward result reuse remain scoped to their existing artifact format.

Only explicitly synthetic, observed RAW candles on verified session buckets can drive execution. Post-close processing can supply causal closing valuation under the configured grace period. Corporate-action coverage is required for the fixture and eventful windows remain gated. A declared synthetic universe remains exploratory. When constituent selection is requested its archived membership must match the selected universe at the stated cutoff.

### Phase 5D.4 logical warehouse identity and decision-scoped metadata

`GovernedWarehouseResult` 1.1.0 adds `logical_dataset_sha256` and optional `logical_quality_sha256`. The logical dataset digest streams all committed candles in canonical instrument, timeframe and economic-open order. It binds schema, coverage, adjustment, stable references, prices, volume, completeness, quality flags and observed timestamp evidence. Generated ingestion timestamps remain part of physical storage provenance. Verified physical snapshot and manifest checksums remain mandatory.

For 1.1.0 results, `result_sha256` is the research identity and `physical_provenance_sha256` binds the full artifact, including exact snapshot, manifest and quality report receipts. Governed feature provenance and return histories use the logical candle identity. Version 1.0.0 retains the historical full-artifact digest and its original meaning. Dataset name, version and evaluation configuration remain bound to the research result.

The `StrategyInstrumentMetadata` 1.0.0 projection exposes a stable instrument identity, decision cutoff, the specification effective on that date, and observed lifecycle evidence. Listing and delisting dates come from observed events, including announcements effective later. A later observed correction supersedes the prior date and an equal-time conflict withholds it. A specification with an unknown publication time appears only while effective. Its future sunset, undated symbol aliases and provider mappings are withheld. Future or unavailable specifications are gated. The configuration callback receives a validated opening projection. Canonical registry objects and execution-time reference checks retain their existing contracts.

### Phase 1C.5G Global Datafeeds local sample evidence

`GlobalDatafeedsSampleSpec` 1.0 declares authorization, vendor price basis and provenance, integral share units, timezone and an explicit M1 timestamp convention. Dates are parsed using the selected numeric format. Tickers are trimmed and uppercased, then resolved through effective NSE cash-equity instrument aliases. Canonical candidates use the existing candle schema, fixed-point INR prices, half-open M1 intervals and unknown historical availability. Vendor-declared unadjusted samples remain `UNVERIFIED`. Vendor-adjusted samples use candle schema 1.1.0 and `PROVIDER_ADJUSTED`.

The diagnostic report 1.0 records the source SHA-256 over exact file bytes, a normalization-spec fingerprint covering assumptions, registry and calendar, and a normalized fingerprint over sorted unique candidate values. Duplicate keys are excluded in full, including across archive members. Unresolved post-close observations retain their quality flag and are excluded from verified regular-session coverage. In calendar-backed mode, the regular grid is based on effective mapped equities and full minutes in the observed regular session. Unclassified coverage has no expected-minute count.

The paired report 1.0 merges separate ordered candidate streams by stable instrument ID and interval open. It records unmatched keys, exact unadjusted-divided-by-adjusted OHLC factors, within-candle inconsistencies, close-factor changes and share-volume differences. Examples are bounded. Each report preserves the originating price class and marks authoritative publication as unavailable. These are new local evidence contracts. Existing sample-inspection and warehouse contracts retain their formats.

### Phase 1C.5H.1 decision-scoped split and bonus views

`build_adjustment_view` accepts one stable cash-equity instrument per batch. The caller supplies complete, observed `CandleRecord` inputs from an independently verified RAW source, a decision timestamp, and a verified corporate-action inventory covering the interval from the earliest permitted candle date through the decision's IST date. An empty inventory is an explicit coverage claim. A missing inventory, missing listed revision, or unexpected known event withholds the view. Verification attestations carry a source document, checksum, verification time and synthetic provenance. The engine consumes those attestations as inputs to the trust boundary.

- The engine uses the highest causal revision of an action. Its publication must precede or equal observed availability. Both observed availability and local receipt must precede or equal the coverage verification time and the decision cutoff. The publication timestamp and exact revision digest are pinned separately from the ledger. A known correction needs its own proof, including when it moves an action outside the original window. A received revision with unknown or estimated availability can block the view. It cannot supply an adjustment factor.
- A market adjustment applies when the candle's IST date is strictly before the action's ex-date and the ex-date is on or before the decision's IST date. This methodology requires ex-date and effective date to agree. Competing action IDs on a single effective date, stable-ID conflicts, unverified evidence and applicable dividend, rights, merger or demerger actions withhold the view.
- Prices are multiplied by the cumulative exact rational price factor and adjusted share volume by its reciprocal. Output INR prices are rounded once to 0.0001 INR and adjusted volume once to 0.00000001 shares, both half-up. The original frozen candle retains observed integer volume or missing volume. The exact factor and observed volume recover the pre-rounding rational share volume. Nonpositive or out-of-range adjusted prices are withheld.
- `AdjustmentManifest` schema `1.0.0` and methodology `split-bonus-pit-v1` bind the cutoff, source attestations, verified revisions, canonical ordered raw and adjusted candle digests, and row count. The content-addressed JSON manifest verifies its digest on reload and may be checked against a separately pinned expected fingerprint. It carries `SPLIT_BONUS_ADJUSTED_RESEARCH` mode. The output type keeps the raw candle and the derived values separate from canonical execution candle fields.

This additive research contract leaves existing reference rows, earlier manifests and the legacy price-only DataFrame helper readable with their original semantics. A caller adopting the strict API must supply decision-scoped verification and coverage. It cannot infer either from a filename, a previous output, or a vendor-declared unadjusted series.

### Phase 1C.5I.1 independent equity reconciliation

The additive version 1.0 reconciliation spec and report consume the existing local sample contract. The common scope is the intersection of stable instrument IDs and declared IST dates. Minute and daily keys include exact open and close times. The report records the observed source-documented calendar revisions in effect at the audit cutoff, exclusions from the shared grid, missing or unusable intervals on each side, and intervals missing from both sources. Unverified dates have no inferred session grid.

Minute observations can generate daily OHLCV through the existing session aggregation routine. A derived daily observation is comparable only when every eligible minute is usable. Unknown constituent volume stays unknown. Closing auctions and other observations outside the shared active-session grid are reported separately. Joint minute comparisons are present only when both inputs supply minute observations.

Each OHLC field reports absolute and left-relative differences. A price exceeds tolerance only when it exceeds both configured thresholds. Volume is tested against the absolute tolerance in compatible units, and unavailable paired volume is counted separately. Examples include original values and window bounds. Corporate-action diagnostics distinguish event terms, missing or ambiguous evidence and price discontinuities. Matched action notices leave inventory completeness unresolved.

The diagnostic records input content and inspection specification digests and preserves supplied review status separately from structural inspection status. This contract gives no provider, dataset or execution approval. Existing provider comparison reports and warehouse contracts require no migration.

### Phase 5D.6A synthetic execution journal schema 1

`ExecutionJournalSettings` 1.0.0 binds the synthetic scope, the opening cutoff, accounting, sizing, execution and risk policies, fee and settlement evidence, the exchange calendar and instrument reference evidence. A journal opens with matching settings and the current schema. No migration is needed for existing replay artifacts, whose schemas and fingerprints are unchanged.

The journal accepts observed RAW synthetic batches, current-cutoff risk-governed order proposals, explicit authorized halts, entry cleanup, exact notifications for previously recognized synthetic fills, and unresolved submission reports. Market prices used for admission are derived from the journaled observations. Submission retries use stable intent identities, observations use a single UTC cutoff identity, and notification retries use the existing fill ID. Economic event receipts retain order and transition identities, recognized fills, current reservations, cash and position ledger deltas, charges, equity, and the operative loss state. Simulator-generated protective and recovery orders are captured via their order snapshots and lifecycle events. Sequence number, previous digest, event identity, command and receipt are committed together with the head. Conflicting event IDs or accounting evidence fail closed.

Fill confirmations are local receipt acknowledgments and cannot introduce new fills. A committed uncertain-submission report is an unresolved record and an admission halt. The journal exposes no reset, resend, cancel-at-broker or external fill-import path. Accidental corruption, missing events and incompatible inputs are checked on recovery. The local chain supplies no independent authentication or rollback protection against replacement of the entire database.

### Phase 5D.6B broker reconciliation contract 1.0.0

A broker-bound journal pins an account, stream and configured snapshot age and acknowledgment grace. Snapshots bind an ID and monotonic sequence, full account history from the journal opening, one as-of timestamp, observed availability, declared page and unique row counts, and one funds record. Orders retain client and venue IDs, local intent identity, order terms and cumulative filled quantity. Trade notifications retain venue fill ID, an explicit associated local fill ID, economic time, side, quantity and price. Position evidence covers long-only aggregate shares and sell reserves. INR funds separate cash, buy reserves, unsettled cash, available funds and cumulative charges.

Pages and notifications have canonical order. Exact repeated fill notifications are counted without repeating economic effects. Conflicting IDs, wrong account, missing or mismatched pages, stale evidence and inconsistent funds or positions cannot verify the account. A newer incomplete snapshot keeps the exposure gate closed even if an older verified receipt is retried. Timing differences remain separately classified and leave the gate closed. Verified reports and recoveries carry deterministic fingerprints.

Recovery requires a committed usable snapshot report, the retained causal batches spanning the missing execution evidence, and recorded submission identity for each recovered buy. Fill identity and all economic fields, order states, position and cash reserves, available funds and charges must agree after the trial. A snapshot alone cannot import a fill, rebase a reservation or change a position. Older synthetic journal settings and receipts omit the broker fields. Historical warehouse replay formats require no migration.

### Phase 5D.6C warehouse execution journal profile 1.0.0

The warehouse profile uses the shared SQLite event schema with a distinct bound settings domain. Metadata pins the physical warehouse seal and file checksums, logical candle identity, quality and reference records, instrument universe, run and policy fingerprints, source implementation, strategy class and configuration, emergency commands and synthetic broker scope. A different seal cannot resume the same journal even when its logical candles agree.

A decision row binds the observed batch and processed UTC cutoff to stable intent and action evidence, feature emissions, strategy diagnostics, signal digest and the execution receipt. Receipts include ordered lifecycle transitions, fills, working reservations, ledger deltas, charges, equity and loss state. Resume rows bind the supplied broker snapshot and verified reconciliation report to the next execution boundary. The terminal row binds final cleanup and the existing warehouse result and custody fingerprints. A completed journal can be verified again without appended decisions. Historical execution journal and warehouse result formats need no migration.

### Phase 5D.6D execution checkpoint profile 1.0.0

The additive SQLite `execution_checkpoints` table stores the committed sequence, checkpoint schema version, anchor event digest, bound settings digest, explicit typed JSON state and a canonical checksum over those fields. The existing journal header binds local instruments and policies or the warehouse dataset seal, logical identity, reference inputs, strategy implementation and configuration. Identical checkpoint writes at one sequence are idempotent. New economic actions continue to use the existing command and receipt format.

Local state includes order-machine transitions, fill and fee accumulators, reservation and settlement ledgers, owner inventory, valuation and liquidity state, complete equity evidence, protection diagnostics, the loss head and its predecessor, and broker reconciliation evidence. Fixed field codecs preserve Decimal and UTC semantics and reject unsupported layouts. No executable object encoding is used. The warehouse profile includes the economic state and the strategy, intent, signal and feature evidence already emitted at a committed decision. Strategy and feature implementations retain their reconstruction contract.

Older journals without the table use full replay. Recovery verifies the latest checkpoint when present and replays the committed suffix. It rejects broken anchors, invalid checksums, incompatible schemas and contradictory evidence. An older valid checkpoint can precede the journal head. Explicit full-history recovery omits the checkpoint payload and verifies all original event receipts. It retains required broker reconciliation. Existing event and result artifacts need no migration or rewrite.

### Phase 5D.8 recovery verification and identity amendments

New emergency halt event identities bind the UTC cutoff, liquidation flag and canonical owner, instrument and product scope. Scope order does not change an event identity. A same-action retry with conflicting operator or detail evidence is rejected. Original cutoff-only halt records retain their identities and receipts on an exact retry. The SQLite schema and historical replay artifact formats are unchanged.

Broker reconciliation checks monotonic sequence, source observation and account as-of times. A reused snapshot identity must retain its original evidence. Snapshot age derives from the source as-of cutoff. A checkpointed local resume requires fresh reconciliation before new exposure. Broker orders must carry fill quantities compatible with their lifecycle states. An unverified order's fill is an unresolved discrepancy. A generated protective stop can be part of the same recovery trial as its verified parent entry candidate. The trial must regenerate its identity, lifecycle, fills and accounting before commit.

`ExecutionJournal.recover(..., verify_full_chain=True)` re-executes every committed command and compares every saved checkpoint with its reconstructed state. The default validates the latest checkpoint against the original chain, historical accounting evidence and regenerated fee accruals before applying its suffix. `use_checkpoint=False` remains the explicit path to replay the original journal when a checkpoint is damaged. Broker reconciliation still applies on that path. Older valid local checkpoints retain their payload layout and reconstruct the broker chronology from journaled snapshots. Unsafe historical evidence fails closed. Warehouse journals remain pinned to their recorded implementation, which now includes the defining strategy module.

### Phase 6A.1 synthetic operational health profile 1.0.0

`HealthInspection` binds one synthetic operating scope, an explicit evaluation cutoff, a versioned policy, exchange calendar revisions and up to 4,096 observations. Timestamps are timezone-aware UTC. Every observation records its source, receipt time and explicit verification flag. Feed, broker connectivity, heartbeat and persistence probes carry source event time and an observed status. Heartbeats require a progress sequence. The reconciliation and risk observations embed the existing `ReconciliationReport` and `LossState` contracts.

Default maximum ages are 120 seconds for feed freshness and reconciliation, 60 seconds for connectivity, persistence and risk, and 30 seconds for heartbeat. These are synthetic policy defaults. Exact age limits are inclusive. Reconciliation ages from the snapshot as-of time and other checks from their actual source event time. A new receipt time does not refresh an old event. Sequence and identity conflicts, impossible clocks, and supplied evidence from beyond the cutoff fail closed. Missing or unverified connectivity evaluates to unknown. A verified critical condition, including an emergency halt, remains critical when it ages.

Calendar decisions use observed exchange revisions available at the cutoff. The inspector applies regular and special continuous trading segments as half-open intervals and expects fresh feed evidence from the current segment. Verified closures and segment breaks waive only the feed expectation. Missing or conflicting calendar evidence cannot waive checks. Broker connectivity, execution heartbeat, persistence, reconciliation and risk checks keep their ordinary freshness requirements during closures.

The result includes per-check state, machine-readable reason codes, traceable source and receipt times for selected evidence, policy and calendar fingerprints, and a deterministic evaluation fingerprint. Overall precedence is critical, unknown, degraded, then healthy. A nonhealthy result or a session other than open recommends blocking new exposure. A healthy result grants no execution authority. Protective exits always require independent authorization. This is an additive JSON contract with no changes to existing CLI output or replay artifacts. `health-inspect --evidence PATH` returns exit code 0 after a successful evaluation regardless of the health state. Unreadable, invalid or oversized input returns exit code 2. Automation should read the exposure recommendation from the report.

| Reason codes | Inspection action |
| --- | --- |
| `missing_evidence`, `unverified_evidence`, `stale_evidence` | Check the named source and obtain a newly verified observation. Inspect the source event time and, for a frozen heartbeat, its progress sequence. |
| `future_evidence`, `contradictory_evidence` | Check source and receipt clocks, sequence reuse, evidence identities and conflicting revisions. |
| `calendar_unverified`, `awaiting_session_data`, `market_closed` | Verify the exchange schedule or wait for eligible evidence from the current continuous segment. |
| `probe_impaired`, `probe_failed` | Inspect the named synthetic subsystem and confirm its recovery with new evidence. |
| `reconciliation_pending`, `reconciliation_unresolved` | Review the reconciliation report and obtain a verified snapshot. |
| `risk_warning`, `risk_exposure_halt`, `risk_emergency_halt` | Review the independent loss state and follow its existing operator authority and reset rules. |

### Phase 6A.2 synthetic alert store profile 1.0.0

One SQLite file represents one synthetic operating scope. A stable incident ID binds the check and the opening evaluation cutoff. A recurrence after resolution opens a new episode. Active severity is sticky at its highest level and escalation immediately queues a new notification. Duplicate evaluations at the same cutoff are idempotent. Conflicting evaluations at the same cutoff and older operations are rejected. The store uses the Phase 6A.1 report to identify health faults, loss warnings and halts, and reconciliation discrepancies. It retains the latest fault fingerprint and lifecycle events for opening, changes, escalation, reminders, acknowledgment and resolution.

Notification defaults are 300 seconds for warnings, 60 seconds for critical incidents and 30 seconds for retries. An undelivered notification owns retries until it succeeds, is superseded by escalation, or is retired on resolution. Reminders use the severity cooldown after the last queued or successful notification. Escalation clears the acknowledgment of the lower severity. Acknowledgment alone leaves the incident active. A verified resolution requires a fresh healthy observation for the same check with a source time later than the last fault cutoff. For calendar incidents, a later evaluation with verified calendar coverage is sufficient. A scheduled feed waiver is not verified feed recovery. New health reports do not implicitly resolve active incidents.

Delivery envelopes contain only the synthetic scope, incident and notification identities, check, severity, reason, timestamps, and evidence digests. Delivery attempt records use generic outcomes and retain no sink exception body. The database retains historical events after resolution. Local retry semantics permit a repeated delivery with the same ID after an uncertain outcome. Automatic retention, external delivery and distributed ownership are outside this profile. Existing health fixtures require no migration.

### Phase 6A.3 synthetic warehouse readiness profile 1.0.0

`WarehouseOperational` carries a versioned health policy, an ordered synthetic execution-heartbeat tape and ordered independent broker snapshots. Tapes are ordered by observed receipt time. Their canonical binding excludes the local alert destination. The warehouse execution journal binds that identity when the mode is enabled. Changing the tape, policy or mode makes the journal incompatible. Operational decision receipts add `operational.matching` and `operational.admission` reports using the existing health contract. The historical result format remains readable and the existing non-operational journal receipt shape is preserved.

The alert projection stores the last projected sequence, the two sanitized cutoff reports and an execution-fault flag. A committed replay can repopulate a missing projection by reading the original journal. `quantedge operational-status --store PATH` inspects this historical projection and current incident lifecycle. It neither probes a broker nor asserts that the last cutoff remains fresh. An unavailable secondary store can leave it behind the primary journal. Alert acknowledgment does not participate in entry readiness or risk reset. Clearing an execution-fault flag on a newly projected committed decision leaves incident history intact.

The new settings and receipt fields are opt-in, with no rewrite of older journal or replay artifacts. The durable warehouse runner continues to require the implementation identity with which a particular journal was created.

### Phase 6A.3B alert projection cursor version 2

`last_projected_journal_sequence` denotes the highest contiguous verified journal sequence projected in this store. Decision incidents, lifecycle events, outbox mutations, reports and the cursor commit in one SQLite transaction. A repeated sequence in the verified prefix is a no-op. A later sequence with a missing predecessor is rejected. Verified resume and completion records advance the cursor without replacing the latest health reports. A journal-bound alert store receives projected health only through the execution journal. Verified operator resolution records a lifecycle action without advancing the projection. No primary journal schema or replay artifact format changed.

Prior alert stores can contain a high watermark from the gap-prone projector. Status reports `projection_rebuild_required` for those stores, with no verified progress or latest health reports. Keep their incident and delivery history for inspection. Rebuild into a fresh alert store from the verified primary journal using a compatible execution replay. Existing source identity checks still apply. The remediated projector does not automatically rewrite incident IDs or recycle a potentially gapped cursor.

### Phase 8A.1 local read-only API 1.0.0

All successful `GET /api/v1` responses carry `schema_version=1.0.0`, `scope=synthetic_research`, `observed_at_utc` and a provenance label. `system/status` reports the package version, environment and research-mode gates from validated settings through an explicit allowlist.

`monitoring/status` identifies the SQLite alert projection, its last trusted contiguous sequence when present, the latest admission cutoff, age in seconds, the health state, reason codes and the evidence digest. A decision is `fresh` at an age from zero through 120 seconds. Older decisions are `stale`, negative age is `future_dated`, absence of a decision is `unavailable`, and a legacy cursor is `rebuild_required`. Stale, future, absent or legacy evidence and a pending execution fault recommend blocking new exposure. The report is advisory. `projection_lag_events` is null with `projection_lag_status=primary_head_unverified` because the reader cannot confirm the current primary journal head.

`monitoring/alerts/active` sorts unresolved incidents by check. `monitoring/alerts/history` sorts lifecycle events by descending sequence. Both return allowlisted monitoring records, default to 50 items and accept `limit` from 1 to 100 and `offset` from 0 to 10,000. `next_offset` is null at the end of the accessible range. Each page reflects its own read, so concurrent projection updates can shift subsequent offsets.

Errors return a fixed `error` code. Missing, unavailable and invalid stores respectively yield `alert_store_missing`, `alert_store_unavailable` and `alert_store_invalid` with HTTP 503. Invalid requests return HTTP 422 and untrusted access returns HTTP 403. The API never includes paths, settings, user input or raw provider payloads in these errors. This contract adds a new presentation layer with no SQLite migration. Supported legacy alert history can still be inspected even when projected readiness requires a rebuild.


### Phase 8A.2 historical inspection API 1.0.0

The new GET routes return `schema_version`, a UTC `observed_at_utc`, a provenance label and typed `data`. Phase 8A.1 envelopes remain as documented above. Paths in this table are relative to `/api/v1`.

| Route | Evidence |
| --- | --- |
| `/warehouse/datasets` | Dataset versions, lifecycle, identity and recorded scope |
| `/warehouse/datasets/{id}/{version}` and `/governance` under that version | Dataset identity, checked snapshot integrity, reference binding and catalog governance flags |
| `/warehouse/datasets/{id}/{version}/manifests` and `/quarantine` | File digests and publication or quarantine counts without paths |
| `/warehouse/datasets/{id}/{version}/candles` | One `instrument_id` and `timeframe` over inclusive close-time bounds `start` and `end` |
| `/quality/datasets/{id}/{version}/reports` | Revision identities and expected digests |
| `/quality/datasets/{id}/{version}/reports/{revision}` | Checksum-verified reconciliation metrics for the selected revision |
| `/quality/datasets/{id}/{version}/reports/{revision}/missing-intervals`, `/invalid-records` and `/readiness` | Missing-interval categories, invalid-record counts, and per-purpose readiness and reason codes |
| `/reference/calendar` | Calendar evidence by date over inclusive `start` and `end`, with optional timezone-aware `as_of` |
| `/reference/corporate-actions` | Revision evidence for an `instrument_id` with ex-date bounds `start` and `end` |
| `/reference/constituent-coverage` | Date gaps and recorded coverage windows for an `index_id` over `start` and `end`, with optional `as_of` |
| `/reference/status` | Verification of an optional `snapshot_id` against the current reference repository |
| `/ingestion/plans`, `/ingestion/plans/{plan_id}`, and `/ingestion/plans/{plan_id}/jobs` | Existing plan and job counts and statuses, with optional job `status` filtering |
| `/ingestion/jobs/{job_id}` and `/ingestion/jobs/{job_id}/attempts` | Progress and sanitized attempt history with closed failure categories |

Pages provide `limit`, `offset`, `next_offset` and `items`. Metadata pages default to 50 records and cap at 100. Candle pages default to 500 and cap at 2,000. The maximum offset is 10,000. Candle ranges are limited to 366 days and reference date ranges to 366 inclusive dates. Candles require a sealed snapshot and verify selected Parquet checksums. Inspection scans at most 64 files or 256 MB of Parquet per query, with a 256 MB DuckDB memory setting per connection. Candle OHLC and corporate-action cash amounts are decimal strings. Candle volume stays an integer or null.

`synthetic` identifies synthetic fixture evidence. `diagnostic` includes unverified provenance and catalog-only inspection. `authoritative` identifies warehouse or reference evidence that satisfied its applicable identity, integrity, reference and governance checks. It confers no execution permission. Catalog flags and stored completeness are reported independently from current verification. Missing, out-of-date or incompatible readiness evidence stays `unverified`. Verified readiness requires an intact current warehouse snapshot, verified bound reference evidence, a matching persisted report and a passed existing purpose policy. Corporate action responses expose archival revisions with their availability clocks. Calendar and constituent responses apply evidence cutoffs. Quality revision indexes expose expected checksums; loading a revision verifies the report contents.

Invalid inputs and exceeded candle query budgets return HTTP 422. Missing resource identities return HTTP 404. Missing, corrupt, incompatible and unavailable sources return sanitized HTTP 503 errors. A missing quality index lists no revisions; it cannot establish readiness. There is no database migration. The added internal candle offset defaults to zero for existing callers.

### Phase 8A.3 research and model inspection API 1.0.0

All new GET routes return `ResearchResponse[T]` (`schema_version="1.0.0"`, `observed_at_utc`, `provenance`, `scope`, `execution_allowed=false`, `data`). Paths below are relative to `/api/v1`.

| Route | Evidence |
| --- | --- |
| `/backtests`, `/backtests/{run_id}` | Persisted run listing, strategy/config digests, dataset/reference/quality provenance, fingerprints and integrity status |
| `/backtests/{run_id}/equity` | Streamed, checksum-verified equity snapshots with exact `Decimal` running peak, `drawdown_inr`, `drawdown_fraction` and explicit `unavailable` status for incomplete valuations (`limit <= 2000`) |
| `/backtests/{run_id}/trades`, `/backtests/{run_id}/diagnostics` | Paginated fills, order counts, INR cost breakdown, execution realism and bounded protective-order diagnostics |
| `/analytics/reports`, `/analytics/reports/{report_id}`, `/analytics/reports/{report_id}/benchmark` | Checksum-verified performance reports preserving `{status, value, reason}` for undefined/insufficient/unreliable metrics, benchmark comparisons, warnings and provenance |
| `/research/experiments`, `/{experiment_id}`, `/{experiment_id}/trials`, `/{experiment_id}/pareto` | Optimization metadata, trial summaries and deterministic Pareto fronts over verified persisted reports (explicitly listing excluded trials) |
| `/research/walk-forwards`, `/{walk_id}/folds`, `/{walk_id}/stability` | Walk-forward windows, frozen selections, parameter frequencies and persisted per-fold validation metrics |
| `/models`, `/models/{model_id}`, `/models/{model_id}/verification` | Synthetic model metadata, lifecycle history, validation/test metrics, feature schema, holdout-withheld provenance and non-executing checksum verification (`artifact_deserialized=false`, `execution_tested=false`) |

Metadata pages default to 50 items and cap at 100 (`offset <= 10,000`). Equity pages default to 500 and cap at 2,000 (`offset <= 1,000,000`), returning explicit `has_more`, `truncated`, `file_sha256_verified`, `content_digest_verified`, and `integrity_check` (`full_file_and_content_sha256` when the single page covers all rows, otherwise `file_sha256_only`). `BacktestRunListItem` permits `integrity_status: "corrupt"` with optional metadata fields so a single corrupt artifact does not break `/backtests` pagination; detail/series routes continue failing closed (`HTTP 503`). `/research/experiments/{id}/pareto` caps trials at `500` and `/research/walk-forwards/{id}/stability` caps folds at `200`, failing closed (`HTTP 422`) rather than returning partial computations. Heavy endpoints share a non-blocking concurrency limiter (`HTTP 503 server_busy`). `/research/walk-forwards/{id}/folds` derives envelope `scope` (`synthetic` vs `diagnostic`) from the persisted walk-forward record. All monetary and ratio `Decimal` fields serialize as strings. Missing resource IDs return HTTP 404, invalid IDs/pagination return HTTP 422, and missing, unconfigured, corrupt or incompatible sources return sanitized HTTP 503 errors without leaking filesystem paths or raw payloads.
