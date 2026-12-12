"""Portfolio proposal contracts (`OrderIntent`, `OrderIntentLeg`) decoupled from execution.

Phase 2A establishes the typed immutable `OrderIntent` boundary contract separating
pure analytical `TradingSignal` outputs from future Phase 2B portfolio sizing,
accounting, and `risk` evaluation. Capital accounting, fills, and PnL calculations
remain deferred to Phase 2B.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.core import ExecutionMode, QuantEdgeError

INR_CURRENCY = "INR"
INR_PAISE_QUANTUM = Decimal("0.01")
EQUITY_HISTORY_SCHEMA_VERSION = "1.0.0"


def round_inr(value: Decimal, quantum: Decimal = INR_PAISE_QUANTUM) -> Decimal:
    """Round finite `Decimal` currency amount cleanly using `ROUND_HALF_UP`."""
    if not value.is_finite():
        raise ValueError(f"Currency amount must be finite, got {value!r}.")
    if not quantum.is_finite() or quantum <= Decimal("0"):
        raise ValueError(f"Rounding quantum must be finite and > 0, got {quantum!r}.")
    return value.quantize(quantum, rounding=ROUND_HALF_UP)


class PortfolioError(QuantEdgeError):
    """Base error raised by portfolio contract validation."""


class PortfolioValidationError(PortfolioError):
    """Raised when portfolio configuration, currency, or policy constraints fail."""


class InsufficientCashError(PortfolioError):
    """Raised when a fill or buy reservation exceeds eligible cash without overdraft."""


class InsufficientInventoryError(PortfolioError):
    """Raised when a sell fill or exit reservation exceeds available long holdings."""


class UnsupportedCorporateActionError(PortfolioError):
    """Raised when held positions cross unsupported or unverified corporate actions."""


class FeeScheduleError(PortfolioError):
    """Raised when fee schedule selection, effective date, or verification fails."""


class SettlementVerificationStatus(StrEnum):
    """Verification status for historical settlement cycles and sale-proceeds rules."""

    SYNTHETIC_TEST = "SYNTHETIC_TEST"
    VERIFIED = "VERIFIED"
    UNVERIFIED = "UNVERIFIED"


class PortfolioReconciliationError(PortfolioError):
    """Raised when cash, position, or equity invariants fail reconciliation."""


class ProductType(StrEnum):
    """Explicit holding-intent and fee-treatment product classification for NSE cash equity."""

    INTRADAY = "INTRADAY"
    DELIVERY = "DELIVERY"


class HoldingIntent(StrEnum):
    """Explicit strategy holding horizon (distinct from statutory same-day settlement)."""

    INTRADAY_SQUARE_OFF = "INTRADAY_SQUARE_OFF"
    POSITIONAL_DELIVERY = "POSITIONAL_DELIVERY"


class SaleProceedsAvailabilityMode(StrEnum):
    """Research policy governing reuse of unsettled cash-equity delivery sale proceeds."""

    T_PLUS_1_RESTRICTED = "T_PLUS_1_RESTRICTED"
    PARTIAL_IMMEDIATE_80PCT = "PARTIAL_IMMEDIATE_80PCT"
    IMMEDIATE_RESEARCH_ASSUMPTION = "IMMEDIATE_RESEARCH_ASSUMPTION"


class CashOverrunFillPolicy(StrEnum):
    """Conservative handling when adverse fill/fee slippage exceeds buy cash capacity."""

    REJECT_FILL = "REJECT_FILL"
    REDUCE_QUANTITY_TO_AVAILABLE = "REDUCE_QUANTITY_TO_AVAILABLE"


class IntradayEodPolicy(StrEnum):
    """Policy for handling open `INTRADAY` positions approaching session close."""

    REJECT_OVERNIGHT_CARRY = "REJECT_OVERNIGHT_CARRY"
    CONVERT_TO_DELIVERY_AND_RECONCILE = "CONVERT_TO_DELIVERY_AND_RECONCILE"
    FORCE_LIQUIDATE_AT_ELIGIBLE_BAR = "FORCE_LIQUIDATE_AT_ELIGIBLE_BAR"


class StaleValuationPolicy(StrEnum):
    """Explicit handling of missing or stale prices during causal mark-to-market."""

    CARRY_LAST_ELIGIBLE_AND_FLAG = "CARRY_LAST_ELIGIBLE_AND_FLAG"
    REQUIRE_FRESH_WITHIN_WINDOW_OR_FAIL = "REQUIRE_FRESH_WITHIN_WINDOW_OR_FAIL"


class SizingMethod(StrEnum):
    """Supported synthetic/research position sizing methods."""

    FIXED_QUANTITY = "FIXED_QUANTITY"
    FIXED_NOTIONAL = "FIXED_NOTIONAL"
    CASH_CONSTRAINED = "CASH_CONSTRAINED"
    STOP_DISTANCE_RISK = "STOP_DISTANCE_RISK"


class OrderSide(StrEnum):
    """Order directional side."""

    BUY = "BUY"
    SELL = "SELL"


class OrderType(StrEnum):
    """Supported execution order types."""

    MARKET = "MARKET"
    LIMIT = "LIMIT"
    STOP_MARKET = "STOP_MARKET"
    STOP_LIMIT = "STOP_LIMIT"


class TimeInForce(StrEnum):
    """Order validity lifetime."""

    DAY = "DAY"
    IOC = "IOC"
    GTC = "GTC"


class ExecutionAtomicity(StrEnum):
    """Multi-leg execution atomicity expectation (equity single-leg uses `INDEPENDENT`)."""

    INDEPENDENT = "INDEPENDENT"
    SEQUENTIAL_HEDGED_FIRST = "SEQUENTIAL_HEDGED_FIRST"
    ATOMIC_OR_UNWIND = "ATOMIC_OR_UNWIND"


def _require_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC.")
    return value.astimezone(UTC)


class OrderIntentLeg(BaseModel):
    """Single instrument leg inside an `OrderIntent` submitted to independent `risk`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    side: OrderSide
    quantity: int = Field(ge=1)
    order_type: OrderType = Field(default=OrderType.MARKET)
    limit_price: Decimal | None = Field(default=None)
    stop_price: Decimal | None = Field(default=None)
    time_in_force: TimeInForce = Field(default=TimeInForce.DAY)

    @field_validator("instrument_id")
    @classmethod
    def _strip_id(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("OrderIntentLeg.instrument_id must not be blank.")
        return stripped

    @field_validator("limit_price", "stop_price")
    @classmethod
    def _validate_limit(cls, value: Decimal | None) -> Decimal | None:
        if value is not None and (not value.is_finite() or value <= Decimal("0")):
            raise ValueError("Order prices (limit_price/stop_price) must be finite and > 0.")
        return value

    @model_validator(mode="after")
    def _validate_order_type_price(self) -> OrderIntentLeg:
        if self.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and self.limit_price is None:
            raise ValueError(f"{self.order_type.value} order leg requires limit_price.")
        if (
            self.order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT)
            and self.stop_price is None
        ):
            raise ValueError(f"{self.order_type.value} order leg requires stop_price.")
        if self.order_type == OrderType.MARKET and (
            self.limit_price is not None or self.stop_price is not None
        ):
            raise ValueError("MARKET order leg must not specify limit_price or stop_price.")
        return self


class OrderIntent(BaseModel):
    """Typed portfolio proposal awaiting independent `risk` gating prior to any execution."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    intent_id: str = Field(min_length=8)
    idempotency_key: str = Field(min_length=8)
    signal_id: str = Field(min_length=8)
    strategy_id: str = Field(min_length=1)
    execution_mode: ExecutionMode
    event_time_utc: datetime
    processing_time_utc: datetime
    earliest_executable_time_utc: datetime
    execution_atomicity: ExecutionAtomicity = Field(default=ExecutionAtomicity.INDEPENDENT)
    product_type: ProductType | None = Field(default=None)
    legs: tuple[OrderIntentLeg, ...] = Field(min_length=1)
    estimated_notional: Decimal = Field(ge=Decimal("0"))
    estimated_margin_required: Decimal = Field(ge=Decimal("0"))
    max_slippage_bps: Decimal = Field(default=Decimal("10.0"), ge=Decimal("0"))

    @field_validator("execution_mode")
    @classmethod
    def _disallow_research_mode(cls, value: ExecutionMode) -> ExecutionMode:
        if value == ExecutionMode.RESEARCH:
            raise ValueError("OrderIntent.execution_mode cannot be 'research'.")
        return value

    @field_validator("event_time_utc", "processing_time_utc", "earliest_executable_time_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime, info: Any) -> datetime:
        return _require_utc(value, str(info.field_name))

    @field_validator("estimated_notional", "estimated_margin_required", "max_slippage_bps")
    @classmethod
    def _ensure_finite_decimal(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("OrderIntent financial Decimal values must be finite.")
        return value

    @model_validator(mode="after")
    def _validate_temporal(self) -> OrderIntent:
        if self.processing_time_utc < self.event_time_utc:
            raise ValueError("processing_time_utc cannot precede triggering event_time_utc.")
        if self.earliest_executable_time_utc < self.processing_time_utc:
            raise ValueError(
                "earliest_executable_time_utc cannot precede decision/processing_time_utc "
                "(e.g. a bar available at 09:16:00.250 cannot fill at 09:16:00.000)."
            )
        if self.earliest_executable_time_utc < self.event_time_utc:
            raise ValueError(
                "earliest_executable_time_utc cannot precede triggering event_time_utc."
            )
        return self


class PortfolioEquitySnapshot(BaseModel):
    """Immutable point-in-time INR portfolio equity and P&L valuation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    portfolio_id: str = Field(min_length=1)
    currency: str = Field(default=INR_CURRENCY)
    snapshot_time_utc: datetime
    cash_balance: Decimal = Field(ge=Decimal("0"))
    reserved_cash: Decimal = Field(ge=Decimal("0"))
    unsettled_cash: Decimal = Field(ge=Decimal("0"))
    available_cash: Decimal = Field(ge=Decimal("0"))
    positions_market_value: Decimal | None
    total_equity: Decimal | None
    gross_realized_pnl: Decimal
    net_realized_pnl: Decimal
    gross_unrealized_pnl: Decimal | None
    net_unrealized_pnl: Decimal | None
    cumulative_transaction_costs: Decimal = Field(ge=Decimal("0"))
    gross_exposure: Decimal | None
    exposure_pct: Decimal | None
    open_positions_count: int = Field(ge=0)
    stale_instrument_ids: tuple[str, ...] = Field(default=())
    unvalued_instrument_ids: tuple[str, ...] = Field(default=())
    valuation_complete: bool
    unrealized_convention_note: str = Field(
        default=(
            "Gross unrealized = MTM - remaining_acquisition_cost; "
            "Net unrealized = MTM - remaining_acquisition_cost - remaining_acquisition_fees "
            "(future exit fees not accrued until exit)."
        )
    )

    @field_validator("snapshot_time_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        return _require_utc(value, "snapshot_time_utc")


class EquityHistoryRef(BaseModel):
    """Metadata referencing a complete, checksum-verified streamed Parquet equity history."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default=EQUITY_HISTORY_SCHEMA_VERSION, min_length=1)
    relative_path: str | None = Field(default=None)
    sha256_checksum: str = Field(min_length=64, max_length=64)
    content_sha256: str = Field(min_length=64, max_length=64)
    row_count: int = Field(ge=0)
    first_snapshot_utc: datetime | None = Field(default=None)
    last_snapshot_utc: datetime | None = Field(default=None)
    is_complete_history: bool = Field(default=True)

    @field_validator("first_snapshot_utc", "last_snapshot_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None, info: Any) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value, str(info.field_name))
