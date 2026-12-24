"""Authoritative Phase 2C portfolio accountant, atomic fills, sizing, and MTM valuation."""

from __future__ import annotations

import hashlib
import json
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, date, datetime
from decimal import ROUND_FLOOR, ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, cast

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.core import ExecutionMode
from quantedge.market_data import IST, Instrument, InstrumentRegistry, InstrumentType
from quantedge.portfolio.cash_ledger import (
    CashLedger,
    CashLedgerEntry,
    SettlementCalendar,
    SettlementPolicy,
)
from quantedge.portfolio.contracts import (
    INR_CURRENCY,
    CashOverrunFillPolicy,
    EquityHistoryRef,
    HoldingIntent,
    InsufficientCashError,
    InsufficientInventoryError,
    IntradayEodPolicy,
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    PortfolioEquitySnapshot,
    PortfolioReconciliationError,
    PortfolioValidationError,
    ProductType,
    SizingMethod,
    StaleValuationPolicy,
    TimeInForce,
    round_inr,
)
from quantedge.portfolio.equity_history import (
    EquityHistoryStreamWriter,
    canonical_equity_snapshot_bytes,
)
from quantedge.portfolio.fees import TransactionCostBreakdown, TransactionCostEngine
from quantedge.portfolio.position_ledger import (
    AcquisitionLot,
    PositionActionType,
    PositionLedger,
    PositionLedgerEntry,
    PositionState,
)


def _require_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC.")
    return value.astimezone(UTC)


class AccountingPolicy(BaseModel):
    """Immutable validated policy governing INR cash, positions, settlement, and MTM."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    portfolio_id: str = Field(default="qe_portfolio_01", min_length=1)
    currency: str = Field(default=INR_CURRENCY)
    owner_selective_lots: bool = Field(default=False, exclude_if=lambda value: not value)
    owner_selective_products: bool = Field(default=False, exclude_if=lambda value: not value)
    initial_capital: Decimal = Field(default=Decimal("1000000.00"), gt=Decimal("0"))
    default_product_type: ProductType = Field(default=ProductType.DELIVERY)
    holding_intent: HoldingIntent = Field(default=HoldingIntent.POSITIONAL_DELIVERY)
    overrun_fill_policy: CashOverrunFillPolicy = Field(default=CashOverrunFillPolicy.REJECT_FILL)
    intraday_eod_policy: IntradayEodPolicy = Field(default=IntradayEodPolicy.REJECT_OVERNIGHT_CARRY)
    stale_valuation_policy: StaleValuationPolicy = Field(
        default=StaleValuationPolicy.CARRY_LAST_ELIGIBLE_AND_FLAG
    )
    max_stale_valuation_seconds: int = Field(default=86_400, ge=1, le=2_592_000)
    require_raw_prices_for_authoritative: bool = Field(default=True)
    require_verified_fee_schedule_for_authoritative: bool = Field(default=True)
    slippage_reserve_bps: Decimal = Field(default=Decimal("25"), ge=Decimal("0"), le=Decimal("500"))
    settlement_policy: SettlementPolicy = Field(default_factory=SettlementPolicy)
    intraday_square_off_lead_minutes: int = Field(default=5, ge=1, le=60)
    max_retained_equity_snapshots: int | None = Field(default=10_000, ge=1)

    @field_validator("currency")
    @classmethod
    def _inr_only(cls, value: str) -> str:
        norm = value.strip().upper()
        if norm != INR_CURRENCY:
            raise ValueError(f"Only INR currency is supported initially, got {value!r}.")
        return norm

    @field_validator("initial_capital", "slippage_reserve_bps")
    @classmethod
    def _finite_dec(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("AccountingPolicy Decimal fields must be finite.")
        return value

    @model_validator(mode="after")
    def _validate_product_consistency(self) -> AccountingPolicy:
        if self.owner_selective_products and (
            not self.owner_selective_lots
            or self.intraday_eod_policy != IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR
        ):
            raise ValueError("Mixed products require owner-selective lots and explicit square-off.")
        if (
            self.default_product_type == ProductType.INTRADAY
            and self.holding_intent == HoldingIntent.POSITIONAL_DELIVERY
        ):
            raise ValueError(
                "INTRADAY product_type cannot pair with POSITIONAL_DELIVERY holding_intent."
            )
        if self.intraday_eod_policy == IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE:
            raise ValueError(
                "IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE is unsupported: automatic "
                "overnight MIS->CNC product conversion and retroactive multi-fill fee-delta "
                "reconciliation cannot be validated without broker clearing conversion rules."
            )
        return self

    def policy_digest(self) -> str:
        """Compute deterministic SHA-256 digest of accounting & settlement policy."""
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class PositionSizingPolicy(BaseModel):
    """Configurable non-production sizing & basic synthetic admission constraints."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    method: SizingMethod = Field(default=SizingMethod.FIXED_QUANTITY)
    fixed_quantity: int = Field(default=10, ge=1)
    fixed_notional_inr: Decimal = Field(default=Decimal("25000.00"), gt=Decimal("0"))
    stop_risk_amount_inr: Decimal = Field(default=Decimal("2500.00"), gt=Decimal("0"))
    stop_distance_pct: Decimal = Field(default=Decimal("0.02"), gt=Decimal("0"), le=Decimal("0.50"))
    max_single_position_pct: Decimal | None = Field(
        default=Decimal("0.25"), gt=Decimal("0"), le=Decimal("1.0")
    )
    max_gross_exposure_pct: Decimal | None = Field(
        default=Decimal("0.95"), gt=Decimal("0"), le=Decimal("1.0")
    )
    synthetic_limits_note: str = Field(
        default=(
            "Synthetic Phase 2C sizing parameters only; production capital limits remain "
            "[OWNER_APPROVAL_REQUIRED] pending Phase 5 risk management."
        )
    )

    def policy_digest(self) -> str:
        """Compute deterministic SHA-256 digest of sizing policy."""
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class MarketValuationQuote(BaseModel):
    """Latest eligible mark-to-market price input (never uses future timestamps)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str = Field(min_length=1)
    price: Decimal = Field(gt=Decimal("0"))
    observed_at_utc: datetime

    @field_validator("observed_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        return _require_utc(value, "observed_at_utc")


type EntryRiskState = tuple[
    Decimal,
    Decimal,
    Decimal,
    tuple[tuple[str, MarketValuationQuote], ...],
    tuple[PositionState, ...],
]


class AccountingDiagnostics(BaseModel):
    """Audit counters summarizing Phase 2C cash, fees, valuation, and reconciliations."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    orders_admitted: int = Field(ge=0)
    orders_rejected_admission: int = Field(ge=0)
    fills_applied: int = Field(ge=0)
    fills_rejected_duplicate: int = Field(ge=0)
    fills_rejected_insufficient_cash: int = Field(ge=0)
    fills_quantity_reduced_for_cash: int = Field(ge=0)
    fills_rejected_inventory: int = Field(ge=0)
    cash_overrun_events: int = Field(ge=0)
    stale_valuation_events: int = Field(ge=0)
    unvalued_position_events: int = Field(ge=0)
    intraday_eod_conversions: int = Field(ge=0)
    intraday_eod_rejections: int = Field(ge=0)
    unsettled_cash_blocks: int = Field(ge=0)
    reconciliation_checks_passed: int = Field(ge=0)
    equity_snapshots_emitted: int = Field(ge=0)
    accounting_disclaimer: str = Field(
        default=(
            "Research long-only cash accounting abstraction; does not represent broker-real-time "
            "margin, EPI, pledge/re-pledge, or exchange clearing settlement."
        )
    )


class AtomicFillOutcome(BaseModel):
    """Immutable result of atomic fill validation and application."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    accepted: bool
    adjusted_quantity: int = Field(ge=0)
    rejection_reason: str | None = Field(default=None)
    cost_breakdown: TransactionCostBreakdown | None = Field(default=None)
    cash_entries: tuple[CashLedgerEntry, ...] = Field(default=())
    position_entry: PositionLedgerEntry | None = Field(default=None)


class OwnerPositionAccounting(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str
    strategy_id: str
    product_type: ProductType
    quantity: int
    reserved_sell_quantity: int
    remaining_cost: Decimal
    remaining_acquisition_fees: Decimal
    gross_realized_pnl: Decimal
    net_realized_pnl: Decimal
    gross_unrealized_pnl: Decimal | None
    net_unrealized_pnl: Decimal | None
    cumulative_fees: Decimal
    lots: tuple[AcquisitionLot, ...]


class AccountingReport(BaseModel):
    """Immutable Phase 2C summary persisted with run metadata & fingerprints."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    portfolio_id: str = Field(min_length=1)
    currency: str = Field(default=INR_CURRENCY)
    initial_capital: Decimal
    final_cash_balance: Decimal
    final_reserved_cash: Decimal
    final_unsettled_cash: Decimal
    final_available_cash: Decimal
    final_equity_snapshot: PortfolioEquitySnapshot
    final_positions: tuple[PositionState, ...]
    owner_positions: tuple[OwnerPositionAccounting, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )
    cash_ledger_entries_count: int = Field(ge=0)
    position_ledger_entries_count: int = Field(ge=0)
    cost_breakdowns_count: int = Field(ge=0)
    cumulative_brokerage: Decimal = Field(ge=Decimal("0"))
    cumulative_stt: Decimal = Field(ge=Decimal("0"))
    cumulative_exchange_charges: Decimal = Field(ge=Decimal("0"))
    cumulative_sebi_charges: Decimal = Field(ge=Decimal("0"))
    cumulative_gst: Decimal = Field(ge=Decimal("0"))
    cumulative_stamp_duty: Decimal = Field(ge=Decimal("0"))
    cumulative_dp_charges: Decimal = Field(ge=Decimal("0"))
    cumulative_additional_charges: Decimal = Field(ge=Decimal("0"))
    cumulative_transaction_costs: Decimal = Field(ge=Decimal("0"))
    cumulative_slippage_attribution: Decimal = Field(ge=Decimal("0"))
    cash_ledger_sha256: str = Field(min_length=64, max_length=64)
    position_ledger_sha256: str = Field(min_length=64, max_length=64)
    costs_sha256: str = Field(min_length=64, max_length=64)
    equity_history_sha256: str = Field(min_length=64, max_length=64)
    equity_history_total_count: int = Field(ge=0)
    equity_preview_retained_count: int = Field(ge=0)
    equity_preview_truncated: bool
    equity_history_complete_persisted: bool = Field(default=False)
    equity_history_ref: EquityHistoryRef | None = Field(default=None)
    diagnostics: AccountingDiagnostics


class PortfolioAccountant:
    """Authoritative cash, position, fee, valuation, and sizing coordinator (INR cash equity)."""

    def __init__(
        self,
        *,
        policy: AccountingPolicy,
        cost_engine: TransactionCostEngine,
        sizing_policy: PositionSizingPolicy | None = None,
        opened_at_utc: datetime,
        settlement_calendar: SettlementCalendar | None = None,
        require_verified_settlement_calendar: bool = False,
        equity_history_chunk_size: int = 4_096,
    ) -> None:
        self._policy = policy
        self._cost_engine = cost_engine
        self._sizing_policy = sizing_policy or PositionSizingPolicy()
        self._settlement_calendar = settlement_calendar
        self._require_verified_settlement_calendar = require_verified_settlement_calendar
        self._cash = CashLedger(
            initial_capital=policy.initial_capital,
            opened_at_utc=opened_at_utc,
            settlement_policy=policy.settlement_policy,
            currency=policy.currency,
        )
        self._positions = PositionLedger(
            default_product_type=policy.default_product_type,
            owner_selective=policy.owner_selective_lots,
            owner_selective_products=policy.owner_selective_products,
        )
        self._latest_quotes: dict[str, MarketValuationQuote] = {}
        self._seen_fill_ids: set[str] = set()
        self._cost_breakdowns: list[TransactionCostBreakdown] = []
        self._order_products: dict[str, ProductType] = {}
        self._order_owners: dict[str, tuple[str, str, OrderSide]] = {}
        self._seeded_initial_equity_offset = Decimal("0.00")

        # Bounded recent preview window + full streamed Parquet sink + streaming exact SHA-256.
        self._equity_snapshots: deque[PortfolioEquitySnapshot] = deque(
            maxlen=policy.max_retained_equity_snapshots
        )
        self._equity_stream = EquityHistoryStreamWriter(chunk_size=equity_history_chunk_size)
        self._equity_hasher = hashlib.sha256()
        self._costs_hasher = hashlib.sha256()
        self._equity_snapshot_count = 0

        # Counters
        self._orders_admitted = 0
        self._orders_rejected_admission = 0
        self._fills_applied = 0
        self._fills_rejected_duplicate = 0
        self._fills_rejected_insufficient_cash = 0
        self._fills_quantity_reduced_for_cash = 0
        self._fills_rejected_inventory = 0
        self._cash_overrun_events = 0
        self._stale_valuation_events = 0
        self._unvalued_position_events = 0
        self._intraday_eod_conversions = 0
        self._intraday_eod_rejections = 0
        self._unsettled_cash_blocks = 0
        self._reconciliation_checks_passed = 0

        self._latest_snapshot = self.value_portfolio(as_of_utc=opened_at_utc)

    @property
    def policy(self) -> AccountingPolicy:
        """Return immutable `AccountingPolicy`."""
        return self._policy

    @property
    def sizing_policy(self) -> PositionSizingPolicy:
        """Return immutable `PositionSizingPolicy`."""
        return self._sizing_policy

    @property
    def cash_ledger(self) -> CashLedger:
        """Return authoritative `CashLedger`."""
        return self._cash

    @property
    def position_ledger(self) -> PositionLedger:
        """Return authoritative `PositionLedger`."""
        return self._positions

    @property
    def latest_equity_snapshot(self) -> PortfolioEquitySnapshot:
        """Return most recent `PortfolioEquitySnapshot`."""
        return self._latest_snapshot

    @property
    def equity_snapshots(self) -> tuple[PortfolioEquitySnapshot, ...]:
        """Return retained recent equity snapshots (bounded by `max_retained_equity_snapshots`)."""
        return tuple(self._equity_snapshots)

    @property
    def cost_breakdowns(self) -> tuple[TransactionCostBreakdown, ...]:
        """Return ordered fill-level `TransactionCostBreakdown` records."""
        return tuple(self._cost_breakdowns)

    def admitted_order_product(self, order_id: str) -> ProductType | None:
        """Return the product recorded when accounting admitted the order."""
        return self._order_products.get(order_id)

    def admitted_order_owner(self, order_id: str) -> tuple[str, str, OrderSide] | None:
        return self._order_owners.get(order_id)

    def _validate_order_owner(
        self, order_id: str, strategy_id: str | None, product_type: ProductType
    ) -> None:
        if self._policy.owner_selective_lots:
            if (
                not strategy_id
                or not strategy_id.strip()
                or (
                    not self._policy.owner_selective_products
                    and product_type != ProductType.DELIVERY
                )
            ):
                raise PortfolioValidationError(
                    "Owner-selective admission requires a supported product and an owner."
                )
            if order_id in self._order_owners:
                raise PortfolioReconciliationError("Duplicate owner-selective order identity.")
        elif strategy_id is not None:
            raise PortfolioValidationError("Owner-selective accounting is disabled.")

    def position_for(self, instrument_id: str) -> int:
        """Return authoritative held shares for `instrument_id`."""
        return self._positions.quantity_for(instrument_id)

    def seed_position(
        self,
        *,
        instrument_id: str,
        quantity: int,
        average_price: Decimal,
        at_utc: datetime,
        product_type: ProductType | None = None,
    ) -> PositionState:
        """Initialize starting equity holdings cleanly in synthetic scenarios."""
        state = self._positions.seed_position(
            instrument_id=instrument_id,
            quantity=quantity,
            average_price=average_price,
            at_utc=at_utc,
            product_type=product_type,
        )
        if quantity > 0:
            self._seeded_initial_equity_offset = round_inr(
                self._seeded_initial_equity_offset + round_inr(average_price * Decimal(quantity))
            )
        self._latest_quotes.setdefault(
            instrument_id,
            MarketValuationQuote(
                instrument_id=instrument_id,
                price=average_price,
                observed_at_utc=at_utc,
            ),
        )
        return state

    def record_cash_overrun_rejection(self) -> None:
        """Record an admission/fill cash overrun rejection without emitting a fake fill."""
        self._cash_overrun_events += 1
        self._fills_rejected_insufficient_cash += 1

    def update_market_quotes(self, quotes: Iterable[MarketValuationQuote]) -> None:
        """Update latest eligible MTM quotes without permitting timestamp regression."""
        for q in quotes:
            prev = self._latest_quotes.get(q.instrument_id)
            if prev is None or q.observed_at_utc >= prev.observed_at_utc:
                self._latest_quotes[q.instrument_id] = q

    def buy_reservation_price(
        self, *, reference_price: Decimal, order_type: OrderType, limit_price: Decimal | None
    ) -> Decimal:
        """Return the per-share price underlying the buy cash reservation."""
        if order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and limit_price is not None:
            return limit_price
        return reference_price * (
            Decimal("1") + self._policy.slippage_reserve_bps / Decimal("10000")
        )

    def estimate_buy_reservation(
        self,
        *,
        instrument_id: str,
        quantity: int,
        reference_price: Decimal,
        order_type: OrderType,
        limit_price: Decimal | None,
        trading_date: date,
        product_type: ProductType,
    ) -> Decimal:
        """Compute conservative cash needed for buy consideration + buffer + est. fees."""
        px_bound = self.buy_reservation_price(
            reference_price=reference_price, order_type=order_type, limit_price=limit_price
        )
        est_notional = round_inr(px_bound * Decimal(quantity))
        est_fees = self._cost_engine.estimate_max_buy_fee(
            instrument_id=instrument_id,
            trading_date=trading_date,
            product_type=product_type,
            max_notional=est_notional,
        )
        return round_inr(est_notional + est_fees)

    def admit_and_reserve_buy(
        self,
        *,
        order_id: str,
        instrument_id: str,
        quantity: int,
        reference_price: Decimal,
        order_type: OrderType,
        limit_price: Decimal | None,
        product_type: ProductType,
        at_utc: datetime,
        strategy_id: str | None = None,
    ) -> Decimal:
        """Validate exposure/cash caps and reserve buy cash atomically before admission."""
        self._validate_order_owner(order_id, strategy_id, product_type)
        trading_date = at_utc.astimezone(IST).date()
        reserve_amt = self.estimate_buy_reservation(
            instrument_id=instrument_id,
            quantity=quantity,
            reference_price=reference_price,
            order_type=order_type,
            limit_price=limit_price,
            trading_date=trading_date,
            product_type=product_type,
        )
        if reserve_amt > self._cash.available_cash:
            self._orders_rejected_admission += 1
            if self._cash.unsettled_cash > Decimal("0.00"):
                self._unsettled_cash_blocks += 1
            raise InsufficientCashError(
                f"Admission rejected for BUY {instrument_id!r}: requires {reserve_amt} INR, "
                f"available={self._cash.available_cash} INR "
                f"(unsettled={self._cash.unsettled_cash})."
            )

        # Validate synthetic single-position / gross exposure concentration limits if set.
        equity_val = self._latest_snapshot.total_equity
        if equity_val is not None and equity_val > Decimal("0"):
            est_order_val = round_inr(reference_price * Decimal(quantity))
            cur_pos = self._positions.get_position(instrument_id)
            cur_quote = self._latest_quotes.get(instrument_id)
            cur_inst_val = (
                round_inr(cur_quote.price * Decimal(cur_pos.quantity))
                if cur_pos.quantity > 0 and cur_quote is not None
                else Decimal("0.00")
            )
            if (
                self._sizing_policy.max_single_position_pct is not None
                and (cur_inst_val + est_order_val)
                > equity_val * self._sizing_policy.max_single_position_pct
            ):
                self._orders_rejected_admission += 1
                raise PortfolioValidationError(
                    f"Single-position cap exceeded for {instrument_id!r}: "
                    f"{cur_inst_val + est_order_val} > "
                    f"{equity_val * self._sizing_policy.max_single_position_pct}."
                )
            cur_exposure = self._latest_snapshot.gross_exposure or Decimal("0.00")
            if (
                self._sizing_policy.max_gross_exposure_pct is not None
                and (cur_exposure + est_order_val)
                > equity_val * self._sizing_policy.max_gross_exposure_pct
            ):
                self._orders_rejected_admission += 1
                raise PortfolioValidationError(
                    f"Gross exposure cap exceeded: {cur_exposure + est_order_val} > "
                    f"{equity_val * self._sizing_policy.max_gross_exposure_pct}."
                )

        self._cash.reserve_for_buy(
            order_id=order_id,
            instrument_id=instrument_id,
            amount=reserve_amt,
            at_utc=at_utc,
        )
        self._order_products[order_id] = product_type
        if strategy_id is not None:
            self._order_owners[order_id] = (strategy_id, instrument_id, OrderSide.BUY)
        self._orders_admitted += 1
        return reserve_amt

    def admit_and_reserve_sell(
        self,
        *,
        order_id: str,
        instrument_id: str,
        quantity: int,
        product_type: ProductType,
        at_utc: datetime,
        reservation_key: str | None = None,
        allow_shared_group: bool = False,
        strategy_id: str | None = None,
    ) -> None:
        """Reserve long inventory before admitting a SELL order."""
        self._validate_order_owner(order_id, strategy_id, product_type)
        try:
            self._positions.reserve_for_sell(
                instrument_id=instrument_id,
                reservation_key=reservation_key or order_id,
                quantity=quantity,
                at_utc=at_utc,
                allow_shared_group=allow_shared_group,
                strategy_id=strategy_id,
                product_type=product_type if self._policy.owner_selective_products else None,
            )
        except InsufficientInventoryError:
            self._orders_rejected_admission += 1
            raise
        self._order_products[order_id] = product_type
        if strategy_id is not None:
            self._order_owners[order_id] = (strategy_id, instrument_id, OrderSide.SELL)
        self._orders_admitted += 1

    def release_order_reservations(
        self,
        *,
        order_id: str,
        instrument_id: str,
        side: OrderSide,
        at_utc: datetime,
        reservation_key: str | None = None,
        remaining_group_qty: int = 0,
        strategy_id: str | None = None,
    ) -> None:
        """Release cash or share reservations when an order cancels, expires, or terminates."""
        if self._policy.owner_selective_lots and (
            not strategy_id
            or self._order_owners.get(order_id) != (strategy_id, instrument_id, side)
        ):
            raise PortfolioReconciliationError("Reservation release disagrees with admitted owner.")
        if side == OrderSide.BUY:
            self._cash.release_buy_reservation(
                order_id=order_id, instrument_id=instrument_id, at_utc=at_utc
            )
        else:
            self._positions.sync_sell_reservation_remaining(
                instrument_id=instrument_id,
                reservation_key=reservation_key or order_id,
                remaining_quantity=remaining_group_qty,
                strategy_id=strategy_id,
                product_type=self.admitted_order_product(order_id)
                if self._policy.owner_selective_products
                else None,
                at_utc=at_utc,
            )

    def affordable_buy_quantity(
        self,
        *,
        order_id: str,
        instrument_id: str,
        desired_quantity: int,
        execution_price: Decimal,
        lot_size: int,
        trading_date: date,
        product_type: ProductType | None = None,
        reservation_only: bool = False,
    ) -> int:
        """Return affordable quantity `<= desired_quantity` given available + reserved cash."""
        if desired_quantity <= 0 or execution_price <= Decimal("0") or lot_size <= 0:
            return 0
        prod = product_type or self._order_products.get(order_id, self._policy.default_product_type)
        max_cash = (
            self._cash.reserved_for_order(order_id)
            if reservation_only
            else self._cash.max_spendable_for_buy(order_id)
        )
        notional_full = round_inr(execution_price * Decimal(desired_quantity))
        full_cost = self._cost_engine.compute_fill_cost(
            order_id=order_id,
            instrument_id=instrument_id,
            trading_date=trading_date,
            side=OrderSide.BUY,
            product_type=prod,
            gross_notional=notional_full,
            commit=False,
        )
        if round_inr(notional_full + full_cost.total_cost) <= max_cash:
            return desired_quantity

        if self._policy.overrun_fill_policy == CashOverrunFillPolicy.REJECT_FILL:
            return 0

        # Binary search largest lot-aligned quantity affordable within max_cash.
        max_lots = desired_quantity // lot_size
        lo, hi, best = 0, max_lots, 0
        while lo <= hi:
            mid = (lo + hi) // 2
            qty = mid * lot_size
            if qty == 0:
                lo = 1
                continue
            cand_notional = round_inr(execution_price * Decimal(qty))
            cand_cost = self._cost_engine.compute_fill_cost(
                order_id=order_id,
                instrument_id=instrument_id,
                trading_date=trading_date,
                side=OrderSide.BUY,
                product_type=prod,
                gross_notional=cand_notional,
                commit=False,
            )
            if round_inr(cand_notional + cand_cost.total_cost) <= max_cash:
                best = qty
                lo = mid + 1
            else:
                hi = mid - 1
        return best

    def apply_fill_atomically(
        self,
        *,
        order_id: str,
        fill_id: str,
        instrument_id: str,
        side: OrderSide,
        quantity: int,
        execution_price: Decimal,
        slippage_per_share: Decimal,
        order_remaining_after_fill: int,
        at_utc: datetime,
        lot_size: int = 1,
        pre_cash_reduced_from_qty: int | None = None,
        product_type: ProductType | None = None,
        reservation_key: str | None = None,
        remaining_group_sell_qty: int | None = None,
        raise_on_failure: bool = True,
        reservation_only: bool = False,
        strategy_id: str | None = None,
        _fault_injection_hook: Callable[[str], None] | None = None,
    ) -> AtomicFillOutcome:
        """Atomically compute fees and commit cash & position updates with full rollback."""
        if fill_id in self._seen_fill_ids:
            self._fills_rejected_duplicate += 1
            msg = f"Duplicate fill_id {fill_id!r} rejected by PortfolioAccountant."
            if raise_on_failure:
                raise PortfolioReconciliationError(msg)
            return AtomicFillOutcome(accepted=False, adjusted_quantity=0, rejection_reason=msg)

        prod = product_type or self._order_products.get(order_id, self._policy.default_product_type)
        if self._policy.owner_selective_lots and (
            not strategy_id
            or self._order_owners.get(order_id) != (strategy_id, instrument_id, side)
            or self.admitted_order_product(order_id) != prod
        ):
            message = "Fill ownership differs from admission evidence."
            if raise_on_failure:
                raise PortfolioReconciliationError(message)
            return AtomicFillOutcome(accepted=False, adjusted_quantity=0, rejection_reason=message)
        trading_date = at_utc.astimezone(IST).date()

        effective_qty = quantity
        qty_reduced_by_cash = (
            pre_cash_reduced_from_qty is not None and quantity < pre_cash_reduced_from_qty
        )
        if side == OrderSide.BUY:
            max_aff = self.affordable_buy_quantity(
                order_id=order_id,
                instrument_id=instrument_id,
                desired_quantity=quantity,
                execution_price=execution_price,
                lot_size=lot_size,
                trading_date=trading_date,
                product_type=prod,
                reservation_only=reservation_only,
            )
            if max_aff < quantity:
                if (
                    reservation_only
                    or self._policy.overrun_fill_policy == CashOverrunFillPolicy.REJECT_FILL
                    or max_aff == 0
                ):
                    self._cash_overrun_events += 1
                    self._fills_rejected_insufficient_cash += 1
                    msg = (
                        f"Insufficient cash for BUY fill {fill_id!r}: requested={quantity}@"
                        f"{execution_price}, "
                        f"max_spendable={self._cash.max_spendable_for_buy(order_id)}"
                    )
                    if raise_on_failure:
                        raise InsufficientCashError(msg)
                    return AtomicFillOutcome(
                        accepted=False, adjusted_quantity=0, rejection_reason=msg
                    )
                effective_qty = max_aff
                qty_reduced_by_cash = True

        cost_snap = self._cost_engine.snapshot_state()
        cash_snap = self._cash.snapshot_state()
        pos_snap = self._positions.snapshot_state()
        costs_len = len(self._cost_breakdowns)
        prev_overruns = self._cash_overrun_events
        prev_reduced = self._fills_quantity_reduced_for_cash
        previous_checks = self._reconciliation_checks_passed

        try:
            notional = round_inr(execution_price * Decimal(effective_qty))
            slippage_attr = round_inr(slippage_per_share * Decimal(effective_qty))
            breakdown = self._cost_engine.compute_fill_cost(
                order_id=order_id,
                instrument_id=instrument_id,
                trading_date=trading_date,
                side=side,
                product_type=prod,
                gross_notional=notional,
                slippage_attribution=slippage_attr,
                fill_id=fill_id,
                commit=True,
            )
            if _fault_injection_hook is not None:
                _fault_injection_hook("after_cost")
            if side == OrderSide.BUY:
                cash_entries = self._cash.settle_buy_fill(
                    order_id=order_id,
                    fill_id=fill_id,
                    instrument_id=instrument_id,
                    consideration=notional,
                    fees=breakdown.total_cost,
                    release_unused_order_reservation=(order_remaining_after_fill == 0),
                    at_utc=at_utc,
                )
            else:
                cash_entries = self._cash.settle_sell_fill(
                    order_id=order_id,
                    fill_id=fill_id,
                    instrument_id=instrument_id,
                    proceeds=notional,
                    fees=breakdown.total_cost,
                    product_type=prod,
                    trading_date=trading_date,
                    at_utc=at_utc,
                )
            if _fault_injection_hook is not None:
                _fault_injection_hook("after_cash")

            _, pos_entry = self._positions.apply_fill(
                order_id=order_id,
                fill_id=fill_id,
                instrument_id=instrument_id,
                side=side,
                quantity=effective_qty,
                price=execution_price,
                fees=breakdown.total_cost,
                product_type=prod,
                at_utc=at_utc,
                reservation_key=reservation_key or order_id,
                remaining_group_sell_qty=remaining_group_sell_qty,
                strategy_id=strategy_id,
            )
            if _fault_injection_hook is not None:
                _fault_injection_hook("after_position")

            self._cost_breakdowns.append(breakdown)
            self.verify_reconciliation()
            if _fault_injection_hook is not None:
                _fault_injection_hook("after_reconcile")
        except Exception as exc:
            self._cost_engine.restore_state(cost_snap)
            self._cash.restore_state(cash_snap)
            self._positions.restore_state(pos_snap)
            del self._cost_breakdowns[costs_len:]
            self._cash_overrun_events = prev_overruns
            self._fills_quantity_reduced_for_cash = prev_reduced
            self._reconciliation_checks_passed = previous_checks
            if isinstance(exc, InsufficientInventoryError):
                self._fills_rejected_inventory += 1
            elif isinstance(exc, InsufficientCashError):
                self._fills_rejected_insufficient_cash += 1
            if raise_on_failure or not isinstance(
                exc, (InsufficientCashError, InsufficientInventoryError)
            ):
                raise
            return AtomicFillOutcome(
                accepted=False,
                adjusted_quantity=0,
                rejection_reason=str(exc),
            )

        if qty_reduced_by_cash:
            self._cash_overrun_events += 1
            self._fills_quantity_reduced_for_cash += 1
        self._seen_fill_ids.add(fill_id)
        self._costs_hasher.update(
            json.dumps(
                breakdown.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
        )
        self._fills_applied += 1
        return AtomicFillOutcome(
            accepted=True,
            adjusted_quantity=effective_qty,
            cost_breakdown=breakdown,
            cash_entries=cash_entries,
            position_entry=pos_entry,
        )

    def advance_trading_day(
        self,
        *,
        new_trading_date: date,
        at_utc: datetime,
        settlement_calendar: SettlementCalendar | None = None,
    ) -> None:
        """Advance unsettled sale proceeds & validate intraday overnight boundaries."""
        if self._policy.intraday_eod_policy in (
            IntradayEodPolicy.REJECT_OVERNIGHT_CARRY,
            IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR,
        ):
            open_pos = [
                p
                for p in self._positions.open_positions()
                if any(lot.product_type == ProductType.INTRADAY for lot in p.open_lots)
            ]
            if open_pos:
                self._intraday_eod_rejections += 1
                names = [p.instrument_id for p in open_pos]
                raise PortfolioReconciliationError(
                    f"INTRADAY positions carried overnight into {new_trading_date.isoformat()} "
                    f"for {names} with {self._policy.intraday_eod_policy.value}."
                )
        eff_cal = settlement_calendar or self._settlement_calendar
        self._cash.advance_trading_day(
            new_trading_date=new_trading_date,
            at_utc=at_utc,
            settlement_calendar=eff_cal,
            require_verified_calendar=self._require_verified_settlement_calendar,
        )

    def reconcile_end_of_session(self, *, trading_date: date, at_utc: datetime) -> None:
        """Enforce end-of-session rules for remaining open `INTRADAY` holdings."""
        _ = at_utc
        if self._policy.intraday_eod_policy == IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE:
            self._intraday_eod_rejections += 1
            raise PortfolioValidationError(
                "IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE is unsupported in Phase 2C."
            )
        open_pos = [
            p
            for p in self._positions.open_positions()
            if any(lot.product_type == ProductType.INTRADAY for lot in p.open_lots)
        ]
        if not open_pos:
            return

        if self._policy.intraday_eod_policy == IntradayEodPolicy.REJECT_OVERNIGHT_CARRY:
            self._intraday_eod_rejections += 1
            raise PortfolioReconciliationError(
                f"INTRADAY positions remained open at session close on {trading_date.isoformat()}: "
                f"{[p.instrument_id for p in open_pos]}."
            )
        self._intraday_eod_rejections += 1
        raise PortfolioReconciliationError(
            "FORCE_LIQUIDATE_AT_ELIGIBLE_BAR failed: no eligible causal square-off fill "
            f"completed for {[p.instrument_id for p in open_pos]} before close on "
            f"{trading_date.isoformat()}; synthetic close fills are forbidden."
        )

    def value_portfolio(
        self, *, as_of_utc: datetime, record: bool = True, track_diagnostics: bool = True
    ) -> PortfolioEquitySnapshot:
        """Compute causal MTM portfolio equity using latest eligible prices `<= as_of_utc`."""
        ts = _require_utc(as_of_utc, "as_of_utc")
        open_pos = self._positions.open_positions()
        gross_realized = Decimal("0.00")
        net_realized = Decimal("0.00")
        for p in self._positions.all_positions():
            gross_realized = round_inr(gross_realized + p.gross_realized_pnl)
            net_realized = round_inr(net_realized + p.net_realized_pnl)

        mv_sum = Decimal("0.00")
        acq_cost_sum = Decimal("0.00")
        acq_fee_sum = Decimal("0.00")
        stale_ids: list[str] = []
        unvalued_ids: list[str] = []

        for p in open_pos:
            acq_cost_sum = round_inr(acq_cost_sum + p.remaining_acquisition_cost)
            acq_fee_sum = round_inr(acq_fee_sum + p.remaining_acquisition_fees)
            quote = self._latest_quotes.get(p.instrument_id)
            if quote is None or quote.observed_at_utc > ts:
                unvalued_ids.append(p.instrument_id)
                continue
            age_s = (ts - quote.observed_at_utc).total_seconds()
            if age_s > self._policy.max_stale_valuation_seconds:
                stale_ids.append(p.instrument_id)
                if (
                    self._policy.stale_valuation_policy
                    == StaleValuationPolicy.REQUIRE_FRESH_WITHIN_WINDOW_OR_FAIL
                ):
                    self._stale_valuation_events += 1
                    raise PortfolioReconciliationError(
                        f"Stale valuation price for {p.instrument_id!r}: age={age_s:.1f}s > "
                        f"{self._policy.max_stale_valuation_seconds}s."
                    )
            mv_sum = round_inr(mv_sum + quote.price * Decimal(p.quantity))

        if track_diagnostics and stale_ids:
            self._stale_valuation_events += len(stale_ids)
        if track_diagnostics and unvalued_ids:
            self._unvalued_position_events += len(unvalued_ids)

        val_complete = len(unvalued_ids) == 0
        positions_mv: Decimal | None = mv_sum if val_complete else None
        total_eq: Decimal | None = (
            round_inr(self._cash.total_cash + mv_sum) if val_complete else None
        )
        gross_unrealized: Decimal | None = (
            round_inr(mv_sum - acq_cost_sum) if val_complete else None
        )
        net_unrealized: Decimal | None = (
            round_inr(mv_sum - acq_cost_sum - acq_fee_sum) if val_complete else None
        )
        gross_exp: Decimal | None = mv_sum if val_complete else None
        exp_pct: Decimal | None = (
            (mv_sum / total_eq).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
            if val_complete and total_eq is not None and total_eq > Decimal("0")
            else None
        )

        if val_complete and total_eq is not None and net_unrealized is not None:
            expected_conserved = round_inr(
                self._cash.initial_capital
                + self._seeded_initial_equity_offset
                + net_realized
                + net_unrealized
            )
            if total_eq != expected_conserved:
                raise PortfolioReconciliationError(
                    f"Equity conservation invariant broken at {ts.isoformat()}: "
                    f"total_equity={total_eq} != opening+realized+unrealized={expected_conserved}."
                )

        snap = PortfolioEquitySnapshot(
            portfolio_id=self._policy.portfolio_id,
            currency=self._policy.currency,
            snapshot_time_utc=ts,
            cash_balance=self._cash.total_cash,
            reserved_cash=self._cash.reserved_cash,
            unsettled_cash=self._cash.unsettled_cash,
            available_cash=self._cash.available_cash,
            positions_market_value=positions_mv,
            total_equity=total_eq,
            gross_realized_pnl=gross_realized,
            net_realized_pnl=net_realized,
            gross_unrealized_pnl=gross_unrealized,
            net_unrealized_pnl=net_unrealized,
            cumulative_transaction_costs=self._cash.cumulative_transaction_costs,
            gross_exposure=gross_exp,
            exposure_pct=exp_pct,
            open_positions_count=len(open_pos),
            stale_instrument_ids=tuple(sorted(stale_ids)),
            unvalued_instrument_ids=tuple(sorted(unvalued_ids)),
            valuation_complete=val_complete,
        )
        if record:
            self._equity_snapshots.append(snap)
            self._equity_stream.append(snap)
            self._equity_snapshot_count += 1
            self._equity_hasher.update(canonical_equity_snapshot_bytes(snap))
            self._latest_snapshot = snap
        return snap

    def matches_valuation_quote(
        self,
        instrument_id: str,
        price: Decimal,
        available_at_utc: datetime,
    ) -> bool:
        quote = self._latest_quotes.get(instrument_id)
        return (
            quote is not None and quote.price == price and quote.observed_at_utc == available_at_utc
        )

    def entry_risk_state(self) -> EntryRiskState:
        """Current economic state relevant to an already reserved simulator entry."""
        return (
            self._cash.total_cash,
            self._cash.unsettled_cash,
            self._cash.cumulative_transaction_costs,
            tuple(sorted(self._latest_quotes.items())),
            self._positions.open_positions(),
        )

    def risk_valuation(
        self, *, as_of_utc: datetime, max_quote_age_seconds: int
    ) -> PortfolioEquitySnapshot | None:
        """Value current balances with fresh eligible marks without appending equity history."""
        at = _require_utc(as_of_utc, "as_of_utc")
        if self.latest_equity_snapshot.snapshot_time_utc > at or any(
            entry.timestamp_utc > at
            for entries in (self._cash.entries, self._positions.entries)
            for entry in entries
        ):
            return None
        max_age = min(max_quote_age_seconds, self._policy.max_stale_valuation_seconds)
        for position in self._positions.open_positions():
            quote = self._latest_quotes.get(position.instrument_id)
            if quote is None or not 0 <= (at - quote.observed_at_utc).total_seconds() <= max_age:
                return None
        return self.value_portfolio(as_of_utc=at, record=False)

    def compute_sized_quantity(
        self,
        *,
        instrument: Instrument,
        side: OrderSide,
        reference_price: Decimal,
        trading_date: date,
        product_type: ProductType | None = None,
        stop_distance: Decimal | None = None,
        pending_buy_notional: Decimal = Decimal("0"),
        entry_cash_budget: Decimal | None = None,
    ) -> int:
        """Compute lot-aligned order quantity using configured `PositionSizingPolicy`."""
        if side == OrderSide.SELL:
            return self._positions.available_sell_for(instrument.instrument_id)

        if not reference_price.is_finite() or reference_price <= 0:
            return 0
        if stop_distance is not None and (
            self._sizing_policy.method != SizingMethod.STOP_DISTANCE_RISK
            or not stop_distance.is_finite()
            or stop_distance <= 0
            or stop_distance >= reference_price
            or not pending_buy_notional.is_finite()
            or pending_buy_notional < 0
        ):
            return 0
        if entry_cash_budget is not None and (
            not entry_cash_budget.is_finite()
            or entry_cash_budget <= 0
            or stop_distance is not None
            or not pending_buy_notional.is_finite()
            or pending_buy_notional < 0
        ):
            return 0
        spec = instrument.specification_on(trading_date)
        lot = spec.lot_size
        prod = product_type or self._policy.default_product_type
        method = self._sizing_policy.method

        if entry_cash_budget is not None:
            desired = int(entry_cash_budget / reference_price) // lot * lot
        elif method == SizingMethod.FIXED_QUANTITY:
            desired = self._sizing_policy.fixed_quantity
        elif method == SizingMethod.FIXED_NOTIONAL:
            raw_shares = int(
                (self._sizing_policy.fixed_notional_inr / reference_price).to_integral_value(
                    rounding=ROUND_FLOOR
                )
            )
            desired = (raw_shares // lot) * lot
        elif method == SizingMethod.STOP_DISTANCE_RISK:
            risk_per_share = (
                stop_distance or reference_price * self._sizing_policy.stop_distance_pct
            )
            if risk_per_share <= Decimal("0"):
                return 0
            raw_shares = int(
                (self._sizing_policy.stop_risk_amount_inr / risk_per_share).to_integral_value(
                    rounding=ROUND_FLOOR
                )
            )
            desired = (raw_shares // lot) * lot
        else:
            # CASH_CONSTRAINED
            factor = Decimal("1") + self._policy.slippage_reserve_bps / Decimal("10000")
            est_px = reference_price * factor
            raw_shares = int(
                (self._cash.available_cash / est_px).to_integral_value(rounding=ROUND_FLOOR)
            )
            desired = (raw_shares // lot) * lot

        if desired <= 0:
            return 0
        # Cap strictly within available cash (including estimated fees) & synthetic position cap.
        equity_val = self._latest_snapshot.total_equity
        if equity_val is not None and self._sizing_policy.max_single_position_pct is not None:
            cap_val = equity_val * self._sizing_policy.max_single_position_pct
            cur_val = round_inr(
                reference_price * Decimal(self._positions.quantity_for(instrument.instrument_id))
            )
            rem_cap = max(Decimal("0"), cap_val - cur_val)
            cap_shares = int((rem_cap / reference_price).to_integral_value(rounding=ROUND_FLOOR))
            desired = min(desired, (cap_shares // lot) * lot)

        gross_cap = self._sizing_policy.max_gross_exposure_pct
        if stop_distance is not None or entry_cash_budget is not None:
            if equity_val is None or self._latest_snapshot.gross_exposure is None:
                return 0
            if gross_cap is not None:
                headroom = max(
                    Decimal("0"),
                    equity_val * gross_cap
                    - self._latest_snapshot.gross_exposure
                    - pending_buy_notional,
                )
                desired = min(desired, int(headroom / reference_price) // lot * lot)
        if desired <= 0:
            return 0

        # Binary-search largest lot-aligned qty passing cash reservation check.
        max_lots = desired // lot
        lo, hi, best = 0, max_lots, 0
        cash_limit = self._cash.available_cash
        if entry_cash_budget is not None:
            cash_limit = min(cash_limit, entry_cash_budget)
        while lo <= hi:
            mid = (lo + hi) // 2
            q = mid * lot
            if q == 0:
                lo = 1
                continue
            needed = self.estimate_buy_reservation(
                instrument_id=instrument.instrument_id,
                quantity=q,
                reference_price=reference_price,
                order_type=OrderType.MARKET,
                limit_price=None,
                trading_date=trading_date,
                product_type=prod,
            )
            if needed <= cash_limit:
                best = q
                lo = mid + 1
            else:
                hi = mid - 1
        return best

    def propose_order_intent(
        self,
        *,
        intent_id: str,
        signal_id: str,
        strategy_id: str,
        instrument_id: str,
        side: OrderSide,
        reference_price: Decimal,
        event_time_utc: datetime,
        processing_time_utc: datetime,
        earliest_executable_time_utc: datetime,
        registry: InstrumentRegistry,
        order_type: OrderType = OrderType.MARKET,
        limit_price: Decimal | None = None,
        stop_price: Decimal | None = None,
        time_in_force: TimeInForce = TimeInForce.DAY,
        product_type: ProductType | None = None,
        stop_distance: Decimal | None = None,
        pending_buy_notional: Decimal = Decimal("0"),
        entry_cash_budget: Decimal | None = None,
    ) -> OrderIntent | None:
        """Size and validate a causal `OrderIntent` without exceeding cash or inventory."""
        trading_date = processing_time_utc.astimezone(IST).date()
        inst = registry.find(instrument_id)
        if inst is None or inst.instrument_type != InstrumentType.EQUITY:
            self._orders_rejected_admission += 1
            return None
        if not inst.is_tradable_on(trading_date):
            self._orders_rejected_admission += 1
            return None
        prod = product_type or self._policy.default_product_type
        qty = self.compute_sized_quantity(
            instrument=inst,
            side=side,
            reference_price=reference_price,
            trading_date=trading_date,
            product_type=prod,
            stop_distance=stop_distance,
            pending_buy_notional=pending_buy_notional,
            entry_cash_budget=entry_cash_budget,
        )
        if qty <= 0:
            self._orders_rejected_admission += 1
            return None

        return OrderIntent(
            intent_id=intent_id,
            idempotency_key=f"idem_{intent_id}",
            signal_id=signal_id,
            strategy_id=strategy_id,
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=event_time_utc,
            processing_time_utc=processing_time_utc,
            earliest_executable_time_utc=earliest_executable_time_utc,
            product_type=prod,
            legs=(
                OrderIntentLeg(
                    instrument_id=instrument_id,
                    side=side,
                    quantity=qty,
                    order_type=order_type,
                    limit_price=limit_price,
                    stop_price=stop_price,
                    time_in_force=time_in_force,
                ),
            ),
            estimated_notional=round_inr(reference_price * Decimal(qty)),
            estimated_margin_required=Decimal("0.00"),
            max_slippage_bps=self._policy.slippage_reserve_bps,
        )

    def iter_complete_equity_history(self) -> Iterator[PortfolioEquitySnapshot]:
        """Yield the complete chronological equity history (never truncated by deque maxlen)."""
        return self._equity_stream.iter_snapshots()

    def export_equity_history(
        self, destination_path: Path, *, relative_path: str | None = None
    ) -> EquityHistoryRef:
        """Persist complete streamed Parquet equity history with SHA-256 verification."""
        return self._equity_stream.export_parquet(
            destination_path,
            relative_path=relative_path,
            content_sha256=self._equity_hasher.hexdigest(),
        )

    def close(self) -> None:
        """Release temporary spooled Parquet files associated with equity history streaming."""
        self._equity_stream.close()

    def snapshot_state(self) -> dict[str, object]:
        """Capture complete multi-ledger accountant snapshot for outer atomic rollback."""
        return {
            "cost_snap": self._cost_engine.snapshot_state(),
            "cash_snap": self._cash.snapshot_state(),
            "pos_snap": self._positions.snapshot_state(),
            "seen_fill_ids": set(self._seen_fill_ids),
            "costs_len": len(self._cost_breakdowns),
            "costs_hasher": self._costs_hasher.copy(),
            "order_products": dict(self._order_products),
            "order_owners": dict(self._order_owners),
            "latest_quotes": dict(self._latest_quotes),
            "orders_admitted": self._orders_admitted,
            "orders_rejected_admission": self._orders_rejected_admission,
            "unsettled_cash_blocks": self._unsettled_cash_blocks,
            "fills_applied": self._fills_applied,
            "fills_rejected_duplicate": self._fills_rejected_duplicate,
            "fills_rejected_insufficient_cash": self._fills_rejected_insufficient_cash,
            "fills_quantity_reduced_for_cash": self._fills_quantity_reduced_for_cash,
            "fills_rejected_inventory": self._fills_rejected_inventory,
            "cash_overrun_events": self._cash_overrun_events,
            "reconciliation_checks_passed": self._reconciliation_checks_passed,
        }

    def restore_state(self, snapshot: dict[str, object]) -> None:
        """Restore every ledger and counter identically upon an aborted execution commit."""
        self._cost_engine.restore_state(cast(dict[str, Any], snapshot["cost_snap"]))
        self._cash.restore_state(cast(dict[str, Any], snapshot["cash_snap"]))
        self._positions.restore_state(cast(dict[str, Any], snapshot["pos_snap"]))
        self._seen_fill_ids = set(cast(set[str], snapshot["seen_fill_ids"]))
        del self._cost_breakdowns[cast(int, snapshot["costs_len"]) :]
        hasher_snap: Any = snapshot["costs_hasher"]
        self._costs_hasher = hasher_snap.copy()
        self._order_products = dict(cast(dict[str, ProductType], snapshot["order_products"]))
        self._order_owners = dict(
            cast(dict[str, tuple[str, str, OrderSide]], snapshot.get("order_owners", {}))
        )
        self._latest_quotes = dict(cast(dict[str, MarketValuationQuote], snapshot["latest_quotes"]))
        self._orders_admitted = cast(int, snapshot["orders_admitted"])
        self._orders_rejected_admission = cast(int, snapshot["orders_rejected_admission"])
        self._unsettled_cash_blocks = cast(int, snapshot["unsettled_cash_blocks"])
        self._fills_applied = cast(int, snapshot["fills_applied"])
        self._fills_rejected_duplicate = cast(int, snapshot["fills_rejected_duplicate"])
        self._fills_rejected_insufficient_cash = cast(
            int, snapshot["fills_rejected_insufficient_cash"]
        )
        self._fills_quantity_reduced_for_cash = cast(
            int, snapshot["fills_quantity_reduced_for_cash"]
        )
        self._fills_rejected_inventory = cast(int, snapshot["fills_rejected_inventory"])
        self._cash_overrun_events = cast(int, snapshot["cash_overrun_events"])
        self._reconciliation_checks_passed = cast(int, snapshot["reconciliation_checks_passed"])

    def verify_reconciliation(self, *, record: bool = True) -> None:
        """Run full accounting invariant suite across cash, position, and cost ledgers."""
        self._cash.verify_reconciliation()
        self._positions.verify_reconciliation()
        fee_sum = round_inr(sum((c.total_cost for c in self._cost_breakdowns), Decimal("0.00")))
        if fee_sum != self._cash.cumulative_transaction_costs:
            raise PortfolioReconciliationError(
                f"Transaction cost ledger sum ({fee_sum}) != cash ledger "
                f"cumulative_transaction_costs ({self._cash.cumulative_transaction_costs})."
            )
        if record:
            self._reconciliation_checks_passed += 1

    def _owner_positions(
        self, snapshot: PortfolioEquitySnapshot
    ) -> tuple[OwnerPositionAccounting, ...]:
        if not self._policy.owner_selective_lots:
            return ()
        groups: dict[tuple[str, str, ProductType], list[PositionLedgerEntry]] = {}
        for row in self._positions.entries:
            if row.action not in {PositionActionType.BUY_FILL, PositionActionType.SELL_FILL}:
                continue
            if row.strategy_id is None:
                raise PortfolioReconciliationError("Owner report contains an unattributed fill.")
            groups.setdefault((row.instrument_id, row.strategy_id, row.product_type), []).append(
                row
            )
        rows = []
        cumulative_value: dict[str, Decimal] = {}
        for (name, owner, product), entries in sorted(groups.items()):
            lots = tuple(
                lot
                for lot in self._positions.get_position(name).open_lots
                if lot.strategy_id == owner and lot.product_type == product
            )
            quantity = sum(lot.remaining_qty for lot in lots)
            if quantity != sum(row.quantity_delta for row in entries):
                raise PortfolioReconciliationError(
                    "Owner report lots differ from recognized fills."
                )
            cost = sum((lot.remaining_cost_ex_fees for lot in lots), Decimal(0))
            fees = sum((lot.remaining_fees for lot in lots), Decimal(0))
            quote = self._latest_quotes.get(name)
            value: Decimal | None = Decimal(0)
            if quantity:
                if quote is None or quote.observed_at_utc > snapshot.snapshot_time_utc:
                    value = None
                else:
                    previous = cumulative_value.get(name, Decimal(0))
                    current = previous + quote.price * quantity
                    cumulative_value[name] = current
                    value = round_inr(current) - round_inr(previous)
            rows.append(
                OwnerPositionAccounting(
                    instrument_id=name,
                    strategy_id=owner,
                    product_type=product,
                    quantity=quantity,
                    reserved_sell_quantity=(
                        self._positions.reserved_for_owner(name, owner) if quantity else 0
                    ),
                    remaining_cost=cost,
                    remaining_acquisition_fees=fees,
                    gross_realized_pnl=sum(
                        (row.realized_gross_pnl_delta for row in entries), Decimal(0)
                    ),
                    net_realized_pnl=sum(
                        (row.realized_net_pnl_delta for row in entries), Decimal(0)
                    ),
                    gross_unrealized_pnl=None if value is None else value - cost,
                    net_unrealized_pnl=None if value is None else value - cost - fees,
                    cumulative_fees=sum((row.fees for row in entries), Decimal(0)),
                    lots=lots,
                )
            )
        if (
            sum(row.net_realized_pnl for row in rows) != snapshot.net_realized_pnl
            or sum(row.gross_realized_pnl for row in rows) != snapshot.gross_realized_pnl
            or sum(row.cumulative_fees for row in rows) != snapshot.cumulative_transaction_costs
            or (
                snapshot.valuation_complete
                and (
                    sum(row.net_unrealized_pnl or Decimal(0) for row in rows)
                    != snapshot.net_unrealized_pnl
                    or sum(row.gross_unrealized_pnl or Decimal(0) for row in rows)
                    != snapshot.gross_unrealized_pnl
                )
            )
        ):
            raise PortfolioReconciliationError(
                "Owner P&L and charges differ from portfolio accounting."
            )
        return tuple(rows)

    def build_report(
        self,
        *,
        final_as_of_utc: datetime,
        equity_history_export_path: Path | None = None,
        equity_history_relative_path: str | None = None,
    ) -> AccountingReport:
        """Produce deterministic `AccountingReport` with exact ledger & equity digests."""
        snap = self.value_portfolio(as_of_utc=final_as_of_utc)
        self.verify_reconciliation()

        cash_hasher = hashlib.sha256()
        for e in self._cash.entries:
            cash_hasher.update(
                json.dumps(e.model_dump(mode="json"), sort_keys=True, separators=(",", ":")).encode(
                    "utf-8"
                )
            )
        pos_hasher = hashlib.sha256()
        for pe in self._positions.entries:
            pos_hasher.update(
                json.dumps(
                    pe.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
                ).encode("utf-8")
            )

        brok = round_inr(sum((c.brokerage for c in self._cost_breakdowns), Decimal("0.00")))
        stt = round_inr(sum((c.stt for c in self._cost_breakdowns), Decimal("0.00")))
        exch = round_inr(sum((c.exchange_charges for c in self._cost_breakdowns), Decimal("0.00")))
        sebi = round_inr(sum((c.sebi_charges for c in self._cost_breakdowns), Decimal("0.00")))
        gst = round_inr(sum((c.gst for c in self._cost_breakdowns), Decimal("0.00")))
        stamp = round_inr(sum((c.stamp_duty for c in self._cost_breakdowns), Decimal("0.00")))
        dp = round_inr(sum((c.dp_charges for c in self._cost_breakdowns), Decimal("0.00")))
        add = round_inr(sum((c.additional_charges for c in self._cost_breakdowns), Decimal("0.00")))
        slip = round_inr(
            sum((c.slippage_attribution_only for c in self._cost_breakdowns), Decimal("0.00"))
        )

        eq_ref: EquityHistoryRef | None = None
        if equity_history_export_path is not None:
            eq_ref = self.export_equity_history(
                equity_history_export_path,
                relative_path=equity_history_relative_path,
            )

        diagnostics = AccountingDiagnostics(
            orders_admitted=self._orders_admitted,
            orders_rejected_admission=self._orders_rejected_admission,
            fills_applied=self._fills_applied,
            fills_rejected_duplicate=self._fills_rejected_duplicate,
            fills_rejected_insufficient_cash=self._fills_rejected_insufficient_cash,
            fills_quantity_reduced_for_cash=self._fills_quantity_reduced_for_cash,
            fills_rejected_inventory=self._fills_rejected_inventory,
            cash_overrun_events=self._cash_overrun_events,
            stale_valuation_events=self._stale_valuation_events,
            unvalued_position_events=self._unvalued_position_events,
            intraday_eod_conversions=self._intraday_eod_conversions,
            intraday_eod_rejections=self._intraday_eod_rejections,
            unsettled_cash_blocks=self._unsettled_cash_blocks,
            reconciliation_checks_passed=self._reconciliation_checks_passed,
            equity_snapshots_emitted=self._equity_snapshot_count,
        )
        return AccountingReport(
            schema_version=(
                "1.2.0"
                if self._policy.owner_selective_products
                else "1.1.0"
                if self._policy.owner_selective_lots
                else "1.0.0"
            ),
            owner_positions=self._owner_positions(snap),
            portfolio_id=self._policy.portfolio_id,
            currency=self._policy.currency,
            initial_capital=self._policy.initial_capital,
            final_cash_balance=self._cash.total_cash,
            final_reserved_cash=self._cash.reserved_cash,
            final_unsettled_cash=self._cash.unsettled_cash,
            final_available_cash=self._cash.available_cash,
            final_equity_snapshot=snap,
            final_positions=self._positions.all_positions(),
            cash_ledger_entries_count=len(self._cash.entries),
            position_ledger_entries_count=len(self._positions.entries),
            cost_breakdowns_count=len(self._cost_breakdowns),
            cumulative_brokerage=brok,
            cumulative_stt=stt,
            cumulative_exchange_charges=exch,
            cumulative_sebi_charges=sebi,
            cumulative_gst=gst,
            cumulative_stamp_duty=stamp,
            cumulative_dp_charges=dp,
            cumulative_additional_charges=add,
            cumulative_transaction_costs=self._cash.cumulative_transaction_costs,
            cumulative_slippage_attribution=slip,
            cash_ledger_sha256=cash_hasher.hexdigest(),
            position_ledger_sha256=pos_hasher.hexdigest(),
            costs_sha256=self._costs_hasher.hexdigest(),
            equity_history_sha256=self._equity_hasher.hexdigest(),
            equity_history_total_count=self._equity_snapshot_count,
            equity_preview_retained_count=len(self._equity_snapshots),
            equity_preview_truncated=(self._equity_snapshot_count > len(self._equity_snapshots)),
            equity_history_complete_persisted=(eq_ref is not None),
            equity_history_ref=eq_ref,
            diagnostics=diagnostics,
        )
