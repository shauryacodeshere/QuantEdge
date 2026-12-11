"""Configurable, date-versioned NSE cash-equity transaction cost engine."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.portfolio.contracts import (
    INR_PAISE_QUANTUM,
    FeeScheduleError,
    OrderSide,
    ProductType,
    round_inr,
)


class FeeSourceStatus(StrEnum):
    """Verification status for an equity fee schedule."""

    SYNTHETIC_TEST = "SYNTHETIC_TEST"
    VERIFIED = "VERIFIED"
    UNVERIFIED = "UNVERIFIED"


class FeeAggregationScope(StrEnum):
    """How a fee component aggregates across partial fills or trading days."""

    PER_FILL = "PER_FILL"
    PER_ORDER_CAP = "PER_ORDER_CAP"
    PER_INSTRUMENT_DAY = "PER_INSTRUMENT_DAY"


class FeeComponentType(StrEnum):
    """Statutory and broker fee buckets supported by `TransactionCostEngine`."""

    BROKERAGE = "BROKERAGE"
    STT = "STT"
    EXCHANGE_TXN = "EXCHANGE_TXN"
    SEBI = "SEBI"
    GST = "GST"
    STAMP_DUTY = "STAMP_DUTY"
    DP_CHARGES = "DP_CHARGES"
    ADDITIONAL = "ADDITIONAL"


class FeeScheduleVerification(BaseModel):
    """Audit metadata distinguishing synthetic test schedules from verified exchange circulars."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_name: str = Field(min_length=1)
    status: FeeSourceStatus
    source_document: str = Field(default="synthetic_unverified")
    verified_at_utc: datetime | None = Field(default=None)
    disclaimer: str = Field(
        default=(
            "SYNTHETIC/UNVERIFIED FEE SCHEDULE: placeholder rates for Phase 2C simulation only; "
            "must be verified against official NSE/SEBI/broker schedules before live use."
        )
    )

    @field_validator("verified_at_utc")
    @classmethod
    def _ensure_opt_utc(cls, value: datetime | None) -> datetime | None:
        if value is not None and (value.tzinfo is None or value.utcoffset() is None):
            raise ValueError("verified_at_utc must be timezone-aware UTC.")
        return value.astimezone(UTC) if value is not None else None


class FeeComponentRule(BaseModel):
    """Declarative fee formula supporting percentage, fixed, min/max cap, and aggregation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    component: FeeComponentType
    name: str = Field(min_length=1)
    buy_rate: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    sell_rate: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    fixed_amount: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    min_charge: Decimal | None = Field(default=None, ge=Decimal("0"))
    max_charge: Decimal | None = Field(default=None, ge=Decimal("0"))
    scope: FeeAggregationScope = Field(default=FeeAggregationScope.PER_FILL)
    rounding_quantum: Decimal = Field(default=INR_PAISE_QUANTUM, gt=Decimal("0"))
    apply_on_buy: bool = Field(default=True)
    apply_on_sell: bool = Field(default=True)

    @field_validator("buy_rate", "sell_rate", "fixed_amount", "rounding_quantum")
    @classmethod
    def _finite_req(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("FeeComponentRule decimal fields must be finite.")
        return value

    @field_validator("min_charge", "max_charge")
    @classmethod
    def _finite_opt(cls, value: Decimal | None) -> Decimal | None:
        if value is not None and not value.is_finite():
            raise ValueError("Optional fee bounds must be finite.")
        return value

    @model_validator(mode="after")
    def _validate_bounds(self) -> FeeComponentRule:
        if (
            self.min_charge is not None
            and self.max_charge is not None
            and self.max_charge < self.min_charge
        ):
            raise ValueError("max_charge must be >= min_charge.")
        return self


class ProductFeeMatrix(BaseModel):
    """Complete statutory and brokerage ruleset for one `ProductType` (`DELIVERY`/`INTRADAY`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    product_type: ProductType
    brokerage: FeeComponentRule
    stt: FeeComponentRule
    exchange_txn: FeeComponentRule
    sebi: FeeComponentRule
    stamp_duty: FeeComponentRule
    dp_charges: FeeComponentRule
    gst_rate: Decimal = Field(default=Decimal("0.18"), ge=Decimal("0"), le=Decimal("1"))
    gst_taxable_components: tuple[FeeComponentType, ...] = Field(
        default=(
            FeeComponentType.BROKERAGE,
            FeeComponentType.EXCHANGE_TXN,
            FeeComponentType.SEBI,
            FeeComponentType.DP_CHARGES,
        )
    )
    additional_charges: tuple[FeeComponentRule, ...] = Field(default=())


class EffectiveFeeSchedule(BaseModel):
    """Immutable effective-dated transaction cost schedule with `sha256` digest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    schedule_id: str = Field(min_length=1)
    currency: str = Field(default="INR")
    effective_from: date
    effective_to: date | None = Field(default=None)
    verification: FeeScheduleVerification
    delivery_rules: ProductFeeMatrix
    intraday_rules: ProductFeeMatrix

    @field_validator("currency")
    @classmethod
    def _require_inr(cls, value: str) -> str:
        norm = value.strip().upper()
        if norm != "INR":
            raise ValueError(f"Only INR fee schedules are supported initially, got {value!r}.")
        return norm

    @model_validator(mode="after")
    def _validate_dates_and_products(self) -> EffectiveFeeSchedule:
        if self.effective_to is not None and self.effective_to < self.effective_from:
            raise ValueError("EffectiveFeeSchedule.effective_to must be >= effective_from.")
        if self.delivery_rules.product_type != ProductType.DELIVERY:
            raise ValueError("delivery_rules must have product_type=DELIVERY.")
        if self.intraday_rules.product_type != ProductType.INTRADAY:
            raise ValueError("intraday_rules must have product_type=INTRADAY.")
        return self

    def covers(self, trading_date: date) -> bool:
        """Return True when this fee schedule is effective on `trading_date`."""
        if trading_date < self.effective_from:
            return False
        return not (self.effective_to is not None and trading_date > self.effective_to)

    def rules_for(self, product_type: ProductType) -> ProductFeeMatrix:
        """Return component matrix for `DELIVERY` or `INTRADAY`."""
        return self.delivery_rules if product_type == ProductType.DELIVERY else self.intraday_rules

    def schedule_digest(self) -> str:
        """Compute deterministic SHA-256 digest of fee schedule structure & verification state."""
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class FeeScheduleRegistry:
    """Selects effective fee schedules by date and gates unverified schedules conservatively."""

    def __init__(self, schedules: tuple[EffectiveFeeSchedule, ...] = ()) -> None:
        ordered = sorted(schedules, key=lambda s: (s.effective_from, s.schedule_id))
        for i in range(len(ordered) - 1):
            prev, curr = ordered[i], ordered[i + 1]
            if prev.effective_to is None or prev.effective_to >= curr.effective_from:
                raise FeeScheduleError(
                    f"Overlapping EffectiveFeeSchedule windows: {prev.schedule_id!r} "
                    f"and {curr.schedule_id!r}."
                )
        self._schedules = tuple(ordered)

    def resolve_for_date(
        self,
        trading_date: date,
        *,
        require_verified: bool = False,
    ) -> EffectiveFeeSchedule:
        """Return unique schedule covering `trading_date`, failing closed if absent/unverified."""
        for sched in self._schedules:
            if sched.covers(trading_date):
                if require_verified and sched.verification.status != FeeSourceStatus.VERIFIED:
                    raise FeeScheduleError(
                        f"FeeSchedule {sched.schedule_id!r} has status "
                        f"{sched.verification.status.value!r}; VERIFIED required for "
                        "authoritative backtesting."
                    )
                if require_verified and (
                    sched.verification.verified_at_utc is None
                    or sched.verification.source_document
                    in {"synthetic_unverified", "SYNTHETIC_NON_AUTHORITATIVE", ""}
                ):
                    raise FeeScheduleError("Verified fee schedules require dated source evidence.")
                return sched
        raise FeeScheduleError(
            f"No EffectiveFeeSchedule covers trading_date {trading_date.isoformat()}."
        )


class TransactionCostBreakdown(BaseModel):
    """Immutable itemized transaction charges for a simulated fill (excludes price slippage)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    fee_schedule_id: str = Field(min_length=1)
    fee_schedule_digest: str = Field(min_length=64, max_length=64)
    product_type: ProductType
    brokerage: Decimal = Field(ge=Decimal("0"))
    stt: Decimal = Field(ge=Decimal("0"))
    exchange_charges: Decimal = Field(ge=Decimal("0"))
    sebi_charges: Decimal = Field(ge=Decimal("0"))
    gst: Decimal = Field(ge=Decimal("0"))
    stamp_duty: Decimal = Field(ge=Decimal("0"))
    dp_charges: Decimal = Field(ge=Decimal("0"))
    additional_charges: Decimal = Field(ge=Decimal("0"))
    total_cost: Decimal = Field(ge=Decimal("0"))
    slippage_attribution_only: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    slippage_note: str = Field(
        default="Slippage is embedded in fill execution_price and is NOT deducted from cash."
    )

    @model_validator(mode="after")
    def _validate_sum(self) -> TransactionCostBreakdown:
        expected = round_inr(
            self.brokerage
            + self.stt
            + self.exchange_charges
            + self.sebi_charges
            + self.gst
            + self.stamp_duty
            + self.dp_charges
            + self.additional_charges
        )
        if self.total_cost != expected:
            raise ValueError(
                f"TransactionCostBreakdown.total_cost ({self.total_cost}) != component sum "
                f"({expected})."
            )
        return self


def _evaluate_rule_raw(
    rule: FeeComponentRule,
    *,
    notional: Decimal,
    side: OrderSide,
    already_accrued_scope: Decimal | None = None,
) -> tuple[Decimal, Decimal]:
    """Compute `(charge_delta, new_scope_accrual)` without mutating external state."""
    if side == OrderSide.BUY and not rule.apply_on_buy:
        return Decimal("0.00"), already_accrued_scope or Decimal("0.00")
    if side == OrderSide.SELL and not rule.apply_on_sell:
        return Decimal("0.00"), already_accrued_scope or Decimal("0.00")

    rate = rule.buy_rate if side == OrderSide.BUY else rule.sell_rate
    raw = notional * rate + rule.fixed_amount
    if rule.min_charge is not None and raw > Decimal("0") and raw < rule.min_charge:
        raw = rule.min_charge

    if rule.scope == FeeAggregationScope.PER_INSTRUMENT_DAY:
        if already_accrued_scope is not None and already_accrued_scope > Decimal("0"):
            return Decimal("0.00"), already_accrued_scope
        if rule.max_charge is not None and raw > rule.max_charge:
            raw = rule.max_charge
        rounded = raw.quantize(rule.rounding_quantum, rounding=ROUND_HALF_UP)
        return rounded, rounded

    if rule.scope == FeeAggregationScope.PER_ORDER_CAP:
        prev = already_accrued_scope or Decimal("0.00")
        rounded_piece = raw.quantize(rule.rounding_quantum, rounding=ROUND_HALF_UP)
        combined = prev + rounded_piece
        if rule.max_charge is not None and combined > rule.max_charge:
            combined = rule.max_charge
        delta = max(Decimal("0.00"), combined - prev)
        return round_inr(delta, rule.rounding_quantum), combined

    # PER_FILL
    if rule.max_charge is not None and raw > rule.max_charge:
        raw = rule.max_charge
    rounded = raw.quantize(rule.rounding_quantum, rounding=ROUND_HALF_UP)
    return rounded, rounded


class _CostEngineSnapshot(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    order_scope_accruals: dict[tuple[str, str], Decimal]
    day_scope_accruals: dict[tuple[str, date, str, str], Decimal]


class TransactionCostEngine:
    """Stateful incremental fee calculator supporting rollback and partial-fill caps."""

    def __init__(
        self,
        *,
        registry: FeeScheduleRegistry,
        require_verified: bool = False,
    ) -> None:
        self._registry = registry
        self._require_verified = require_verified
        self._order_accruals: dict[tuple[str, str], Decimal] = {}
        self._day_accruals: dict[tuple[str, date, str, str], Decimal] = {}
        self._committed_fill_ids: set[str] = set()

    @property
    def registry(self) -> FeeScheduleRegistry:
        """Return underlying `FeeScheduleRegistry`."""
        return self._registry

    def snapshot_state(self) -> dict[str, Any]:
        """Return shallow copy of internal accruals for atomic transaction rollback."""
        return {
            "order_accruals": dict(self._order_accruals),
            "day_accruals": dict(self._day_accruals),
            "committed_fill_ids": set(self._committed_fill_ids),
        }

    def restore_state(self, snapshot: dict[str, Any]) -> None:
        """Restore previously snapshotted fee accruals upon atomic fill rollback."""
        self._order_accruals = dict(snapshot["order_accruals"])
        self._day_accruals = dict(snapshot["day_accruals"])
        self._committed_fill_ids = set(snapshot["committed_fill_ids"])

    def compute_fill_cost(
        self,
        *,
        order_id: str,
        instrument_id: str,
        trading_date: date,
        side: OrderSide,
        product_type: ProductType,
        gross_notional: Decimal,
        slippage_attribution: Decimal = Decimal("0"),
        fill_id: str | None = None,
        commit: bool = True,
    ) -> TransactionCostBreakdown:
        """Calculate incremental itemized transaction costs for a single simulated fill.

        Notes:
        - `PER_ORDER_CAP` accumulates across partial fills for `order_id`.
        - `PER_INSTRUMENT_DAY` charges at most once per `(instrument_id, trading_date,
          product_type, rule.name)` across eligible sides (e.g. DP charges once per sell day).
        - Committed fills supplying `fill_id` reject duplicates fail-closed unless rolled back.
        """
        if commit and fill_id is not None and fill_id in self._committed_fill_ids:
            raise FeeScheduleError(
                f"Duplicate committed fee calculation rejected for fill_id {fill_id!r}."
            )
        sched = self._registry.resolve_for_date(
            trading_date, require_verified=self._require_verified
        )
        matrix = sched.rules_for(product_type)
        next_order_accruals: dict[tuple[str, str], Decimal] = {}
        next_day_accruals: dict[tuple[str, date, str, str], Decimal] = {}

        def _eval(rule: FeeComponentRule) -> Decimal:
            if rule.scope == FeeAggregationScope.PER_ORDER_CAP:
                o_key = (order_id, rule.name)
                prev = next_order_accruals.get(o_key, self._order_accruals.get(o_key, Decimal("0")))
                delta, new_acc = _evaluate_rule_raw(
                    rule, notional=gross_notional, side=side, already_accrued_scope=prev
                )
                next_order_accruals[o_key] = new_acc
                return delta
            if rule.scope == FeeAggregationScope.PER_INSTRUMENT_DAY:
                d_key = (instrument_id, trading_date, product_type.value, rule.name)
                prev = next_day_accruals.get(d_key, self._day_accruals.get(d_key, Decimal("0")))
                delta, new_acc = _evaluate_rule_raw(
                    rule, notional=gross_notional, side=side, already_accrued_scope=prev
                )
                next_day_accruals[d_key] = new_acc
                return delta
            delta, _ = _evaluate_rule_raw(rule, notional=gross_notional, side=side)
            return delta

        brokerage = _eval(matrix.brokerage)
        stt = _eval(matrix.stt)
        exchange_txn = _eval(matrix.exchange_txn)
        sebi = _eval(matrix.sebi)
        stamp_duty = _eval(matrix.stamp_duty)
        dp_charges = _eval(matrix.dp_charges)
        extra_total = Decimal("0.00")
        for extra_rule in matrix.additional_charges:
            extra_total += _eval(extra_rule)
        extra_total = round_inr(extra_total)

        taxable_map: dict[FeeComponentType, Decimal] = {
            FeeComponentType.BROKERAGE: brokerage,
            FeeComponentType.STT: stt,
            FeeComponentType.EXCHANGE_TXN: exchange_txn,
            FeeComponentType.SEBI: sebi,
            FeeComponentType.STAMP_DUTY: stamp_duty,
            FeeComponentType.DP_CHARGES: dp_charges,
            FeeComponentType.ADDITIONAL: extra_total,
        }
        gst_base = sum(
            (taxable_map[comp] for comp in matrix.gst_taxable_components),
            Decimal("0.00"),
        )
        gst = round_inr(gst_base * matrix.gst_rate)
        total = round_inr(
            brokerage + stt + exchange_txn + sebi + gst + stamp_duty + dp_charges + extra_total
        )

        if commit:
            self._order_accruals.update(next_order_accruals)
            self._day_accruals.update(next_day_accruals)
            if fill_id is not None:
                self._committed_fill_ids.add(fill_id)

        return TransactionCostBreakdown(
            fee_schedule_id=sched.schedule_id,
            fee_schedule_digest=sched.schedule_digest(),
            product_type=product_type,
            brokerage=brokerage,
            stt=stt,
            exchange_charges=exchange_txn,
            sebi_charges=sebi,
            gst=gst,
            stamp_duty=stamp_duty,
            dp_charges=dp_charges,
            additional_charges=extra_total,
            total_cost=total,
            slippage_attribution_only=slippage_attribution,
        )

    def estimate_max_buy_fee(
        self,
        *,
        instrument_id: str,
        trading_date: date,
        product_type: ProductType,
        max_notional: Decimal,
    ) -> Decimal:
        """Compute conservative buy-side fee reserve without mutating committed accruals."""
        breakdown = self.compute_fill_cost(
            order_id="__reserve_estimate__",
            instrument_id=instrument_id,
            trading_date=trading_date,
            side=OrderSide.BUY,
            product_type=product_type,
            gross_notional=max_notional,
            commit=False,
        )
        return breakdown.total_cost


def build_synthetic_nse_equity_fee_schedule(
    *,
    schedule_id: str = "synthetic_nse_cm_2025_v1",
    effective_from: date = date(2020, 1, 1),
    effective_to: date | None = None,
    status: FeeSourceStatus = FeeSourceStatus.SYNTHETIC_TEST,
    brokerage_cap: Decimal = Decimal("20.00"),
    dp_charge_per_sell_day: Decimal = Decimal("15.00"),
) -> EffectiveFeeSchedule:
    """Build a clearly tagged non-authoritative synthetic NSE fee schedule for tests."""
    if status == FeeSourceStatus.VERIFIED:
        raise FeeScheduleError("A synthetic fee preset cannot supply VERIFIED rates.")
    deliv_brok = FeeComponentRule(
        component=FeeComponentType.BROKERAGE,
        name="synthetic_delivery_brokerage",
        buy_rate=Decimal("0.0003"),
        sell_rate=Decimal("0.0003"),
        max_charge=brokerage_cap,
        scope=FeeAggregationScope.PER_ORDER_CAP,
    )
    deliv_stt = FeeComponentRule(
        component=FeeComponentType.STT,
        name="synthetic_delivery_stt",
        buy_rate=Decimal("0.001"),
        sell_rate=Decimal("0.001"),
        rounding_quantum=Decimal("1"),
    )
    deliv_exch = FeeComponentRule(
        component=FeeComponentType.EXCHANGE_TXN,
        name="synthetic_nse_txn",
        buy_rate=Decimal("0.0000325"),
        sell_rate=Decimal("0.0000325"),
    )
    deliv_sebi = FeeComponentRule(
        component=FeeComponentType.SEBI,
        name="synthetic_sebi",
        buy_rate=Decimal("0.000001"),
        sell_rate=Decimal("0.000001"),
    )
    deliv_stamp = FeeComponentRule(
        component=FeeComponentType.STAMP_DUTY,
        name="synthetic_delivery_stamp",
        buy_rate=Decimal("0.00015"),
        sell_rate=Decimal("0"),
        apply_on_sell=False,
        rounding_quantum=Decimal("1"),
    )
    deliv_dp = FeeComponentRule(
        component=FeeComponentType.DP_CHARGES,
        name="synthetic_dp_charge",
        fixed_amount=dp_charge_per_sell_day,
        apply_on_buy=False,
        apply_on_sell=True,
        scope=FeeAggregationScope.PER_INSTRUMENT_DAY,
    )

    intra_brok = FeeComponentRule(
        component=FeeComponentType.BROKERAGE,
        name="synthetic_intraday_brokerage",
        buy_rate=Decimal("0.0003"),
        sell_rate=Decimal("0.0003"),
        max_charge=brokerage_cap,
        scope=FeeAggregationScope.PER_ORDER_CAP,
    )
    intra_stt = FeeComponentRule(
        component=FeeComponentType.STT,
        name="synthetic_intraday_stt",
        buy_rate=Decimal("0"),
        sell_rate=Decimal("0.00025"),
        apply_on_buy=False,
        rounding_quantum=Decimal("1"),
    )
    intra_stamp = FeeComponentRule(
        component=FeeComponentType.STAMP_DUTY,
        name="synthetic_intraday_stamp",
        buy_rate=Decimal("0.00003"),
        sell_rate=Decimal("0"),
        apply_on_sell=False,
        rounding_quantum=Decimal("1"),
    )
    no_dp = FeeComponentRule(
        component=FeeComponentType.DP_CHARGES,
        name="no_intraday_dp",
        apply_on_buy=False,
        apply_on_sell=False,
    )

    return EffectiveFeeSchedule(
        schedule_id=schedule_id,
        effective_from=effective_from,
        effective_to=effective_to,
        verification=FeeScheduleVerification(
            source_name="synthetic_phase2c_fixture",
            status=status,
            source_document="SYNTHETIC_NON_AUTHORITATIVE",
        ),
        delivery_rules=ProductFeeMatrix(
            product_type=ProductType.DELIVERY,
            brokerage=deliv_brok,
            stt=deliv_stt,
            exchange_txn=deliv_exch,
            sebi=deliv_sebi,
            stamp_duty=deliv_stamp,
            dp_charges=deliv_dp,
        ),
        intraday_rules=ProductFeeMatrix(
            product_type=ProductType.INTRADAY,
            brokerage=intra_brok,
            stt=intra_stt,
            exchange_txn=deliv_exch,
            sebi=deliv_sebi,
            stamp_duty=intra_stamp,
            dp_charges=no_dp,
        ),
    )
