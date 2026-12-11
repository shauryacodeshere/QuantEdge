"""Decimal-exact slippage models and NSE tick-size rounding helpers."""

from __future__ import annotations

from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, field_validator

from quantedge.backtesting.orders import OrderExecutionError
from quantedge.portfolio import OrderSide


def is_price_aligned_to_tick(price: Decimal, tick_size: Decimal) -> bool:
    """Return True if positive finite `price` is an exact multiple of `tick_size`."""
    if not price.is_finite() or not tick_size.is_finite():
        return False
    if price <= Decimal("0") or tick_size <= Decimal("0"):
        return False
    return (price % tick_size) == Decimal("0")


def align_price_to_tick(
    price: Decimal,
    tick_size: Decimal,
    side: OrderSide,
) -> Decimal:
    """Round `price` conservatively onto `tick_size` grid (`BUY` up, `SELL` down)."""
    if not price.is_finite() or price <= Decimal("0"):
        raise OrderExecutionError(f"Price must be finite and positive, got {price!r}.")
    if not tick_size.is_finite() or tick_size <= Decimal("0"):
        raise OrderExecutionError(f"tick_size must be finite and positive, got {tick_size!r}.")
    rounding = ROUND_CEILING if side == OrderSide.BUY else ROUND_FLOOR
    units = (price / tick_size).to_integral_value(rounding=rounding)
    if units <= Decimal("0"):
        units = Decimal("1")
    return units * tick_size


def _clamp_to_limit(
    execution_price: Decimal,
    *,
    side: OrderSide,
    limit_price: Decimal | None,
) -> Decimal:
    if limit_price is None:
        return execution_price
    if side == OrderSide.BUY:
        return min(execution_price, limit_price)
    return max(execution_price, limit_price)


class SlippageQuote(BaseModel):
    """Immutable result of applying a slippage model to a fill reference price."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    reference_price: Decimal
    execution_price: Decimal
    slippage_per_share: Decimal

    @field_validator("reference_price", "execution_price")
    @classmethod
    def _validate_positive(cls, value: Decimal) -> Decimal:
        if not value.is_finite() or value <= Decimal("0"):
            raise ValueError("SlippageQuote prices must be finite and positive.")
        return value

    @field_validator("slippage_per_share")
    @classmethod
    def _validate_non_negative(cls, value: Decimal) -> Decimal:
        if not value.is_finite() or value < Decimal("0"):
            raise ValueError("slippage_per_share must be finite and >= 0.")
        return value


@runtime_checkable
class SlippageModel(Protocol):
    """Provider-independent slippage calculation contract."""

    def apply(
        self,
        *,
        reference_price: Decimal,
        side: OrderSide,
        tick_size: Decimal,
        limit_price: Decimal | None = None,
    ) -> SlippageQuote:
        """Compute adverse tick-aligned execution price bounded by optional `limit_price`."""


class ZeroSlippageModel(BaseModel):
    """Zero-slippage baseline enforcing tick alignment and limit bounds."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    def apply(
        self,
        *,
        reference_price: Decimal,
        side: OrderSide,
        tick_size: Decimal,
        limit_price: Decimal | None = None,
    ) -> SlippageQuote:
        """Return tick-aligned reference price clamped to optional `limit_price`."""
        aligned = align_price_to_tick(reference_price, tick_size, side)
        bounded = _clamp_to_limit(aligned, side=side, limit_price=limit_price)
        return SlippageQuote(
            reference_price=reference_price,
            execution_price=bounded,
            slippage_per_share=abs(bounded - reference_price),
        )


class FixedBpsSlippageModel(BaseModel):
    """Adverse fixed basis-point slippage model (`BUY` higher, `SELL` lower)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    bps: Decimal = Field(ge=Decimal("0"), lt=Decimal("10000"))

    @field_validator("bps")
    @classmethod
    def _validate_bps(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("bps must be finite.")
        return value

    def apply(
        self,
        *,
        reference_price: Decimal,
        side: OrderSide,
        tick_size: Decimal,
        limit_price: Decimal | None = None,
    ) -> SlippageQuote:
        """Apply adverse `bps` impact, align adversarially to tick, and clamp to `limit_price`."""
        factor = self.bps / Decimal("10000")
        raw = (
            reference_price * (Decimal("1") + factor)
            if side == OrderSide.BUY
            else reference_price * (Decimal("1") - factor)
        )
        aligned = align_price_to_tick(raw, tick_size, side)
        bounded = _clamp_to_limit(aligned, side=side, limit_price=limit_price)
        return SlippageQuote(
            reference_price=reference_price,
            execution_price=bounded,
            slippage_per_share=abs(bounded - reference_price),
        )


class TickBasedSlippageModel(BaseModel):
    """Adverse whole-tick slippage model (`BUY` +N ticks, `SELL` -N ticks)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    ticks: int = Field(ge=0)

    def apply(
        self,
        *,
        reference_price: Decimal,
        side: OrderSide,
        tick_size: Decimal,
        limit_price: Decimal | None = None,
    ) -> SlippageQuote:
        """Shift reference price adversely by `ticks * tick_size` and clamp to `limit_price`."""
        if not reference_price.is_finite() or reference_price <= Decimal("0"):
            raise OrderExecutionError(
                f"reference_price must be finite and positive, got {reference_price!r}."
            )
        if not tick_size.is_finite() or tick_size <= Decimal("0"):
            raise OrderExecutionError(f"tick_size must be finite and positive, got {tick_size!r}.")
        delta = tick_size * Decimal(self.ticks)
        raw = reference_price + delta if side == OrderSide.BUY else reference_price - delta
        if raw <= Decimal("0"):
            raw = tick_size
        aligned = align_price_to_tick(raw, tick_size, side)
        bounded = _clamp_to_limit(aligned, side=side, limit_price=limit_price)
        return SlippageQuote(
            reference_price=reference_price,
            execution_price=bounded,
            slippage_per_share=abs(bounded - reference_price),
        )
