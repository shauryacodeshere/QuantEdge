"""Bar-level volume participation limits and shared multi-order liquidity allocation."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import ROUND_FLOOR, Decimal
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class OrderPriorityPolicy(StrEnum):
    """Deterministic ordering policy when multiple orders compete within one candle."""

    FIFO_SUBMISSION = "FIFO_SUBMISSION"


class LiquidityPolicy(BaseModel):
    """Explicit bar-volume participation policy (not historical L2 order-book depth)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_volume_participation: Decimal = Field(
        default=Decimal("0.10"),
        gt=Decimal("0"),
        le=Decimal("1"),
    )
    allow_zero_volume_fills: Literal[False] = False
    respect_lot_size: bool = Field(default=True)
    order_priority: OrderPriorityPolicy = Field(default=OrderPriorityPolicy.FIFO_SUBMISSION)

    @field_validator("max_volume_participation")
    @classmethod
    def _validate_participation(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("max_volume_participation must be finite.")
        return value


class LiquidityAllocation(BaseModel):
    """Immutable outcome of requesting fill shares from a bar's liquidity budget."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    allocated_quantity: int = Field(ge=0)
    is_partial: bool
    liquidity_constrained: bool
    bar_budget_before: int = Field(ge=0)
    bar_budget_remaining: int = Field(ge=0)


def compute_bar_share_budget(
    *,
    bar_volume: int | None,
    is_complete: bool,
    policy: LiquidityPolicy,
) -> int:
    """Compute maximum total shares executable across all orders inside a single bar."""
    if not is_complete or bar_volume is None or bar_volume <= 0:
        return 0
    return int(
        (Decimal(bar_volume) * policy.max_volume_participation).to_integral_value(
            rounding=ROUND_FLOOR
        )
    )


class BarLiquidityAllocator:
    """Tracks and decrements shared per-`(instrument_id, bar)` volume budgets across orders."""

    def __init__(self, policy: LiquidityPolicy) -> None:
        self._policy = policy
        self._remaining_budgets: dict[tuple[str, datetime], int] = {}

    @property
    def policy(self) -> LiquidityPolicy:
        """Return configured `LiquidityPolicy`."""
        return self._policy

    def remaining_budget(
        self,
        *,
        instrument_id: str,
        bar_open_time_utc: datetime,
        bar_volume: int | None,
        is_complete: bool,
    ) -> int:
        """Return currently available share budget for `(instrument_id, bar_open_time_utc)`."""
        key = (instrument_id, bar_open_time_utc.astimezone(UTC))
        if key not in self._remaining_budgets:
            self._remaining_budgets[key] = compute_bar_share_budget(
                bar_volume=bar_volume,
                is_complete=is_complete,
                policy=self._policy,
            )
        return self._remaining_budgets[key]

    def allocate(
        self,
        *,
        instrument_id: str,
        bar_open_time_utc: datetime,
        bar_volume: int | None,
        is_complete: bool,
        desired_quantity: int,
        lot_size: int = 1,
    ) -> LiquidityAllocation:
        """Allocate up to `desired_quantity` shares without double-counting bar volume."""
        if desired_quantity <= 0:
            raise ValueError("desired_quantity must be positive.")
        if lot_size <= 0:
            raise ValueError("lot_size must be positive.")

        key = (instrument_id, bar_open_time_utc.astimezone(UTC))
        budget_before = self.remaining_budget(
            instrument_id=instrument_id,
            bar_open_time_utc=bar_open_time_utc,
            bar_volume=bar_volume,
            is_complete=is_complete,
        )
        raw_alloc = min(desired_quantity, budget_before)
        if self._policy.respect_lot_size and lot_size > 1:
            allocated = (raw_alloc // lot_size) * lot_size
        else:
            allocated = raw_alloc

        budget_remaining = budget_before - allocated
        self._remaining_budgets[key] = budget_remaining
        return LiquidityAllocation(
            allocated_quantity=allocated,
            is_partial=0 < allocated < desired_quantity,
            liquidity_constrained=allocated < desired_quantity,
            bar_budget_before=budget_before,
            bar_budget_remaining=budget_remaining,
        )

    def restore_budget(
        self,
        *,
        instrument_id: str,
        bar_open_time_utc: datetime,
        budget_remaining: int,
    ) -> None:
        """Restore remaining bar liquidity shares if an atomic fill commit rolls back."""
        if budget_remaining < 0:
            raise ValueError("budget_remaining cannot be negative.")
        self._remaining_budgets[(instrument_id, bar_open_time_utc.astimezone(UTC))] = (
            budget_remaining
        )
