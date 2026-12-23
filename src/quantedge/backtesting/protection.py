"""Bounded observations of exposure before simulator stop eligibility."""

from collections import deque
from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_FLOOR, Decimal

from quantedge.backtesting.orders import (
    FillRecord,
    InitialProtectionInterval,
    ProtectionDiagnostics,
    SimulatedOrder,
    _ProtectionEnd,
)
from quantedge.portfolio import OrderSide, OrderType
from quantedge.strategies import CandleObservation


@dataclass(slots=True)
class _Exposure:
    fill: FillRecord
    quantity: int
    stop: Decimal
    awaiting_initial: bool = True


def _microseconds(start: datetime, end: datetime) -> int:
    delta = end - start
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


class ProtectionAudit:
    """One pending entry and exposure per instrument, with bounded interval detail."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], tuple[str, Decimal, Decimal, Decimal | None]] = {}
        self._held: dict[tuple[str, str], _Exposure] = {}
        self._recent: deque[InitialProtectionInterval] = deque(maxlen=16)
        self._fills = self._peak_quantity = self._recognition = self._latency = 0
        self._never_protected = self._candles = self._confirmed = self._ambiguous = 0
        self._mae = self._possible_mae = Decimal("0")

    def track_entry(
        self,
        order: SimulatedOrder,
        distance: Decimal,
        *,
        absolute_stop: Decimal | None = None,
        strategy_id: str = "",
    ) -> None:
        self._entries[order.instrument_id, strategy_id] = (
            order.order_id,
            distance,
            order.tick_size,
            absolute_stop,
        )

    def owners(self, name: str) -> tuple[str, ...]:
        return tuple(
            sorted(
                {owner for instrument, owner in (*self._held, *self._entries) if instrument == name}
            )
        )

    def tracks(self, name: str, *, owner_selective: bool = False) -> bool:
        if owner_selective:
            return bool(self.owners(name))
        return (name, "") in self._entries or (name, "") in self._held

    def observe(
        self,
        bar: CandleObservation,
        orders: tuple[SimulatedOrder, ...],
        fills: list[FillRecord],
        *,
        price_evidence: bool,
        processed_at: datetime | None = None,
        share_budget: int | None = None,
        strategy_id: str = "",
    ) -> None:
        name = (bar.instrument_id, strategy_id)
        held = self._held.get(name)
        sells = [fill for fill in fills if fill.side == OrderSide.SELL]
        if held is not None:
            stops = [order for order in orders if order.order_type == OrderType.STOP_MARKET]
            levels = [order.stop_price for order in stops if order.stop_price is not None]
            if levels:
                held.stop = max(held.stop, *levels)
            coverage = (
                max(
                    (
                        order.remaining_quantity
                        for order in stops
                        if order.earliest_executable_time_utc <= bar.bar_open_time_utc
                        and (share_budget is None or share_budget >= order.lot_size)
                    ),
                    default=0,
                )
                if price_evidence
                else 0
            )
            uncovered = max(0, held.quantity - coverage)
            if price_evidence and uncovered == 0 and held.awaiting_initial:
                self._close_interval(
                    held,
                    bar.bar_open_time_utc,
                    "stop_eligible",
                    available=bar.effective_availability_time_utc
                    if processed_at is not None
                    else None,
                    processed=processed_at,
                )
            if price_evidence and uncovered:
                # A partially observed or partly liquidated interval does not locate the low.
                first_exit = min(
                    (fill.fill_time_utc for fill in sells), default=bar.bar_close_time_utc
                )
                points = [bar.open_decimal()]
                if first_exit >= bar.bar_close_time_utc:
                    points.append(bar.close_decimal())
                    points.append(bar.low_decimal())
                possible_low = (
                    min(points) if first_exit == bar.bar_open_time_utc else bar.low_decimal()
                )
                self._record_prices(held, uncovered, min(points), possible_low)
            for fill in sells:
                held.quantity -= fill.quantity
                if held.quantity == 0:
                    if held.awaiting_initial:
                        self._close_interval(held, fill.fill_time_utc, "position_closed")
                    del self._held[name]

        plan = self._entries.get(name)
        for fill in fills:
            if plan is None or fill.side != OrderSide.BUY or fill.order_id != plan[0]:
                continue
            _, distance, tick, absolute_stop = plan
            stop = ((fill.execution_price - distance) / tick).to_integral_value(
                rounding=ROUND_FLOOR
            ) * tick
            held = _Exposure(
                fill, fill.quantity, absolute_stop if absolute_stop is not None else stop
            )
            self._held[name] = held
            del self._entries[name]
            self._fills += 1
            self._peak_quantity = max(self._peak_quantity, fill.quantity)
            self._recognition = max(
                self._recognition,
                _microseconds(
                    fill.fill_time_utc,
                    fill.recognized_at_utc or fill.visible_to_strategy_at_utc,
                ),
            )
            if price_evidence and bar.bar_close_time_utc > fill.fill_time_utc:
                # The close is after entry. The candle's low has no timestamp.
                self._record_prices(held, fill.quantity, bar.close_decimal(), bar.low_decimal())

    def _record_prices(
        self,
        held: _Exposure,
        quantity: int,
        confirmed_low: Decimal,
        possible_low: Decimal,
    ) -> None:
        self._candles += 1
        self._peak_quantity = max(self._peak_quantity, quantity)
        self._confirmed += int(confirmed_low <= held.stop)
        self._ambiguous += int(possible_low <= held.stop < confirmed_low)
        self._mae = max(self._mae, held.fill.execution_price - confirmed_low)
        self._possible_mae = max(self._possible_mae, held.fill.execution_price - possible_low)

    @staticmethod
    def _interval(
        fill: FillRecord,
        at: datetime,
        reason: _ProtectionEnd,
        available: datetime | None = None,
        processed: datetime | None = None,
    ) -> InitialProtectionInterval:
        return InitialProtectionInterval(
            instrument_id=fill.instrument_id,
            entry_fill_id=fill.fill_id,
            entry_quantity=fill.quantity,
            fill_time_utc=fill.fill_time_utc,
            recognized_at_utc=fill.recognized_at_utc or fill.visible_to_strategy_at_utc,
            ended_at_utc=at,
            end_reason=reason,
            opportunity_available_at_utc=available,
            opportunity_processed_at_utc=processed,
        )

    def _close_interval(
        self,
        held: _Exposure,
        at: datetime,
        reason: _ProtectionEnd,
        *,
        available: datetime | None = None,
        processed: datetime | None = None,
    ) -> None:
        fill = held.fill
        held.awaiting_initial = False
        self._latency = max(self._latency, _microseconds(fill.fill_time_utc, at))
        self._never_protected += int(reason != "stop_eligible")
        self._recent.append(self._interval(fill, at, reason, available, processed))

    def finalize(self, at: datetime) -> ProtectionDiagnostics:
        recent = self._recent.copy()
        latency, never_protected = self._latency, self._never_protected
        for name in sorted(self._held):
            held = self._held[name]
            if held.awaiting_initial:
                recent.append(self._interval(held.fill, at, "observation_ended"))
                latency = max(latency, _microseconds(held.fill.fill_time_utc, at))
                never_protected += 1
        return ProtectionDiagnostics(
            entry_fills=self._fills,
            max_unprotected_quantity=self._peak_quantity,
            max_recognition_delay_microseconds=self._recognition,
            max_initial_exposure_microseconds=latency,
            initial_intervals_without_eligible_stop=never_protected,
            unprotected_candles=self._candles,
            confirmed_breach_candles=self._confirmed,
            ambiguous_breach_candles=self._ambiguous,
            max_confirmed_adverse_excursion_inr_per_share=self._mae,
            max_possible_adverse_excursion_inr_per_share=self._possible_mae,
            recent_initial_intervals=tuple(recent),
        )
