"""Deterministic auditable INR cash ledger with order reservations and settlement rules."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from quantedge.portfolio.contracts import (
    INR_CURRENCY,
    InsufficientCashError,
    PortfolioReconciliationError,
    ProductType,
    SaleProceedsAvailabilityMode,
    SettlementVerificationStatus,
    round_inr,
)


class CashEntryType(StrEnum):
    """Canonical cash-ledger event types preserving exact reconciliation."""

    INITIAL_CAPITAL = "INITIAL_CAPITAL"
    RESERVE_BUY = "RESERVE_BUY"
    ADJUST_BUY_RESERVATION = "ADJUST_BUY_RESERVATION"
    RELEASE_BUY_RESERVATION = "RELEASE_BUY_RESERVATION"
    BUY_SETTLEMENT = "BUY_SETTLEMENT"
    SELL_PROCEEDS_CREDIT = "SELL_PROCEEDS_CREDIT"
    TRANSACTION_COST = "TRANSACTION_COST"
    SETTLEMENT_RELEASE = "SETTLEMENT_RELEASE"


class SettlementPolicy(BaseModel):
    """Explicit versioned research abstraction for sale-proceeds settlement availability."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = Field(default="1.0.0", min_length=1)
    policy_id: str = Field(default="synthetic_nse_t1_settlement", min_length=1)
    settlement_cycle: str = Field(default="T+1_RESEARCH", min_length=1)
    verification_status: SettlementVerificationStatus = Field(
        default=SettlementVerificationStatus.SYNTHETIC_TEST
    )
    effective_from: date | None = Field(default=None)
    effective_to: date | None = Field(default=None)
    source_document: str = Field(default="synthetic_unverified")
    sale_proceeds_mode: SaleProceedsAvailabilityMode = Field(
        default=SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED
    )
    settlement_lag_trading_days: int = Field(default=1, ge=0, le=5)
    research_abstraction_note: str = Field(
        default=(
            "Research cash/settlement abstraction: models restricted T+N delivery sale proceeds "
            "and pre-trade buy cash reservations rather than a full exchange clearing/EPI ledger."
        )
    )

    @model_validator(mode="after")
    def _validate_effective_dates(self) -> SettlementPolicy:
        if (
            self.effective_from is not None
            and self.effective_to is not None
            and self.effective_to < self.effective_from
        ):
            raise ValueError("SettlementPolicy.effective_to must be >= effective_from.")
        return self

    def covers(self, trading_date: date) -> bool:
        """Return True when this settlement policy covers `trading_date`."""
        if self.effective_from is not None and trading_date < self.effective_from:
            return False
        return not (self.effective_to is not None and trading_date > self.effective_to)


class SettlementCalendar:
    """Explicit clearing/settlement business-day calendar separate from equity trading bars."""

    def __init__(
        self,
        *,
        calendar_id: str,
        verification_status: SettlementVerificationStatus,
        settlement_business_dates: set[date] | frozenset[date],
        covered_dates: set[date] | frozenset[date] | None = None,
        settlement_holidays: set[date] | frozenset[date] = frozenset(),
    ) -> None:
        if not calendar_id.strip():
            raise ValueError("calendar_id must not be blank.")
        self.calendar_id = calendar_id.strip()
        self.verification_status = verification_status
        self._settlement_holidays = frozenset(settlement_holidays)
        self._business_dates = frozenset(settlement_business_dates) - self._settlement_holidays
        if covered_dates is not None:
            self._covered_dates = frozenset(covered_dates) | self._business_dates
        else:
            self._covered_dates = frozenset(self._business_dates) | self._settlement_holidays

    @classmethod
    def from_date_range(
        cls,
        *,
        calendar_id: str,
        verification_status: SettlementVerificationStatus,
        start_date: date,
        end_date: date,
        settlement_holidays: set[date] | frozenset[date] = frozenset(),
        special_working_saturdays: set[date] | frozenset[date] = frozenset(),
    ) -> SettlementCalendar:
        """Build an explicit day-by-day settlement calendar over `[start_date, end_date]`."""
        if end_date < start_date:
            raise ValueError("SettlementCalendar end_date must be >= start_date.")
        covered: set[date] = set()
        biz: set[date] = set()
        cur = start_date
        while cur <= end_date:
            covered.add(cur)
            is_weekend = cur.weekday() >= 5 and cur not in special_working_saturdays
            if not is_weekend and cur not in settlement_holidays:
                biz.add(cur)
            cur += timedelta(days=1)
        return cls(
            calendar_id=calendar_id,
            verification_status=verification_status,
            settlement_business_dates=biz,
            covered_dates=covered,
            settlement_holidays=settlement_holidays,
        )

    def identity_payload(self) -> dict[str, object]:
        """Return deterministic clearing-calendar evidence for accounting fingerprints."""
        return {
            "calendar_id": self.calendar_id,
            "verification_status": self.verification_status.value,
            "covered_dates": sorted(d.isoformat() for d in self._covered_dates),
            "business_dates": sorted(d.isoformat() for d in self._business_dates),
        }

    def is_covered(self, target_date: date) -> bool:
        """Return True when settlement calendar explicitly covers `target_date`."""
        return target_date in self._covered_dates

    def is_settlement_business_day(self, target_date: date) -> bool:
        """Return True iff `target_date` is covered and is a valid settlement business day."""
        if target_date not in self._covered_dates:
            raise PortfolioReconciliationError(
                f"SettlementCalendar {self.calendar_id!r} lacks explicit coverage for "
                f"{target_date.isoformat()}."
            )
        return target_date in self._business_dates

    def count_settlement_business_days(self, *, start_exclusive: date, end_inclusive: date) -> int:
        """Count verified settlement business days in `(start_exclusive, end_inclusive]`."""
        if end_inclusive <= start_exclusive:
            return 0
        count = 0
        cur = start_exclusive + timedelta(days=1)
        while cur <= end_inclusive:
            if self.is_settlement_business_day(cur):
                count += 1
            cur += timedelta(days=1)
        return count


class _UnsettledTranche(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    tranche_id: str
    origin_trading_date: date
    last_evaluated_date: date
    remaining_trading_days: int = Field(ge=1)
    amount: Decimal = Field(gt=Decimal("0"))


class CashLedgerEntry(BaseModel):
    """Immutable single cash ledger mutation event."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    entry_sequence: int = Field(ge=1)
    entry_id: str = Field(min_length=8)
    timestamp_utc: datetime
    entry_type: CashEntryType
    amount_delta: Decimal
    reserved_delta: Decimal
    unsettled_delta: Decimal
    cash_balance_after: Decimal = Field(ge=Decimal("0"))
    reserved_cash_after: Decimal = Field(ge=Decimal("0"))
    unsettled_cash_after: Decimal = Field(ge=Decimal("0"))
    available_cash_after: Decimal = Field(ge=Decimal("0"))
    order_id: str | None = Field(default=None)
    fill_id: str | None = Field(default=None)
    instrument_id: str | None = Field(default=None)
    note: str = Field(default="")

    @field_validator("timestamp_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("CashLedgerEntry.timestamp_utc must be timezone-aware UTC.")
        return value.astimezone(UTC)

    @field_validator(
        "amount_delta",
        "reserved_delta",
        "unsettled_delta",
        "cash_balance_after",
        "reserved_cash_after",
        "unsettled_cash_after",
        "available_cash_after",
    )
    @classmethod
    def _finite_dec(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("CashLedgerEntry decimals must be finite.")
        return value

    @model_validator(mode="after")
    def _validate_balances(self) -> CashLedgerEntry:
        expected_avail = (
            self.cash_balance_after - self.reserved_cash_after - self.unsettled_cash_after
        )
        if self.available_cash_after != expected_avail:
            raise ValueError(
                f"available_cash_after ({self.available_cash_after}) "
                f"!= expected ({expected_avail})."
            )
        return self


class CashLedger:
    """Auditable long-only INR cash ledger prohibiting overdrafts and negative free cash."""

    def __init__(
        self,
        *,
        initial_capital: Decimal,
        opened_at_utc: datetime,
        settlement_policy: SettlementPolicy | None = None,
        currency: str = INR_CURRENCY,
    ) -> None:
        if currency != INR_CURRENCY:
            raise ValueError(f"Only INR currency supported initially, got {currency!r}.")
        if not initial_capital.is_finite() or initial_capital < Decimal("0"):
            raise ValueError(f"initial_capital must be finite and >= 0, got {initial_capital!r}.")
        if opened_at_utc.tzinfo is None or opened_at_utc.utcoffset() is None:
            raise ValueError("opened_at_utc must be timezone-aware UTC.")

        self._currency = currency
        self._initial_capital = round_inr(initial_capital)
        self._settlement_policy = settlement_policy or SettlementPolicy()
        self._total_cash = self._initial_capital
        self._reserved_cash = Decimal("0.00")
        self._unsettled_cash = Decimal("0.00")
        self._buy_reservations: dict[str, Decimal] = {}
        self._unsettled_tranches: list[_UnsettledTranche] = []
        self._last_settled_trading_date: date | None = None
        self._entries: list[CashLedgerEntry] = []
        self._tranche_seq = 0
        self._cumulative_transaction_costs = Decimal("0.00")

        self._append_entry(
            timestamp_utc=opened_at_utc.astimezone(UTC),
            entry_type=CashEntryType.INITIAL_CAPITAL,
            amount_delta=self._initial_capital,
            reserved_delta=Decimal("0.00"),
            unsettled_delta=Decimal("0.00"),
            note="Initial portfolio capital allocation",
        )

    @property
    def currency(self) -> str:
        """Return portfolio base currency (`INR`)."""
        return self._currency

    @property
    def initial_capital(self) -> Decimal:
        """Return opening capital."""
        return self._initial_capital

    @property
    def total_cash(self) -> Decimal:
        """Return total ledger cash (settled available + reserved + unsettled sale proceeds)."""
        return self._total_cash

    @property
    def reserved_cash(self) -> Decimal:
        """Return total cash reserved by active open/pending BUY orders."""
        return self._reserved_cash

    @property
    def unsettled_cash(self) -> Decimal:
        """Return restricted delivery sale proceeds awaiting settlement."""
        return self._unsettled_cash

    @property
    def available_cash(self) -> Decimal:
        """Return free settled cash usable for new BUY reservations or fees."""
        return self._total_cash - self._reserved_cash - self._unsettled_cash

    @property
    def cumulative_transaction_costs(self) -> Decimal:
        """Return cumulative transaction costs deducted through the cash ledger."""
        return self._cumulative_transaction_costs

    @property
    def entries(self) -> tuple[CashLedgerEntry, ...]:
        """Return immutable ordered cash ledger audit entries."""
        return tuple(self._entries)

    def reserved_for_order(self, order_id: str) -> Decimal:
        """Return cash currently reserved for `order_id`."""
        return self._buy_reservations.get(order_id, Decimal("0.00"))

    def snapshot_state(self) -> dict[str, Any]:
        """Capture lightweight internal snapshot for atomic rollback."""
        return {
            "total_cash": self._total_cash,
            "reserved_cash": self._reserved_cash,
            "unsettled_cash": self._unsettled_cash,
            "buy_reservations": dict(self._buy_reservations),
            "unsettled_tranches": list(self._unsettled_tranches),
            "last_settled_trading_date": self._last_settled_trading_date,
            "entries_len": len(self._entries),
            "tranche_seq": self._tranche_seq,
            "cumulative_transaction_costs": self._cumulative_transaction_costs,
        }

    def restore_state(self, snapshot: dict[str, Any]) -> None:
        """Restore cash ledger identically on failed atomic transaction."""
        self._total_cash = snapshot["total_cash"]
        self._reserved_cash = snapshot["reserved_cash"]
        self._unsettled_cash = snapshot["unsettled_cash"]
        self._buy_reservations = dict(snapshot["buy_reservations"])
        self._unsettled_tranches = list(snapshot["unsettled_tranches"])
        self._last_settled_trading_date = snapshot["last_settled_trading_date"]
        del self._entries[snapshot["entries_len"] :]
        self._tranche_seq = snapshot["tranche_seq"]
        self._cumulative_transaction_costs = snapshot["cumulative_transaction_costs"]

    def _assert_invariants(self) -> None:
        if self._total_cash < Decimal("0.00"):
            raise PortfolioReconciliationError(f"Negative total_cash: {self._total_cash}")
        if self._reserved_cash < Decimal("0.00"):
            raise PortfolioReconciliationError(f"Negative reserved_cash: {self._reserved_cash}")
        if self._unsettled_cash < Decimal("0.00"):
            raise PortfolioReconciliationError(f"Negative unsettled_cash: {self._unsettled_cash}")
        if self.available_cash < Decimal("0.00"):
            raise PortfolioReconciliationError(
                f"Negative available_cash: {self.available_cash} "
                f"(total={self._total_cash}, reserved={self._reserved_cash}, "
                f"unsettled={self._unsettled_cash})."
            )
        reserved_sum = round_inr(sum(self._buy_reservations.values(), Decimal("0.00")))
        if reserved_sum != self._reserved_cash:
            raise PortfolioReconciliationError(
                f"Reservation sum {reserved_sum} != _reserved_cash {self._reserved_cash}."
            )
        unsettled_sum = round_inr(
            sum((t.amount for t in self._unsettled_tranches), Decimal("0.00"))
        )
        if unsettled_sum != self._unsettled_cash:
            raise PortfolioReconciliationError(
                f"Unsettled sum {unsettled_sum} != _unsettled_cash {self._unsettled_cash}."
            )

    def _append_entry(
        self,
        *,
        timestamp_utc: datetime,
        entry_type: CashEntryType,
        amount_delta: Decimal,
        reserved_delta: Decimal,
        unsettled_delta: Decimal,
        order_id: str | None = None,
        fill_id: str | None = None,
        instrument_id: str | None = None,
        note: str = "",
    ) -> CashLedgerEntry:
        self._assert_invariants()
        seq = len(self._entries) + 1
        payload = {
            "seq": seq,
            "type": entry_type.value,
            "ts": timestamp_utc.astimezone(UTC).isoformat(),
            "amt": str(amount_delta),
            "res": str(reserved_delta),
            "uns": str(unsettled_delta),
            "order_id": order_id,
            "fill_id": fill_id,
        }
        entry_id = (
            f"csh_{hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:20]}"
        )
        entry = CashLedgerEntry(
            entry_sequence=seq,
            entry_id=entry_id,
            timestamp_utc=timestamp_utc,
            entry_type=entry_type,
            amount_delta=amount_delta,
            reserved_delta=reserved_delta,
            unsettled_delta=unsettled_delta,
            cash_balance_after=self._total_cash,
            reserved_cash_after=self._reserved_cash,
            unsettled_cash_after=self._unsettled_cash,
            available_cash_after=self.available_cash,
            order_id=order_id,
            fill_id=fill_id,
            instrument_id=instrument_id,
            note=note,
        )
        self._entries.append(entry)
        return entry

    def reserve_for_buy(
        self,
        *,
        order_id: str,
        instrument_id: str,
        amount: Decimal,
        at_utc: datetime,
        note: str = "Buy order cash reservation (notional + slippage buffer + est. fees)",
    ) -> CashLedgerEntry:
        """Reserve free cash before admitting a BUY order; fails closed if insufficient cash."""
        res_amt = round_inr(amount)
        if res_amt <= Decimal("0.00"):
            raise ValueError("Buy reservation amount must be > 0.")
        if order_id in self._buy_reservations:
            raise PortfolioReconciliationError(f"Duplicate reservation for order_id {order_id!r}.")
        if res_amt > self.available_cash:
            raise InsufficientCashError(
                f"Insufficient available cash ({self.available_cash} INR) to reserve "
                f"{res_amt} INR for {order_id!r}."
            )
        self._buy_reservations[order_id] = res_amt
        self._reserved_cash = round_inr(self._reserved_cash + res_amt)
        return self._append_entry(
            timestamp_utc=at_utc,
            entry_type=CashEntryType.RESERVE_BUY,
            amount_delta=Decimal("0.00"),
            reserved_delta=res_amt,
            unsettled_delta=Decimal("0.00"),
            order_id=order_id,
            instrument_id=instrument_id,
            note=note,
        )

    def adjust_buy_reservation(
        self,
        *,
        order_id: str,
        instrument_id: str,
        new_amount: Decimal,
        at_utc: datetime,
        note: str = "Buy reservation adjustment",
    ) -> CashLedgerEntry | None:
        """Adjust existing BUY reservation cleanly without breaching available cash."""
        target = round_inr(new_amount)
        if target < Decimal("0.00"):
            raise ValueError("new_amount cannot be negative.")
        current = self._buy_reservations.get(order_id, Decimal("0.00"))
        delta = round_inr(target - current)
        if delta == Decimal("0.00"):
            return None
        if delta > Decimal("0.00") and delta > self.available_cash:
            raise InsufficientCashError(
                f"Insufficient available cash ({self.available_cash}) to increase reservation "
                f"by {delta}."
            )
        if target == Decimal("0.00"):
            self._buy_reservations.pop(order_id, None)
        else:
            self._buy_reservations[order_id] = target
        self._reserved_cash = round_inr(self._reserved_cash + delta)
        return self._append_entry(
            timestamp_utc=at_utc,
            entry_type=CashEntryType.ADJUST_BUY_RESERVATION,
            amount_delta=Decimal("0.00"),
            reserved_delta=delta,
            unsettled_delta=Decimal("0.00"),
            order_id=order_id,
            instrument_id=instrument_id,
            note=note,
        )

    def release_buy_reservation(
        self,
        *,
        order_id: str,
        instrument_id: str,
        at_utc: datetime,
        note: str = "Release unused buy reservation",
    ) -> CashLedgerEntry | None:
        """Release remaining cash reservation for a cancelled, expired, or rejected BUY order."""
        current = self._buy_reservations.pop(order_id, Decimal("0.00"))
        if current == Decimal("0.00"):
            return None
        self._reserved_cash = round_inr(self._reserved_cash - current)
        return self._append_entry(
            timestamp_utc=at_utc,
            entry_type=CashEntryType.RELEASE_BUY_RESERVATION,
            amount_delta=Decimal("0.00"),
            reserved_delta=-current,
            unsettled_delta=Decimal("0.00"),
            order_id=order_id,
            instrument_id=instrument_id,
            note=note,
        )

    def max_spendable_for_buy(self, order_id: str) -> Decimal:
        """Return total cash usable to settle a fill for `order_id` (reserved + available)."""
        return round_inr(
            self.available_cash + self._buy_reservations.get(order_id, Decimal("0.00"))
        )

    def settle_buy_fill(
        self,
        *,
        order_id: str,
        fill_id: str,
        instrument_id: str,
        consideration: Decimal,
        fees: Decimal,
        release_unused_order_reservation: bool,
        at_utc: datetime,
    ) -> tuple[CashLedgerEntry, ...]:
        """Deduct BUY purchase consideration & fees while consuming order reservation atomically."""
        cons = round_inr(consideration)
        fee_amt = round_inr(fees)
        total_out = round_inr(cons + fee_amt)
        if cons <= Decimal("0.00") or fee_amt < Decimal("0.00"):
            raise ValueError("Invalid BUY consideration or fees.")

        order_res = self._buy_reservations.get(order_id, Decimal("0.00"))
        max_spendable = round_inr(self.available_cash + order_res)
        if total_out > max_spendable:
            raise InsufficientCashError(
                f"BUY fill {fill_id!r} requires {total_out} INR (consideration={cons}, "
                f"fees={fee_amt}), exceeding spendable cash ({max_spendable} INR)."
            )

        out_entries: list[CashLedgerEntry] = []
        # Step 1: Apply purchase consideration against reservation first.
        res_used_for_cons = min(order_res, cons)
        new_res = round_inr(order_res - res_used_for_cons)
        self._total_cash = round_inr(self._total_cash - cons)
        if res_used_for_cons > Decimal("0.00"):
            self._reserved_cash = round_inr(self._reserved_cash - res_used_for_cons)
            if new_res == Decimal("0.00"):
                self._buy_reservations.pop(order_id, None)
            else:
                self._buy_reservations[order_id] = new_res
        out_entries.append(
            self._append_entry(
                timestamp_utc=at_utc,
                entry_type=CashEntryType.BUY_SETTLEMENT,
                amount_delta=-cons,
                reserved_delta=-res_used_for_cons,
                unsettled_delta=Decimal("0.00"),
                order_id=order_id,
                fill_id=fill_id,
                instrument_id=instrument_id,
                note=f"Purchase consideration {cons} INR",
            )
        )

        # Step 2: Apply transaction cost deduction against remaining order reservation / available.
        rem_res = self._buy_reservations.get(order_id, Decimal("0.00"))
        res_used_for_fee = min(rem_res, fee_amt)
        self._total_cash = round_inr(self._total_cash - fee_amt)
        self._cumulative_transaction_costs = round_inr(self._cumulative_transaction_costs + fee_amt)
        if res_used_for_fee > Decimal("0.00"):
            rem_res_after = round_inr(rem_res - res_used_for_fee)
            self._reserved_cash = round_inr(self._reserved_cash - res_used_for_fee)
            if rem_res_after == Decimal("0.00"):
                self._buy_reservations.pop(order_id, None)
            else:
                self._buy_reservations[order_id] = rem_res_after
        if fee_amt > Decimal("0.00"):
            out_entries.append(
                self._append_entry(
                    timestamp_utc=at_utc,
                    entry_type=CashEntryType.TRANSACTION_COST,
                    amount_delta=-fee_amt,
                    reserved_delta=-res_used_for_fee,
                    unsettled_delta=Decimal("0.00"),
                    order_id=order_id,
                    fill_id=fill_id,
                    instrument_id=instrument_id,
                    note=f"Buy transaction cost {fee_amt} INR",
                )
            )

        if release_unused_order_reservation:
            rel = self.release_buy_reservation(
                order_id=order_id,
                instrument_id=instrument_id,
                at_utc=at_utc,
                note="Release surplus reservation upon final order fill",
            )
            if rel is not None:
                out_entries.append(rel)

        return tuple(out_entries)

    def settle_sell_fill(
        self,
        *,
        order_id: str,
        fill_id: str,
        instrument_id: str,
        proceeds: Decimal,
        fees: Decimal,
        product_type: ProductType,
        trading_date: date,
        at_utc: datetime,
    ) -> tuple[CashLedgerEntry, ...]:
        """Credit SELL proceeds and deduct fees respecting `SettlementPolicy` restrictions."""
        proc = round_inr(proceeds)
        fee_amt = round_inr(fees)
        if proc <= Decimal("0.00") or fee_amt < Decimal("0.00"):
            raise ValueError("Invalid SELL proceeds or fees.")

        net_proc = round_inr(proc - fee_amt)
        if net_proc < Decimal("0.00") and (-net_proc) > self.available_cash:
            raise InsufficientCashError(
                f"SELL fees ({fee_amt} INR) exceed sale proceeds ({proc} INR) plus available "
                f"cash ({self.available_cash} INR); overdraft prevented."
            )

        mode = self._settlement_policy.sale_proceeds_mode
        lag = self._settlement_policy.settlement_lag_trading_days
        restrict_amt = Decimal("0.00")
        if net_proc > Decimal("0.00") and lag > 0:
            if (
                product_type == ProductType.DELIVERY
                and mode == SaleProceedsAvailabilityMode.T_PLUS_1_RESTRICTED
            ):
                restrict_amt = net_proc
            elif (
                product_type == ProductType.DELIVERY
                and mode == SaleProceedsAvailabilityMode.PARTIAL_IMMEDIATE_80PCT
            ):
                restrict_amt = round_inr(net_proc * Decimal("0.20"))

        out_entries: list[CashLedgerEntry] = []
        self._total_cash = round_inr(self._total_cash + proc)
        if restrict_amt > Decimal("0.00"):
            self._unsettled_cash = round_inr(self._unsettled_cash + restrict_amt)
            self._tranche_seq += 1
            self._unsettled_tranches.append(
                _UnsettledTranche(
                    tranche_id=f"tr_{self._tranche_seq:08d}",
                    origin_trading_date=trading_date,
                    last_evaluated_date=trading_date,
                    remaining_trading_days=lag,
                    amount=restrict_amt,
                )
            )

        # Credit gross proceeds (holding restricted delivery T+N portion in unsettled_cash)
        # while deducting fee immediately in TRANSACTION_COST (restrict <= proc - fee).
        out_entries.append(
            self._append_entry(
                timestamp_utc=at_utc,
                entry_type=CashEntryType.SELL_PROCEEDS_CREDIT,
                amount_delta=proc,
                reserved_delta=Decimal("0.00"),
                unsettled_delta=restrict_amt,
                order_id=order_id,
                fill_id=fill_id,
                instrument_id=instrument_id,
                note=f"Gross sale proceeds {proc} INR (restricted unsettled={restrict_amt})",
            )
        )

        self._total_cash = round_inr(self._total_cash - fee_amt)
        self._cumulative_transaction_costs = round_inr(self._cumulative_transaction_costs + fee_amt)
        if fee_amt > Decimal("0.00"):
            out_entries.append(
                self._append_entry(
                    timestamp_utc=at_utc,
                    entry_type=CashEntryType.TRANSACTION_COST,
                    amount_delta=-fee_amt,
                    reserved_delta=Decimal("0.00"),
                    unsettled_delta=Decimal("0.00"),
                    order_id=order_id,
                    fill_id=fill_id,
                    instrument_id=instrument_id,
                    note=f"Sell transaction cost {fee_amt} INR",
                )
            )
        return tuple(out_entries)

    def advance_trading_day(
        self,
        *,
        new_trading_date: date,
        at_utc: datetime,
        settlement_calendar: SettlementCalendar | None = None,
        require_verified_calendar: bool = False,
    ) -> CashLedgerEntry | None:
        """Advance pending delivery sale-proceeds tranches cleanly across business days."""
        if (
            self._last_settled_trading_date is not None
            and new_trading_date <= self._last_settled_trading_date
        ):
            return None
        if require_verified_calendar and (
            settlement_calendar is None
            or settlement_calendar.verification_status != SettlementVerificationStatus.VERIFIED
        ):
            raise PortfolioReconciliationError(
                "Authoritative settlement progression requires a VERIFIED SettlementCalendar."
            )
        if not self._unsettled_tranches:
            self._last_settled_trading_date = new_trading_date
            return None

        released = Decimal("0.00")
        remaining: list[_UnsettledTranche] = []
        for tr in self._unsettled_tranches:
            if new_trading_date <= tr.last_evaluated_date:
                remaining.append(tr)
                continue
            if settlement_calendar is not None:
                steps = settlement_calendar.count_settlement_business_days(
                    start_exclusive=tr.last_evaluated_date,
                    end_inclusive=new_trading_date,
                )
            else:
                # Non-authoritative fallback counts one step when advancing to a later trading day.
                steps = 1
            new_rem = tr.remaining_trading_days - steps
            if new_rem <= 0:
                released = round_inr(released + tr.amount)
            else:
                remaining.append(
                    tr.model_copy(
                        update={
                            "last_evaluated_date": new_trading_date,
                            "remaining_trading_days": new_rem,
                        }
                    )
                )

        self._last_settled_trading_date = new_trading_date
        self._unsettled_tranches = remaining
        if released == Decimal("0.00"):
            return None
        self._unsettled_cash = round_inr(self._unsettled_cash - released)
        return self._append_entry(
            timestamp_utc=at_utc,
            entry_type=CashEntryType.SETTLEMENT_RELEASE,
            amount_delta=Decimal("0.00"),
            reserved_delta=Decimal("0.00"),
            unsettled_delta=-released,
            note=f"Released T+N delivery proceeds on {new_trading_date.isoformat()}",
        )

    def verify_reconciliation(self) -> None:
        """Verify `opening_capital + sum(cash_flows) == total_cash` and zero overdraft."""
        self._assert_invariants()
        flow_sum = round_inr(
            sum(
                (
                    e.amount_delta
                    for e in self._entries
                    if e.entry_type != CashEntryType.INITIAL_CAPITAL
                ),
                Decimal("0.00"),
            )
        )
        expected = round_inr(self._initial_capital + flow_sum)
        if expected != self._total_cash:
            raise PortfolioReconciliationError(
                f"Cash ledger reconciliation mismatch: expected {expected}, "
                f"total_cash={self._total_cash}."
            )
