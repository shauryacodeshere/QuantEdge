"""Versioned, immutable inputs and outcomes for independent pre-trade evaluation."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    model_validator,
)

from quantedge.market_data import IST, AdjustmentStatus, AvailabilitySource, Instrument, Timeframe
from quantedge.portfolio.contracts import OrderIntent, OrderSide, ProductType


def _exact_decimal(value: object) -> object:
    if isinstance(value, (float, bool)):
        raise ValueError("Supply money as a Decimal, decimal string or integer.")
    return value


type UtcTime = Annotated[AwareDatetime, AfterValidator(lambda value: value.astimezone(UTC))]
type Identity = Annotated[str, Field(min_length=1, max_length=256)]
type Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
type Quantity = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]
type Price = Annotated[
    Decimal, BeforeValidator(_exact_decimal), Field(gt=0, max_digits=19, decimal_places=4)
]
type Cash = Annotated[
    Decimal, BeforeValidator(_exact_decimal), Field(ge=0, max_digits=21, decimal_places=2)
]


type Fraction = Annotated[
    Decimal, BeforeValidator(_exact_decimal), Field(gt=0, le=1, decimal_places=12)
]
type EntryBound = Annotated[Decimal, BeforeValidator(_exact_decimal), Field(gt=0, max_digits=28)]


def fingerprint(record: BaseModel) -> str:
    """Hash the canonical JSON representation of a validated contract."""
    fields = record.model_dump(mode="json")
    if fields.get("schema_version") in ("1.0.0", "1.1.0", "1.2.0", "1.3.0"):
        fields.pop("loss", None)
    if fields.get("schema_version") in ("1.0.0", "1.1.0", "1.2.0"):
        fields.pop("allocation", None)
        if isinstance(record, RiskDecision) and fields.get("sizing") is not None:
            fields["sizing"].pop("allocation", None)
    if fields.get("schema_version") in ("1.0.0", "1.1.0"):
        fields.pop("concentration", None)
        if isinstance(record, RiskDecision) and fields.get("sizing") is not None:
            fields["sizing"].pop("concentration", None)
    if fields.get("schema_version") == "1.0.0":
        # These nullable fields were introduced in 1.1 and did not exist in legacy fingerprints.
        if isinstance(record, (RiskPolicy, RiskDecision)):
            fields.pop("sizing")
        elif isinstance(record, RiskContext):
            fields.pop("exposure")
            fields.pop("entry_bound")
    payload = json.dumps(fields, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


class RiskContract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)


class SizingLimits(RiskContract):
    """Explicit fractions of contemporaneous marked equity for cash-equity research."""

    max_trade_risk_fraction: Fraction
    max_instrument_exposure_fraction: Fraction
    max_gross_exposure_fraction: Fraction
    max_open_risk_fraction: Fraction


class SectorLimit(RiskContract):
    taxonomy_id: Identity
    max_exposure_fraction: Fraction


class CorrelationLimit(RiskContract):
    timeframe: Timeframe
    lookback_seconds: int = Field(strict=True, gt=0, le=2**31 - 1)
    max_age_seconds: int = Field(strict=True, gt=0, le=2**31 - 1)
    min_observations: int = Field(strict=True, ge=3, le=512)
    positive_threshold: Fraction
    max_exposure_fraction: Fraction


class ConcentrationLimits(RiskContract):
    sector: SectorLimit | None = None
    correlation: CorrelationLimit | None = None

    @model_validator(mode="after")
    def _active(self) -> ConcentrationLimits:
        if self.sector is None and self.correlation is None:
            raise ValueError("Configure at least one concentration control.")
        return self


class AllocationBudget(RiskContract):
    capital_fraction: Fraction
    planned_risk_fraction: Fraction


class StrategyBudget(AllocationBudget):
    strategy_id: Identity
    product_type: ProductType
    priority: int = Field(strict=True, ge=0, le=2**31 - 1)


class AllocationLimits(RiskContract):
    strategies: tuple[StrategyBudget, ...] = Field(min_length=1, max_length=512)
    intraday: AllocationBudget
    positional: AllocationBudget
    minimum_cash_fraction: Annotated[
        Decimal, BeforeValidator(_exact_decimal), Field(ge=0, le=1, decimal_places=12)
    ]

    @model_validator(mode="after")
    def _strategies(self) -> AllocationLimits:
        ordered = tuple(sorted(self.strategies, key=lambda budget: budget.strategy_id))
        if len({budget.strategy_id for budget in ordered}) != len(ordered):
            raise ValueError("Each strategy must have one allocation and product group.")
        object.__setattr__(self, "strategies", ordered)
        return self

    def group(self, product_type: ProductType) -> AllocationBudget:
        return self.intraday if product_type == ProductType.INTRADAY else self.positional


class LossLimits(RiskContract):
    daily_halt_fraction: Fraction
    weekly_halt_fraction: Fraction
    drawdown_warning_fraction: Fraction
    drawdown_review_fraction: Fraction
    drawdown_halt_fraction: Fraction
    max_valuation_age_seconds: int = Field(strict=True, gt=0, le=86400)
    closing_grace_seconds: int | None = Field(
        default=None, strict=True, ge=0, le=300, exclude_if=lambda value: value is None
    )
    operator_ids: tuple[Identity, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_limits(self) -> LossLimits:
        if not (
            self.drawdown_warning_fraction
            < self.drawdown_review_fraction
            < self.drawdown_halt_fraction
        ):
            raise ValueError("Drawdown limits must increase from warning through halt.")
        if len(set(self.operator_ids)) != len(self.operator_ids):
            raise ValueError("Loss-control operator IDs must be unique.")
        object.__setattr__(self, "operator_ids", tuple(sorted(self.operator_ids)))
        return self


class RiskPolicy(RiskContract):
    """Explicit research policy with no production settings."""

    schema_version: Literal["1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.4.0"] = "1.0.0"
    policy_id: Identity
    mode: Literal["backtest"] = "backtest"
    max_market_age_seconds: int = Field(strict=True, gt=0, le=2**31 - 1)
    max_account_age_seconds: int = Field(strict=True, gt=0, le=2**31 - 1)
    allow_exit_reduction: bool = Field(default=False, strict=True)
    sizing: SizingLimits | None = None
    concentration: ConcentrationLimits | None = None
    allocation: AllocationLimits | None = None
    loss: LossLimits | None = None

    @model_validator(mode="after")
    def _sizing_version(self) -> RiskPolicy:
        if (self.schema_version != "1.0.0") != (self.sizing is not None):
            raise ValueError("Risk policy 1.1.0 and later require explicit sizing limits.")
        if self.schema_version == "1.2.0" and self.concentration is None:
            raise ValueError("Risk policy 1.2.0 requires explicit concentration controls.")
        if self.schema_version in ("1.0.0", "1.1.0") and self.concentration is not None:
            raise ValueError("Concentration controls require risk policy 1.2.0 or later.")
        if (self.schema_version == "1.3.0" and self.allocation is None) or (
            self.schema_version in ("1.0.0", "1.1.0", "1.2.0") and self.allocation is not None
        ):
            raise ValueError("Risk policy 1.3.0 requires allocation controls, introduced in 1.3.0.")
        if (self.schema_version == "1.4.0") != (self.loss is not None):
            raise ValueError("Loss controls require risk policy 1.4.0 and are mandatory in it.")
        return self


class TradeProposal(RiskContract):
    schema_version: Literal["1.0.0"] = "1.0.0"
    intent: OrderIntent
    account_id: Identity
    # Planned protection for the entry. The stop trigger on a sell remains on its existing leg.
    protective_stop: Price | None = None


class InstrumentEvidence(RiskContract):
    instrument: Instrument
    reference_id: Identity
    available_at_utc: UtcTime


class MarketEvidence(RiskContract):
    instrument_id: Identity
    price: Price
    event_at_utc: UtcTime
    available_at_utc: UtcTime
    availability_source: AvailabilitySource
    adjustment_status: AdjustmentStatus


class WorkingOrder(RiskContract):
    instrument_id: Identity
    order_id: Identity
    idempotency_key: Identity
    side: OrderSide
    remaining_quantity: Annotated[Quantity, Field(gt=0)]
    # Existing coordinated exits may share one inventory reservation.
    reservation_group: Identity | None = None
    verified_owner_stop: bool = Field(default=False, exclude_if=lambda value: not value)


class AccountState(RiskContract):
    account_id: Identity
    currency: Literal["INR"] = "INR"
    portfolio_id: Identity
    snapshot_id: Identity
    observed_at_utc: UtcTime
    available_at_utc: UtcTime
    instrument_id: Identity
    available_cash: Cash | None = None
    held_quantity: Quantity | None = None
    reserved_sell_quantity: Quantity | None = None
    available_to_sell: Quantity | None = None
    # None means unavailable. An empty tuple explicitly means no working orders.
    working_orders: tuple[WorkingOrder, ...] | None = None

    @model_validator(mode="after")
    def _order_snapshot(self) -> AccountState:
        if self.working_orders is not None:
            ordered = tuple(sorted(self.working_orders, key=lambda order: order.order_id))
            if len({order.order_id for order in ordered}) != len(ordered):
                raise ValueError("Working order ids must be unique.")
            object.__setattr__(self, "working_orders", ordered)
        return self


class BuyReservation(RiskContract):
    """Read-only estimate supplied by the portfolio accountant for this exact intent."""

    intent_sha256: Sha256
    reference_price: Price
    required_cash: Cash


class PositionRiskEvidence(RiskContract):
    """One current long holding with an observed mark and a stop plan for all shares."""

    quantity: Annotated[Quantity, Field(gt=0)]
    market: MarketEvidence
    protective_stop: Price | None = None
    stop_available_at_utc: UtcTime | None = None


class PendingBuyRisk(RiskContract):
    """Cash ledger reserve and reference plan for an active order's unfilled shares."""

    order_id: Identity
    entry_bound: EntryBound
    protective_stop: Price
    reserved_cash: Cash


class ExposureState(RiskContract):
    """Complete long-only evidence captured with the associated account snapshot."""

    cash_balance: Cash
    unsettled_cash: Cash
    reserved_cash: Cash
    positions: tuple[PositionRiskEvidence, ...]
    pending_buys: tuple[PendingBuyRisk, ...]

    @model_validator(mode="after")
    def _canonical_order(self) -> ExposureState:
        positions = tuple(sorted(self.positions, key=lambda row: row.market.instrument_id))
        orders = tuple(sorted(self.pending_buys, key=lambda row: row.order_id))
        if len({row.market.instrument_id for row in positions}) != len(positions):
            raise ValueError("Position risk evidence must be unique per instrument.")
        if len({row.order_id for row in orders}) != len(orders):
            raise ValueError("Pending buy risk evidence must be unique per order.")
        object.__setattr__(self, "positions", positions)
        object.__setattr__(self, "pending_buys", orders)
        return self


class SectorClassification(RiskContract):
    instrument_id: Identity
    taxonomy_id: Identity
    sector_id: Identity
    reference_sha256: Sha256
    effective_from: date
    effective_until: date | None = None
    available_at_utc: UtcTime
    availability_source: AvailabilitySource
    verified: bool = Field(strict=True)

    @model_validator(mode="after")
    def _dates(self) -> SectorClassification:
        if self.effective_until is not None and self.effective_until <= self.effective_from:
            raise ValueError("Sector end date must follow its start date.")
        return self


class IntervalReturn(RiskContract):
    """An eligible, fractional, simple return for a complete observation interval."""

    start_at_utc: UtcTime
    end_at_utc: UtcTime
    available_at_utc: UtcTime
    availability_source: AvailabilitySource
    value: float = Field(ge=-1, le=1e6)

    @model_validator(mode="after")
    def _causal(self) -> IntervalReturn:
        if not self.start_at_utc < self.end_at_utc <= self.available_at_utc:
            raise ValueError("Return interval and availability must be causal.")
        return self

    @property
    def interval(self) -> tuple[UtcTime, UtcTime]:
        return self.start_at_utc, self.end_at_utc


class ReturnHistory(RiskContract):
    instrument_id: Identity
    timeframe: Timeframe
    adjustment_status: AdjustmentStatus
    source_id: Identity
    observations: tuple[IntervalReturn, ...] = Field(max_length=512)


class ConcentrationEvidence(RiskContract):
    classifications: tuple[SectorClassification, ...] = Field(default=(), max_length=4096)
    histories: tuple[ReturnHistory, ...] = Field(default=(), max_length=501)

    @model_validator(mode="after")
    def _unique_histories(self) -> ConcentrationEvidence:
        if len({(row.instrument_id, row.timeframe) for row in self.histories}) != len(
            self.histories
        ):
            raise ValueError("Return histories must be unique per instrument and timeframe.")
        return self

    def known_at(self, cutoff: UtcTime) -> ConcentrationEvidence:
        local_date = cutoff.astimezone(IST).date()
        classifications = tuple(
            sorted(
                (
                    row
                    for row in self.classifications
                    if row.available_at_utc <= cutoff and row.effective_from <= local_date
                ),
                key=lambda row: (
                    row.instrument_id,
                    row.taxonomy_id,
                    row.effective_from,
                    row.available_at_utc,
                    fingerprint(row),
                ),
            )
        )
        histories = []
        for history in sorted(self.histories, key=lambda row: (row.instrument_id, row.timeframe)):
            observations = tuple(
                sorted(
                    (row for row in history.observations if row.available_at_utc <= cutoff),
                    key=lambda row: (
                        *row.interval,
                        row.available_at_utc,
                        row.availability_source,
                        row.value,
                    ),
                )
            )
            if observations:
                histories.append(history.model_copy(update={"observations": observations}))
        return self.model_copy(
            update={"classifications": classifications, "histories": tuple(histories)}
        )


class StrategyHolding(RiskContract):
    instrument_id: Identity
    strategy_id: Identity
    product_type: ProductType
    quantity: Annotated[Quantity, Field(gt=0)]
    acquisition_sha256: Sha256
    owner_stop: Price | None = Field(default=None, exclude_if=lambda value: value is None)


class StrategyPendingBuy(RiskContract):
    order_id: Identity
    strategy_id: Identity
    product_type: ProductType


class AllocationEvidence(RiskContract):
    holdings: tuple[StrategyHolding, ...]
    pending_buys: tuple[StrategyPendingBuy, ...]

    @model_validator(mode="after")
    def _canonical(self) -> AllocationEvidence:
        holdings = tuple(
            sorted(
                self.holdings,
                key=lambda row: (
                    row.instrument_id,
                    row.strategy_id,
                    row.product_type,
                ),
            )
        )
        pending = tuple(sorted(self.pending_buys, key=lambda row: row.order_id))
        if len({(row.instrument_id, row.strategy_id, row.product_type) for row in holdings}) != len(
            holdings
        ):
            raise ValueError(
                "Holding attribution must be unique per instrument, strategy and product."
            )
        if len({row.acquisition_sha256 for row in holdings}) != len(holdings):
            raise ValueError("Held attribution cannot reuse acquisition evidence.")
        if len({row.order_id for row in pending}) != len(pending):
            raise ValueError("Pending attribution must be unique per order.")
        object.__setattr__(self, "holdings", holdings)
        object.__setattr__(self, "pending_buys", pending)
        return self


class RiskContext(RiskContract):
    schema_version: Literal["1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.4.0"] = "1.0.0"
    decision_at_utc: UtcTime
    instrument: InstrumentEvidence | None = None
    market: MarketEvidence | None = None
    account: AccountState | None = None
    buy_reservation: BuyReservation | None = None
    exposure: ExposureState | None = None
    entry_bound: EntryBound | None = None
    concentration: ConcentrationEvidence | None = None
    allocation: AllocationEvidence | None = None
    loss: LossAdmission | None = None

    @model_validator(mode="after")
    def _exposure_version(self) -> RiskContext:
        if self.schema_version == "1.0.0" and (
            self.exposure is not None or self.entry_bound is not None
        ):
            raise ValueError("Exposure and entry bounds require risk context 1.1.0 or later.")
        if self.loss is not None and self.schema_version != "1.4.0":
            raise ValueError("Loss evidence requires risk context 1.4.0.")
        if self.allocation is not None and self.schema_version not in ("1.3.0", "1.4.0"):
            raise ValueError("Allocation evidence requires risk context 1.3.0.")
        if self.concentration is not None:
            if self.schema_version not in ("1.2.0", "1.3.0", "1.4.0"):
                raise ValueError("Concentration evidence requires risk context 1.2.0 or later.")
            evidence = self.concentration.known_at(self.decision_at_utc)
            object.__setattr__(
                self,
                "concentration",
                evidence if evidence.classifications or evidence.histories else None,
            )
        return self


class CheckStatus(StrEnum):
    PASSED = "passed"
    FAIL = "fail"
    SKIPPED = "skipped"
    REDUCE = "reduce"


class DecisionStatus(StrEnum):
    APPROVED = "approved"
    REDUCED = "reduced"
    REJECTED = "rejected"


class Reason(StrEnum):
    OK = "ok"
    NOT_REQUIRED_FOR_EXIT = "not_required_for_exit"
    UNSUPPORTED_MODE = "unsupported_mode"
    UNSUPPORTED_INTENT = "unsupported_intent"
    INTRADAY_ENTRY_WINDOW_CLOSED = "intraday_entry_window_closed"
    FUTURE_INTENT = "future_intent"
    MISSING_INSTRUMENT = "missing_instrument"
    MISMATCHED_INSTRUMENT = "mismatched_instrument"
    FUTURE_INSTRUMENT = "future_instrument"
    INSTRUMENT_NOT_TRADABLE = "instrument_not_tradable"
    MISSING_SPECIFICATION = "missing_specification"
    INVALID_QUANTITY = "invalid_quantity"
    INVALID_ORDER_PRICES = "invalid_order_prices"
    MISSING_ACCOUNT = "missing_account"
    MISMATCHED_ACCOUNT = "mismatched_account"
    INCONSISTENT_ACCOUNT = "inconsistent_account"
    FUTURE_ACCOUNT = "future_account"
    STALE_ACCOUNT = "stale_account"
    MISSING_WORKING_ORDERS = "missing_working_orders"
    DUPLICATE_ORDER = "duplicate_order"
    WORKING_ORDER_CONFLICT = "working_order_conflict"
    MISSING_MARKET = "missing_market"
    INVALID_MARKET = "invalid_market"
    FUTURE_MARKET = "future_market"
    STALE_MARKET = "stale_market"
    INVALID_PROTECTIVE_STOP = "invalid_protective_stop"
    MISSING_CASH_EVIDENCE = "missing_cash_evidence"
    INCONSISTENT_RESERVATION = "inconsistent_reservation"
    INSUFFICIENT_CASH = "insufficient_cash"
    MISSING_INVENTORY = "missing_inventory"
    INSUFFICIENT_INVENTORY = "insufficient_inventory"
    REDUCED_TO_AVAILABLE_LOTS = "reduced_to_available_lots"
    MISSING_EXPOSURE = "missing_exposure"
    INCONSISTENT_EXPOSURE = "inconsistent_exposure"
    MISSING_PENDING_BUY_RISK = "missing_pending_buy_risk"
    UNKNOWN_OPEN_POSITION_RISK = "unknown_open_position_risk"
    INVALID_OPEN_POSITION_MARK = "invalid_open_position_mark"
    INVALID_ENTRY_BOUND = "invalid_entry_bound"
    TRADE_RISK_LIMIT = "trade_risk_limit"
    INSTRUMENT_EXPOSURE_LIMIT = "instrument_exposure_limit"
    GROSS_EXPOSURE_LIMIT = "gross_exposure_limit"
    COMBINED_OPEN_RISK_LIMIT = "combined_open_risk_limit"
    ENTRY_LOT_ROUNDING = "entry_lot_rounding"
    MISSING_SECTOR = "missing_sector"
    INVALID_SECTOR = "invalid_sector"
    SECTOR_EXPOSURE_LIMIT = "sector_exposure_limit"
    MISSING_RETURN_HISTORY = "missing_return_history"
    INVALID_RETURN_HISTORY = "invalid_return_history"
    INSUFFICIENT_ALIGNED_RETURNS = "insufficient_aligned_returns"
    STALE_CORRELATION = "stale_correlation"
    CONSTANT_RETURNS = "constant_returns"
    CORRELATED_EXPOSURE_LIMIT = "correlated_exposure_limit"
    UNKNOWN_STRATEGY_ALLOCATION = "unknown_strategy_allocation"
    STRATEGY_PRODUCT_MISMATCH = "strategy_product_mismatch"
    MISSING_STRATEGY_ATTRIBUTION = "missing_strategy_attribution"
    INCONSISTENT_STRATEGY_ATTRIBUTION = "inconsistent_strategy_attribution"
    STRATEGY_CAPITAL_LIMIT = "strategy_capital_limit"
    STRATEGY_PLANNED_RISK_LIMIT = "strategy_planned_risk_limit"
    GROUP_CAPITAL_LIMIT = "group_capital_limit"
    GROUP_PLANNED_RISK_LIMIT = "group_planned_risk_limit"
    MINIMUM_CASH_RESERVE = "minimum_cash_reserve"
    LOSS_EVIDENCE_MISSING = "loss_evidence_missing"
    LOSS_EVIDENCE_STALE = "loss_evidence_stale"
    LOSS_EVIDENCE_INVALID = "loss_evidence_invalid"
    LOSS_CALENDAR_UNVERIFIED = "loss_calendar_unverified"
    LOSS_SESSION_GAP = "loss_session_gap"
    LOSS_POLICY_MISMATCH = "loss_policy_mismatch"
    LOSS_DAILY_HALT = "loss_daily_halt"
    LOSS_WEEKLY_HALT = "loss_weekly_halt"
    LOSS_DRAWDOWN_WARNING = "loss_drawdown_warning"
    LOSS_DRAWDOWN_REVIEW = "loss_drawdown_review"
    LOSS_DRAWDOWN_HALT = "loss_drawdown_halt"
    LOSS_NONPOSITIVE_EQUITY = "loss_nonpositive_equity"
    LOSS_MANUAL_HALT = "loss_manual_halt"
    LOSS_SYSTEM_HALT = "loss_system_halt"
    STRATEGY_OWNERSHIP_CONFLICT = "strategy_ownership_conflict"
    UNVERIFIED_PROTECTION = "unverified_protection"


class LossStatus(StrEnum):
    NORMAL = "normal"
    WARNING = "warning"
    REVIEW = "review"
    EXPOSURE_HALT = "exposure_halt"
    EMERGENCY_HALT = "emergency_halt"


class LossAdmission(RiskContract):
    portfolio_id: Identity
    policy_sha256: Sha256
    state_sha256: Sha256
    evaluated_at_utc: UtcTime
    status: LossStatus
    reason: Reason

    @model_validator(mode="after")
    def _halt_reason(self) -> LossAdmission:
        benign = self.reason in (
            Reason.OK,
            Reason.LOSS_DRAWDOWN_WARNING,
            Reason.LOSS_DRAWDOWN_REVIEW,
        )
        if self.blocks_entries == benign:
            raise ValueError("Loss admission status and reason disagree.")
        return self

    @property
    def blocks_entries(self) -> bool:
        return self.status in (LossStatus.EXPOSURE_HALT, LossStatus.EMERGENCY_HALT)


class CorrelationEstimate(RiskContract):
    instrument_id: Identity
    observations: int
    coefficient: float


class ConcentrationAssessment(RiskContract):
    sector_id: Identity | None = None
    sector_exposure: Decimal | None = None
    correlated_exposure: Decimal | None = None
    correlated_instruments: tuple[Identity, ...] = ()
    correlations: tuple[CorrelationEstimate, ...] = ()


class RiskCheck(RiskContract):
    check: str
    status: CheckStatus
    reason: Reason


class CashQuote(RiskContract):
    quantity: Annotated[Quantity, Field(gt=0)]
    required_cash: Cash


class AllocationAssessment(RiskContract):
    strategy_id: Identity
    product_type: ProductType
    strategy_capital_used: Decimal
    strategy_planned_risk_used: Decimal
    group_capital_used: Decimal
    group_planned_risk_used: Decimal
    strategy_capital_remaining: Decimal
    strategy_planned_risk_remaining: Decimal
    group_capital_remaining: Decimal
    group_planned_risk_remaining: Decimal
    minimum_cash_reserve: Decimal


class SizingAssessment(RiskContract):
    equity: Decimal
    held_gross: Decimal
    pending_gross: Decimal
    instrument_exposure: Decimal
    open_planned_risk: Decimal
    pending_planned_risk: Decimal
    entry_risk_per_share: Decimal
    entry_exposure_per_share: Decimal
    cash_quotes: tuple[CashQuote, ...]
    concentration: ConcentrationAssessment | None = None
    allocation: AllocationAssessment | None = None


class RiskDecision(RiskContract):
    schema_version: Literal["1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.4.0"] = "1.0.0"
    status: DecisionStatus
    decided_at_utc: UtcTime
    proposal_sha256: Sha256
    policy_sha256: Sha256
    context_sha256: Sha256
    quantity: Quantity
    checks: tuple[RiskCheck, ...] = Field(min_length=1)
    sizing: SizingAssessment | None = None

    @model_validator(mode="after")
    def _consistent(self) -> RiskDecision:
        if self.schema_version == "1.0.0" and self.sizing is not None:
            raise ValueError("Sizing assessments require risk decision 1.1.0.")
        if self.sizing is not None:
            if self.sizing.allocation is not None and self.schema_version not in ("1.3.0", "1.4.0"):
                raise ValueError("Allocation assessment requires risk decision 1.3.0.")
            if self.sizing.concentration is not None and self.schema_version == "1.1.0":
                raise ValueError("Concentration assessment requires risk decision 1.2.0 or later.")
        failed = any(check.status == CheckStatus.FAIL for check in self.checks)
        reduced = any(check.status == CheckStatus.REDUCE for check in self.checks)
        expected = (
            DecisionStatus.REJECTED
            if failed
            else (DecisionStatus.REDUCED if reduced else DecisionStatus.APPROVED)
        )
        if self.status != expected or (self.quantity == 0) != failed:
            raise ValueError("Decision status, quantity and checks disagree.")
        return self

    @property
    def decision_sha256(self) -> str:
        return fingerprint(self)


RiskContext.model_rebuild()
