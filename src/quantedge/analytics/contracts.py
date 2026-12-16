"""Versioned offline analytics contracts and canonical JSON identities."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from decimal import Decimal
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from quantedge.backtesting.contracts import SourceIdentityRecord
from quantedge.market_data import IST


class Contract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)


def digest(value: object) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


class AnalyticsConfig(Contract):
    frequency: Literal["session", "observation", "month", "year"] = "session"
    annualization_factor: Decimal | None = Field(default=None, gt=0)
    annual_risk_free: Decimal = Field(default=Decimal(0), gt=-1)
    annual_target: Decimal = Field(default=Decimal(0), gt=-1)
    min_observations: int = Field(default=2, ge=2)
    benchmark_session_annualization_factor: Decimal | None = Field(default=None, gt=0)
    min_reliable_observations: int = Field(default=30, ge=2)
    min_cagr_days: int = Field(default=30, ge=1)
    valuation_policy: Literal["strict", "allow_stale"] = "strict"
    benchmark_convention: Literal["price_return", "total_return"] | None = None
    benchmark_id: str | None = None
    alignment: Literal["exact_endpoints"] = "exact_endpoints"
    trade_method: Literal["flat_to_flat_net"] = "flat_to_flat_net"
    turnover: Literal["two_sided"] = "two_sided"
    duration: Literal["elapsed_seconds", "observed_session_steps"] = "elapsed_seconds"
    methodology: Literal["2D.1"] = "2D.1"

    @model_validator(mode="after")
    def check_factor(self) -> Self:
        if self.frequency == "observation" and self.annualization_factor is None:
            raise ValueError("Observation sampling requires an explicit annualization factor.")
        return self

    @property
    def benchmark_factor(self) -> Decimal:
        return self.benchmark_session_annualization_factor or (
            self.factor if self.frequency == "session" else Decimal(252)
        )

    @property
    def factor(self) -> Decimal:
        return self.annualization_factor or Decimal(
            {"session": 252, "month": 12, "year": 1}[self.frequency]
        )


Status = Literal[
    "valid",
    "insufficient",
    "undefined",
    "missing",
    "unreliable",
    "unsupported",
    "not_applicable",
    "unbounded",
]


class MetricResult(Contract):
    status: Status
    value: Decimal | None = None
    reason: str | None = None

    @model_validator(mode="after")
    def check_value(self) -> Self:
        if (self.status == "valid") != (self.value is not None) or (
            self.status != "valid" and not self.reason
        ):
            raise ValueError(
                "Metric status requires either a finite value or an availability reason."
            )
        return self


def valid(value: Decimal | int | float) -> MetricResult:
    return MetricResult(status="valid", value=Decimal(str(value)))


def absent(status: Status, reason: str) -> MetricResult:
    return MetricResult(status=status, reason=reason)


class Point(Contract):
    kind: Literal[
        "close_to_close", "open_to_close", "initial_partial", "period", "partial_period"
    ] = "close_to_close"
    start: datetime
    end: datetime
    value: Decimal


class BenchmarkPoint(Contract):
    session: date
    timestamp: datetime
    available_at: datetime
    level: Decimal = Field(gt=0)

    @model_validator(mode="after")
    def check_time(self) -> Self:
        if self.timestamp.utcoffset() is None or self.available_at.utcoffset() is None:
            raise ValueError("Benchmark timestamps require UTC offsets.")
        if (
            self.timestamp.astimezone(IST).date() != self.session
            or self.available_at < self.timestamp
        ):
            raise ValueError("Inconsistent benchmark session or availability.")
        return self


class BenchmarkInput(Contract):
    identifier: str = Field(min_length=1)
    source: str = Field(min_length=1)
    dataset_version: str = Field(min_length=1)
    convention: Literal["price_return", "total_return"]
    points: tuple[BenchmarkPoint, ...] = Field(min_length=1)
    points_sha256: str

    @model_validator(mode="after")
    def check_series(self) -> Self:
        times = [p.timestamp for p in self.points]
        if times != sorted(set(times)) or self.points_sha256 != digest(
            [p.model_dump(mode="json") for p in self.points]
        ):
            raise ValueError("Unordered, duplicated or corrupted benchmark series.")
        return self


class AnalyticsImplementation(Contract):
    source: SourceIdentityRecord
    package_version: str
    python_version: str
    dependencies: dict[str, str]
    methodology: str


class AnalyticsInputManifest(Contract):
    execution_scope: str | None = Field(default=None, exclude_if=lambda v: v is None)
    implementation: AnalyticsImplementation | None = None
    replay_integrity: Literal["verified", "legacy_unverified"] | None = None
    run_id: str
    result_sha256: str
    dataset_id: str
    dataset_version: str
    dataset_sha256: str
    strategy_id: str
    mode: str
    accounting_sha256: str
    execution_sha256: str | None
    equity_sha256: str
    cash_ledger_sha256: str
    position_ledger_sha256: str
    fees_sha256: str
    equity_file_sha256: str
    evidence_sha256: str
    benchmark: dict[str, str] | None


class AnalyticsDiagnostics(Contract):
    rows: int
    sessions: int
    duplicate_times: int
    stale_rows: int
    incomplete_sessions: tuple[date, ...]
    benchmark_missing_intervals: int
    missing_benchmark_endpoints: tuple[datetime, ...]
    periodic_return_count: int
    performance_return_count: int | None = None
    risk_frequency: Literal["session", "month", "year", "observation"] | None = None
    risk_annualization_factor: Decimal | None = None
    benchmark_frequency: Literal["session"] | None = None
    benchmark_annualization_factor: Decimal | None = None
    aligned_intervals: int
    reconciliation: Literal["passed"]
    warnings: tuple[str, ...]


class AnalyticsRunIdentity(Contract):
    config_sha256: str
    logical_sha256: str


class ReturnMetrics(Contract):
    initial_capital: MetricResult
    final_equity: MetricResult
    net_pnl: MetricResult
    total_return: MetricResult
    compounded_return: MetricResult
    gross_trading_pnl: MetricResult
    net_trading_pnl: MetricResult
    net_realized: MetricResult
    net_unrealized: MetricResult
    cagr: MetricResult


class RiskMetrics(Contract):
    volatility: MetricResult
    sharpe: MetricResult
    sortino: MetricResult
    calmar: MetricResult
    downside_deviation: MetricResult
    annualized_downside: MetricResult
    best_daily: MetricResult
    worst_daily: MetricResult
    positive_sessions: MetricResult
    negative_sessions: MetricResult
    flat_sessions: MetricResult
    negative_frequency: MetricResult


class DrawdownMetrics(Contract):
    maximum_fraction: MetricResult
    maximum_inr: MetricResult
    current_fraction: MetricResult
    maximum_duration: MetricResult
    maximum_recovery_duration: MetricResult
    peak_to_trough_duration: MetricResult
    trough_to_recovery_duration: MetricResult
    underwater_duration: MetricResult
    episodes: MetricResult
    unrecovered: MetricResult
    peak: datetime | None
    trough: datetime | None
    recovery: datetime | None
    monetary_peak: datetime | None
    monetary_trough: datetime | None


class TradeMetrics(Contract):
    open_realized_net_pnl: MetricResult | None = None
    closed_realized_net_pnl: MetricResult | None = None
    open_transaction_charges: MetricResult | None = None
    closed_transaction_charges: MetricResult | None = None
    orders_submitted: MetricResult
    orders_accepted: MetricResult
    orders_rejected: MetricResult
    orders_cancelled: MetricResult
    orders_expired: MetricResult
    fills: MetricResult
    partial_fills: MetricResult
    completed: MetricResult
    open_episodes: MetricResult
    wins: MetricResult
    losses: MetricResult
    break_even: MetricResult
    win_rate: MetricResult
    loss_rate: MetricResult
    average_win: MetricResult
    average_loss: MetricResult
    largest_win: MetricResult
    largest_loss: MetricResult
    gross_profit: MetricResult
    gross_loss: MetricResult
    profit_factor: MetricResult
    expectancy: MetricResult
    payoff_ratio: MetricResult
    average_holding_seconds: MetricResult
    longest_win_streak: MetricResult
    longest_loss_streak: MetricResult


class BenchmarkMetrics(Contract):
    cumulative_return: MetricResult
    cagr: MetricResult
    excess_return: MetricResult
    relative_wealth: MetricResult
    tracking_error: MetricResult
    information_ratio: MetricResult
    beta: MetricResult
    correlation: MetricResult
    alpha_periodic: MetricResult
    alpha_annual: MetricResult
    r_squared: MetricResult


class CostMetrics(Contract):
    transaction_costs: MetricResult
    brokerage: MetricResult
    stt: MetricResult
    exchange_charges: MetricResult
    sebi_charges: MetricResult
    gst: MetricResult
    stamp_duty: MetricResult
    dp_charges: MetricResult
    additional_charges: MetricResult
    average_per_fill: MetricResult
    average_per_completed_trade: MetricResult
    traded_notional: MetricResult
    costs_to_notional: MetricResult
    costs_to_capital: MetricResult
    costs_to_gross_profit: MetricResult
    slippage_attribution: MetricResult


class ExposureMetrics(Contract):
    average_invested: MetricResult
    maximum_invested: MetricResult
    average_gross: MetricResult
    maximum_gross: MetricResult
    average_net: MetricResult
    maximum_net: MetricResult
    average_cash_allocation: MetricResult
    average_available_cash: MetricResult
    average_reserved_cash: MetricResult
    average_unsettled_cash: MetricResult
    capital_utilization: MetricResult
    invested_time_fraction: MetricResult
    average_positions: MetricResult
    maximum_positions: MetricResult
    concentration: MetricResult
    buy_notional: MetricResult
    sell_notional: MetricResult
    turnover: MetricResult


class PerformanceReport(Contract):
    schema_version: Literal["1.0", "1.1", "1.2"] = "1.2"
    source: AnalyticsInputManifest
    identity: AnalyticsRunIdentity
    config: AnalyticsConfig
    start: datetime
    end: datetime
    returns: ReturnMetrics
    risk: RiskMetrics
    drawdown: DrawdownMetrics
    session_drawdown: DrawdownMetrics
    trades: TradeMetrics
    costs: CostMetrics
    exposure: ExposureMetrics
    benchmark: BenchmarkMetrics
    diagnostics: AnalyticsDiagnostics
    sessions: tuple[Point, ...]
    monthly: tuple[Point, ...]
    yearly: tuple[Point, ...]
