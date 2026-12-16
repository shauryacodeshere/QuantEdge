"""Synthetic equity observations and persistent portfolio loss controls."""

import sqlite3
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from quantedge.market_data import ExchangeCalendar, SessionSchedule, TradingDayEntry
from quantedge.portfolio.contracts import PortfolioEquitySnapshot
from quantedge.risk import LossControlError, LossLimits, LossMonitor, LossStatus, Reason, RiskPolicy
from quantedge.risk.contracts import SizingLimits

MONDAY = date(2025, 3, 3)
OPEN = datetime(2025, 3, 3, 3, 45, tzinfo=UTC)
CLOSE = datetime(2025, 3, 3, 10, tzinfo=UTC)
PORTFOLIO = "fixture-account"


def loss_policy(**overrides):
    return RiskPolicy(
        schema_version="1.4.0",
        policy_id="synthetic-loss",
        max_market_age_seconds=60,
        max_account_age_seconds=10,
        sizing=SizingLimits(
            max_trade_risk_fraction="0.1",
            max_instrument_exposure_fraction="1",
            max_gross_exposure_fraction="1",
            max_open_risk_fraction="0.2",
        ),
        loss=LossLimits(
            **(
                {
                    "daily_halt_fraction": "0.02",
                    "weekly_halt_fraction": "0.03",
                    "drawdown_warning_fraction": "0.01",
                    "drawdown_review_fraction": "0.025",
                    "drawdown_halt_fraction": "0.10",
                    "max_valuation_age_seconds": 60,
                    "operator_ids": ("research-owner",),
                }
                | overrides
            )
        ),
    )


def calendar_entries():
    return tuple(
        TradingDayEntry(
            trading_date=MONDAY + timedelta(days=i),
            is_trading_day=i not in (5, 6),
            session=SessionSchedule() if i not in (5, 6) else None,
            availability_source="OBSERVED",
            availability_time_utc=OPEN - timedelta(days=1),
        )
        for i in range(9)
    )


@pytest.fixture
def calendar():
    return ExchangeCalendar.from_entries(calendar_entries())


def valuation(at, net_realized="0", net_unrealized="0", costs="0"):
    net_realized, net_unrealized, costs = map(Decimal, (net_realized, net_unrealized, costs))
    equity = 10000 + net_realized + net_unrealized
    cash = min(Decimal(0) + equity, Decimal(5000))
    return PortfolioEquitySnapshot(
        portfolio_id=PORTFOLIO,
        snapshot_time_utc=at,
        cash_balance=cash,
        reserved_cash=0,
        unsettled_cash=0,
        available_cash=cash,
        positions_market_value=equity - cash,
        total_equity=equity,
        gross_realized_pnl=net_realized + costs,
        net_realized_pnl=net_realized,
        gross_unrealized_pnl=net_unrealized,
        net_unrealized_pnl=net_unrealized,
        cumulative_transaction_costs=costs,
        gross_exposure=equity - cash,
        exposure_pct=None,
        open_positions_count=int(equity > cash),
        valuation_complete=True,
    )


def monitor(tmp_path, calendar, **overrides):
    return LossMonitor.initialize(
        tmp_path / "loss.sqlite",
        loss_policy(**overrides),
        valuation(OPEN),
        at=OPEN,
        calendar=calendar,
    )


def observe(control, calendar, at, realized="0", unrealized="0", costs="0"):
    return control.observe(valuation(at, realized, unrealized, costs), at=at, calendar=calendar)


def test_warning_review_and_inclusive_daily_weekly_limits(tmp_path, calendar):
    control = monitor(tmp_path, calendar)

    def marked(minute, realized, unrealized="0", costs="0"):
        return observe(
            control, calendar, OPEN + timedelta(minutes=minute), realized, unrealized, costs
        )

    warning = marked(1, "-40", "-60", "10")
    assert warning.status == LossStatus.WARNING and warning.drawdown == Decimal("0.01")
    daily = marked(2, "-70", "-130", "15")
    assert daily.reason == Reason.LOSS_DAILY_HALT and daily.daily_loss == Decimal("0.02")
    review = marked(3, "-100", "-150", "15")
    assert review.drawdown == Decimal("0.025") and review.reason == Reason.LOSS_DAILY_HALT
    weekly = marked(4, "-130", "-170", "20")
    assert weekly.reason == Reason.LOSS_WEEKLY_HALT and weekly.weekly_loss == Decimal("0.03")
    recovered_price = marked(5, "100")
    assert (
        recovered_price.reason == Reason.LOSS_WEEKLY_HALT and recovered_price.peak.equity == 10100
    )
    assert recovered_price.drawdown == recovered_price.daily_loss == 0
    review_only = LossMonitor.initialize(
        tmp_path / "review.sqlite",
        loss_policy(daily_halt_fraction="0.04"),
        valuation(OPEN),
        at=OPEN,
        calendar=calendar,
    )
    assert (
        observe(review_only, calendar, OPEN + timedelta(minutes=1), "-250").status
        == LossStatus.REVIEW
    )


def test_rollover_requires_observed_close_and_preserves_peak_and_week(tmp_path, calendar):
    control = monitor(tmp_path, calendar)
    observe(control, calendar, OPEN + timedelta(minutes=1), "500")
    monday = observe(control, calendar, CLOSE, "-200")
    assert monday.reason == Reason.LOSS_DAILY_HALT
    tuesday = observe(control, calendar, OPEN + timedelta(days=1), "-150")
    assert tuesday.day_baseline.equity == 9800 and not tuesday.daily_latched
    assert tuesday.week_baseline.equity == 10000 and tuesday.peak.equity == 10500
    assert tuesday.status == LossStatus.REVIEW
    for offset in range(1, 5):
        if offset > 1:
            observe(control, calendar, OPEN + timedelta(days=offset), "-300")
        previous = observe(control, calendar, CLOSE + timedelta(days=offset), "-300")
        assert previous.weekly_latched
    next_week = observe(control, calendar, OPEN + timedelta(days=7), "-300")
    assert next_week.week_baseline == previous.last_good
    assert not next_week.weekly_latched and next_week.peak.equity == 10500


def test_missing_close_does_not_reset_daily_baseline(tmp_path, calendar):
    control = monitor(tmp_path, calendar)
    observe(control, calendar, OPEN + timedelta(minutes=5), "-100")
    result = observe(control, calendar, OPEN + timedelta(days=1), "200")
    assert result.reason == Reason.LOSS_SESSION_GAP
    assert result.day_baseline.equity == 10000 and result.peak.equity == 10000


@pytest.mark.parametrize(
    ("kind", "reason"),
    [
        ("missing", Reason.LOSS_EVIDENCE_MISSING),
        ("stale", Reason.LOSS_EVIDENCE_STALE),
        ("stale_marks", Reason.LOSS_EVIDENCE_STALE),
        ("inconsistent", Reason.LOSS_EVIDENCE_INVALID),
        ("inconsistent_net", Reason.LOSS_EVIDENCE_INVALID),
        ("future", Reason.LOSS_EVIDENCE_INVALID),
        ("zero", Reason.LOSS_NONPOSITIVE_EQUITY),
        ("calendar", Reason.LOSS_CALENDAR_UNVERIFIED),
    ],
)
def test_bad_evidence_blocks_and_retains_proven_baselines(tmp_path, calendar, kind, reason):
    control = monitor(tmp_path, calendar)
    at = OPEN + timedelta(minutes=2)
    sample = valuation(at)
    if kind == "missing":
        sample = None
    elif kind == "stale":
        sample = valuation(OPEN)
    elif kind == "stale_marks":
        sample = sample.model_copy(update={"stale_instrument_ids": ("FIXTURE",)})
    elif kind == "inconsistent":
        sample = sample.model_copy(update={"cash_balance": Decimal(4)})
    elif kind == "inconsistent_net":
        sample = sample.model_copy(update={"net_realized_pnl": Decimal(1)})
    elif kind == "future":
        sample = valuation(at + timedelta(minutes=1), "1000")
    elif kind == "zero":
        sample = valuation(at, "-10000")
    elif kind == "calendar":
        calendar = ExchangeCalendar.from_entries(())
    state = control.observe(sample, at=at, calendar=calendar)
    assert state.reason == reason and state.admission.blocks_entries
    assert not state.valuation_valid and state.last_good.equity == state.peak.equity == 10000


def test_restart_preserves_hard_halt_and_reset_preserves_high_water_mark(tmp_path, calendar):
    path = tmp_path / "loss.sqlite"
    control = monitor(tmp_path, calendar)
    exact = observe(control, calendar, OPEN + timedelta(minutes=1), "-1000")
    assert exact.status == LossStatus.EMERGENCY_HALT and exact.reason == Reason.LOSS_DRAWDOWN_HALT
    with pytest.raises(LossControlError, match="already exists"):
        LossMonitor.initialize(path, loss_policy(), valuation(OPEN), at=OPEN, calendar=calendar)
    restored = LossMonitor.restore(path, loss_policy(), PORTFOLIO)
    assert restored.state() == exact
    observe(restored, calendar, CLOSE)
    for offset in range(1, 5):
        observe(restored, calendar, OPEN + timedelta(days=offset))
        observe(restored, calendar, CLOSE + timedelta(days=offset))
    at = OPEN + timedelta(days=7)
    next_week = observe(restored, calendar, at)
    assert next_week.emergency == Reason.LOSS_DRAWDOWN_HALT and not next_week.weekly_latched
    with pytest.raises(LossControlError, match="unauthorized"):
        restored.reset(at=at, operator_id="unknown", detail="test", pending_buy_ids=())
    with pytest.raises(LossControlError, match="working buys"):
        restored.reset(at=at, operator_id="research-owner", detail="test", pending_buy_ids=("BUY",))
    reset = restored.reset(
        at=at, operator_id="research-owner", detail="reconciled", pending_buy_ids=()
    )
    assert reset.status == LossStatus.NORMAL and reset.event == "reset"
    assert reset.peak == exact.peak and reset.week_baseline == next_week.week_baseline
    assert reset.previous_sha256 == next_week.admission.state_sha256
    assert LossMonitor.restore(path, loss_policy(), PORTFOLIO).state() == reset


def test_explicit_manual_and_system_halts_and_corrupt_journal(tmp_path, calendar):
    control = monitor(tmp_path, calendar)
    with pytest.raises(LossControlError, match="unauthorized"):
        control.emergency_halt(at=OPEN, operator_id="unknown", detail="test")
    manual = control.emergency_halt(at=OPEN, operator_id="research-owner", detail="review needed")
    assert manual.reason == Reason.LOSS_MANUAL_HALT and manual.actor == "research-owner"
    with pytest.raises(LossControlError, match="fresh recovered valuation"):
        control.reset(at=OPEN, operator_id="research-owner", detail="early", pending_buy_ids=())
    system = control.emergency_halt(at=OPEN, detail="synthetic external system signal")
    assert system.reason == Reason.LOSS_SYSTEM_HALT
    assert system.previous_sha256 == manual.admission.state_sha256
    path = tmp_path / "loss.sqlite"
    with pytest.raises(LossControlError):
        LossMonitor.restore(path, loss_policy(daily_halt_fraction="0.04"), PORTFOLIO)
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE loss_states SET sha = 'corrupt' WHERE seq = ?", (system.sequence,))
    with pytest.raises(LossControlError):
        LossMonitor.restore(path, loss_policy(), PORTFOLIO)
    with pytest.raises(LossControlError):
        LossMonitor.restore(tmp_path / "missing.sqlite", loss_policy(), PORTFOLIO)


def test_future_calendar_and_equity_perturbations_preserve_earlier_fingerprints(tmp_path, calendar):
    first = monitor(tmp_path, calendar)
    future_at = OPEN + timedelta(hours=2)
    future_revision = calendar_entries()[0].model_copy(
        update={
            "revision": 2,
            "availability_time_utc": future_at,
            "note": "later revision",
        }
    )
    revised = ExchangeCalendar.from_revision_log((*calendar_entries(), future_revision))
    second = LossMonitor.initialize(
        tmp_path / "second.sqlite",
        loss_policy(),
        valuation(OPEN),
        at=OPEN,
        calendar=revised,
    )
    at = OPEN + timedelta(minutes=1)
    left = observe(first, calendar, at, "-100")
    right = observe(second, revised, at, "-100")
    assert left.admission.state_sha256 == right.admission.state_sha256
    assert observe(second, revised, at, "-100") == right
    cutoff = at + timedelta(minutes=1)
    future1 = first.observe(valuation(future_at, "900"), at=cutoff, calendar=calendar)
    future2 = second.observe(valuation(future_at, "-900"), at=cutoff, calendar=revised)
    assert future1.admission.state_sha256 == future2.admission.state_sha256
    with pytest.raises(LossControlError, match="retroactively"):
        observe(first, calendar, at)


def test_two_session_accounting_equity_includes_marks_realized_loss_and_charges(tmp_path, calendar):
    from quantedge.portfolio import (
        AccountingPolicy,
        FeeScheduleRegistry,
        OrderSide,
        PortfolioAccountant,
        ProductType,
        TransactionCostEngine,
        build_synthetic_nse_equity_fee_schedule,
    )
    from quantedge.portfolio.accounting import MarketValuationQuote

    acct = PortfolioAccountant(
        policy=AccountingPolicy(initial_capital=Decimal(10000), portfolio_id=PORTFOLIO),
        cost_engine=TransactionCostEngine(
            registry=FeeScheduleRegistry((build_synthetic_nse_equity_fee_schedule(),))
        ),
        opened_at_utc=OPEN,
    )
    try:
        acct.seed_position(
            instrument_id="FIXTURE", quantity=10, average_price=Decimal(100), at_utc=OPEN
        )
        initial = acct.value_portfolio(as_of_utc=OPEN)
        assert initial.total_equity == 11000
        control = LossMonitor.initialize(
            tmp_path / "accounting.sqlite",
            loss_policy(weekly_halt_fraction="0.02"),
            initial,
            at=OPEN,
            calendar=calendar,
        )
        at = OPEN + timedelta(minutes=1)
        acct.admit_and_reserve_sell(
            order_id="fixture_sale",
            instrument_id="FIXTURE",
            quantity=5,
            product_type=ProductType.DELIVERY,
            at_utc=at,
        )
        fill = acct.apply_fill_atomically(
            order_id="fixture_sale",
            fill_id="fixture_sale_fill",
            instrument_id="FIXTURE",
            side=OrderSide.SELL,
            quantity=5,
            execution_price=Decimal(90),
            slippage_per_share=Decimal(0),
            order_remaining_after_fill=0,
            at_utc=at,
        )
        assert fill.accepted
        acct.update_market_quotes(
            (
                MarketValuationQuote(
                    instrument_id="FIXTURE", price=Decimal(78), observed_at_utc=CLOSE
                ),
            )
        )
        closing = acct.risk_valuation(as_of_utc=CLOSE, max_quote_age_seconds=60)
        assert closing.gross_realized_pnl == -50 and closing.net_unrealized_pnl == -110
        assert closing.cumulative_transaction_costs > 0 and closing.unsettled_cash > 0
        assert closing.total_equity == 11000 - 160 - closing.cumulative_transaction_costs
        first = control.observe(closing, at=CLOSE, calendar=calendar)
        assert first.status == LossStatus.WARNING

        at = OPEN + timedelta(days=1)
        acct.update_market_quotes(
            (MarketValuationQuote(instrument_id="FIXTURE", price=Decimal(55), observed_at_utc=at),)
        )
        opening = acct.risk_valuation(as_of_utc=at, max_quote_age_seconds=60)
        second = control.observe(opening, at=at, calendar=calendar)
        assert second.day_baseline.equity == closing.total_equity
        assert closing.total_equity - opening.total_equity == 115
        assert second.reason == Reason.LOSS_WEEKLY_HALT and not second.daily_latched
        acct.cash_ledger.verify_reconciliation()
    finally:
        acct.close()
