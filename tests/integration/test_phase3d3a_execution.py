"""Numerical evidence and lifecycle regression for the managed replay path."""

from datetime import timedelta
from decimal import Decimal

from quantedge.backtesting.fingerprints import verify_run_fingerprints
from quantedge.backtesting.orders import OrderStatus
from quantedge.portfolio import OrderType

from .phase3d_fixture import bar, scenarios
from .test_phase3d_intraday import run_case


def test_delayed_recognition_reports_ambiguous_entry_low_and_confirmed_later_breach(tmp_path):
    strategy, bars = scenarios()[0]
    bars[6] = bar(103, low=98, delay=30)
    bars[7] = bar(101, low=99)
    bars[8] = bar(97)
    replay = run_case(tmp_path, strategy, bars, persist=True)
    result = replay()
    report = result.execution_report
    audit = report.protection
    entry, sale = report.fills
    assert (entry.execution_price, sale.execution_price) == (Decimal("103"), Decimal("97"))
    assert audit.max_unprotected_quantity == entry.quantity == 48
    assert audit.max_recognition_delay_microseconds == 90_000_000
    assert audit.max_initial_exposure_microseconds == 120_000_000
    assert audit.confirmed_breach_candles == audit.ambiguous_breach_candles == 1
    assert audit.max_confirmed_adverse_excursion_inr_per_share == Decimal("4")
    assert audit.max_possible_adverse_excursion_inr_per_share == Decimal("5")
    interval = audit.recent_initial_intervals[0]
    assert interval.ended_at_utc == sale.fill_time_utc
    assert interval.end_reason == "stop_eligible"
    assert audit == replay().execution_report.protection
    assert verify_run_fingerprints(result)
    assert result.manifest.universe_provenance.kind == "synthetic_exploratory"


def test_entry_candle_close_confirms_breach_even_when_low_ordering_is_unknown(tmp_path):
    strategy, bars = scenarios()[0]
    bars[6] = bar(100, opening=103, low=96)
    bars[7] = bar(102)
    result = run_case(tmp_path, strategy, bars)()
    audit = result.execution_report.protection
    assert audit.confirmed_breach_candles == 1
    assert audit.ambiguous_breach_candles == 0
    assert audit.max_confirmed_adverse_excursion_inr_per_share == Decimal("3")
    assert audit.max_possible_adverse_excursion_inr_per_share == Decimal("7")


def test_opening_target_precedes_inferred_intrabar_stop(tmp_path):
    strategy, bars = scenarios()[2]
    bars[7] = bar(92, opening=94, high=95, low=88)
    result = run_case(tmp_path, strategy, bars)()
    _, sale = result.execution_report.fills
    assert sale.execution_price == Decimal("94")
    assert sale.fill_time_utc == sale.bar_open_time_utc
    stop = next(
        o for o in result.execution_report.final_orders if o.order_type == OrderType.STOP_MARKET
    )
    assert stop.status == OrderStatus.CANCELLED and not stop.stop_triggered


def test_partially_triggered_stop_remains_marketable_and_target_is_cancelled(tmp_path):
    strategy, bars = scenarios()[2]
    bars[7] = bar(92, high=95, low=88, volume=200)
    bars.append(bar(98))
    result = run_case(tmp_path, strategy, bars)()
    entry, partial, remaining = result.execution_report.fills
    assert partial.quantity == 20
    assert remaining.quantity == entry.quantity - partial.quantity
    assert partial.order_id == remaining.order_id
    assert remaining.execution_price == Decimal("98")
    assert remaining.fill_time_utc == remaining.bar_open_time_utc
    target = next(
        o for o in result.execution_report.final_orders if o.order_type == OrderType.LIMIT
    )
    assert target.status == OrderStatus.CANCELLED and target.filled_quantity == 0


def test_terminal_ioc_without_eligible_bar_releases_cash_reservation(tmp_path):
    strategy, bars = scenarios()[0]
    result = run_case(
        tmp_path,
        strategy,
        bars,
        configure=lambda cfg: cfg.model_copy(
            update={"end_time_utc": cfg.start_time_utc + timedelta(minutes=5)}
        ),
    )()
    assert len(result.signals) == 1
    assert not result.execution_report.fills
    assert result.execution_report.final_orders[0].status == OrderStatus.CANCELLED
    assert result.accounting_report.final_reserved_cash == 0
