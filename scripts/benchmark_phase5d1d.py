"""Repeat the four local governed execution scenarios and print replay evidence as JSON."""

from __future__ import annotations

import json
import resource
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from tests.unit.test_governed_replay import StressScenario, simulate_stress, stress_observations
from tests.unit.test_protection_failure_recovery import (
    protection_failure_observations,
    simulate_protection_failure,
)

from quantedge.backtesting.execution_sim import SimulationExecutionPolicy
from quantedge.backtesting.governed_replay import GovernedReplayResult
from quantedge.backtesting.liquidity import LiquidityPolicy, compute_bar_share_budget
from quantedge.backtesting.orders import FillRecord, SimulatedOrder
from quantedge.portfolio import AccountingReport, OrderSide
from quantedge.risk import fingerprint
from quantedge.strategies.contracts import CandleObservation


def elapsed_seconds(start: datetime, end: datetime | None) -> int | None:
    return None if end is None else int((end - start).total_seconds())


def first_opportunity(
    order: SimulatedOrder,
    observations: tuple[CandleObservation, ...],
    liquidity: LiquidityPolicy,
) -> CandleObservation | None:
    # Both fixture feeds consist of complete raw one-minute bars for verified instruments
    # and sessions. Opening a full eligible bar still does not imply a stop trigger or fill.
    return min(
        (
            bar
            for bar in observations
            if bar.instrument_id == order.instrument_id
            and bar.bar_open_time_utc >= order.earliest_executable_time_utc
            and compute_bar_share_budget(
                bar_volume=bar.volume, is_complete=bar.is_complete, policy=liquidity
            )
            >= order.lot_size
        ),
        key=lambda bar: (bar.effective_availability_time_utc, bar.bar_open_time_utc),
        default=None,
    )


def order_timeline(
    order: SimulatedOrder, fill: FillRecord | None, opportunity: CandleObservation | None
) -> dict[str, datetime | None]:
    return {
        "submitted": order.created_at_utc,
        "earliest_eligible": order.earliest_executable_time_utc,
        "first_observed_eligible_open": None
        if opportunity is None
        else opportunity.bar_open_time_utc,
        "first_opportunity_available": (
            None if opportunity is None else opportunity.effective_availability_time_utc
        ),
        "actual_fill": None if fill is None else fill.fill_time_utc,
        "actual_fill_recognized": None if fill is None else fill.recognized_at_utc,
    }


def protection_timelines(
    result: GovernedReplayResult,
    observations: tuple[CandleObservation, ...],
    liquidity: LiquidityPolicy,
) -> list[dict[str, object]]:
    report = result.execution
    fills_by_order = {fill.order_id: fill for fill in report.fills}
    accepted = {order.intent_id: order for order in report.final_orders if order.accepted_at_utc}
    failures = {row.entry_fill_id: row for row in report.protection_failures}
    rows = []
    for entry in (fill for fill in report.fills if fill.side == OrderSide.BUY):
        stop = accepted.get(f"protect_{entry.fill_id}")
        recovery = accepted.get(f"recover_{entry.fill_id}")
        exit_order = stop or recovery
        opportunity = (
            None if exit_order is None else first_opportunity(exit_order, observations, liquidity)
        )
        exit_fill = None if exit_order is None else fills_by_order.get(exit_order.order_id)
        terminal = result.final_equity.snapshot_time_utc
        protection_end = (
            stop.earliest_executable_time_utc
            if stop is not None
            else exit_fill.fill_time_utc
            if exit_fill is not None
            else terminal
        )
        rows.append(
            {
                "instrument": entry.instrument_id,
                "entry_fill": entry.fill_id,
                "entry_quantity": entry.quantity,
                "modeled_entry": entry.fill_time_utc,
                "entry_recognized": entry.recognized_at_utc,
                "stop": order_timeline(stop, exit_fill, opportunity) if stop is not None else None,
                "recovery": (
                    order_timeline(recovery, exit_fill, opportunity)
                    if recovery is not None
                    else None
                ),
                "seconds_without_eligible_protection": elapsed_seconds(
                    entry.fill_time_utc, protection_end
                ),
                "protection_interval_ended_by": (
                    "earliest_stop_eligibility"
                    if stop is not None
                    else "liquidation_without_stop"
                    if exit_fill is not None
                    else "end_of_observation"
                ),
                "seconds_to_first_observed_eligible_open": elapsed_seconds(
                    entry.fill_time_utc,
                    None if opportunity is None else opportunity.bar_open_time_utc,
                ),
                "seconds_to_observation_availability": elapsed_seconds(
                    entry.fill_time_utc,
                    None if opportunity is None else opportunity.effective_availability_time_utc,
                ),
                "protection_failure": (
                    None
                    if entry.fill_id not in failures
                    else failures[entry.fill_id].model_dump(mode="json")
                ),
            }
        )
    return rows


def verify_accounting(result: GovernedReplayResult, account: AccountingReport) -> None:
    equity = result.final_equity
    if not (
        equity == account.final_equity_snapshot
        and equity.total_equity == equity.cash_balance + equity.positions_market_value
        and equity.total_equity
        == account.initial_capital + equity.net_realized_pnl + equity.net_unrealized_pnl
        and equity.cumulative_transaction_costs == account.cumulative_transaction_costs
        and account.cumulative_transaction_costs
        == equity.gross_realized_pnl
        + equity.gross_unrealized_pnl
        - equity.net_realized_pnl
        - equity.net_unrealized_pnl
        and equity.available_cash
        == equity.cash_balance - equity.reserved_cash - equity.unsettled_cash
    ):
        raise ValueError("Benchmark accounting failed to reconcile.")


def measure(path: Path, scenario: StressScenario | None) -> dict[str, object]:
    batches = (
        protection_failure_observations() if scenario is None else stress_observations(scenario)
    )
    runtime = []
    digests = []
    for run in range(2):
        start = perf_counter()
        journal = path / f"{scenario or 'protection-failure'}-{run}.sqlite"
        if scenario is None:
            result, account = simulate_protection_failure(journal)
        else:
            result, account = simulate_stress(journal, scenario=scenario)
        runtime.append(perf_counter() - start)
        verify_accounting(result, account)
        digests.append(
            {
                "replay": result.replay_sha256,
                "execution": fingerprint(result.execution),
                "accounting": fingerprint(account),
            }
        )
    if digests[0] != digests[1]:
        raise ValueError(f"Benchmark fingerprints diverged for {scenario}.")
    report = result.execution
    diagnostics = report.protection
    if diagnostics is None:
        raise ValueError("Benchmark protection diagnostics are missing.")
    liquidity = SimulationExecutionPolicy().liquidity_policy
    confirmed_mae: Decimal = diagnostics.max_confirmed_adverse_excursion_inr_per_share
    possible_mae: Decimal = diagnostics.max_possible_adverse_excursion_inr_per_share
    return {
        "scenario": scenario or "protection_failure_recovery",
        "batches": result.batches,
        "candles": sum(len(batch.observations) for batch in batches),
        "intermediate_crash_batches": None if scenario is None else scenario.idle_batches,
        "crash_entry_processing_delay_seconds": (
            None if scenario is None else scenario.processing_delay_minutes * 60
        ),
        "risk_policy_sha256": result.policy_sha256,
        "execution_policy_sha256": result.execution_policy_sha256,
        "observation_sha256": result.observation_sha256,
        "decisions": [(decision.status.value, decision.quantity) for decision in result.decisions],
        "orders": [
            {
                "instrument": order.instrument_id,
                "strategy": order.strategy_id,
                "side": order.side,
                "type": order.order_type,
                "status": order.status,
                "requested": order.requested_quantity,
                "filled": order.filled_quantity,
            }
            for order in report.final_orders
        ],
        "timelines": protection_timelines(
            result, tuple(bar for batch in batches for bar in batch.observations), liquidity
        ),
        "max_confirmed_adverse_inr_per_share": confirmed_mae,
        "max_possible_adverse_inr_per_share": possible_mae,
        "equity": result.final_equity.model_dump(mode="json"),
        "peak_sampled_held_and_pending_inr": result.peak_held_and_pending_inr,
        "peak_sampled_planned_risk_inr": result.peak_planned_risk_inr,
        "halt_transitions": [
            (item.status.value, item.reason.value) for item in result.loss_transitions
        ],
        "seconds": runtime,
        "fingerprints": digests,
    }


def main() -> None:
    with TemporaryDirectory(prefix="quantedge-5d1d-") as directory:
        scenarios = [measure(Path(directory), scenario) for scenario in (*StressScenario, None)]
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(
        json.dumps(
            {
                "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
                "scenarios": scenarios,
            },
            indent=2,
            default=str,
        )
    )


if __name__ == "__main__":
    main()
