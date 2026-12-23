"""Repeat six governed intraday and emergency synthetic scenarios."""

from __future__ import annotations

import json
import resource
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pydantic import BaseModel
from scripts.benchmark_phase5d1d import verify_accounting
from tests.unit.test_causal_session_governance import bar
from tests.unit.test_governed_intraday import (
    CLOSE,
    MINUTE,
    NOW,
    SYMBOL,
    clock,
    entry,
    intraday_fixture,
    scenario_bars,
)
from tests.unit.test_governed_replay import concentration

from quantedge.backtesting.governed_replay import run_governed_replay
from quantedge.portfolio import OrderSide, OrderType
from quantedge.risk import fingerprint

SCENARIOS = (
    "multi_owner_square_off",
    "partial_then_complete",
    "unresolved_liquidity",
    "account_emergency",
    "mixed_product_square_off",
    "handoff_failure",
)


def run(path: Path, scenario: str) -> dict[str, object]:
    armed = False

    def inject(stage):
        nonlocal armed
        if armed and stage == "after_governed_liquidation_reservation":
            armed = False
            raise RuntimeError("synthetic handoff fault")

    fixture = intraday_fixture(path, hook=inject)
    sim, book, monitor, registry, refs, calendar = fixture
    owners = {
        "partial_then_complete": ("fixture",),
        "unresolved_liquidity": ("fixture",),
        "account_emergency": ("delivery", "fixture", "other"),
        "mixed_product_square_off": ("delivery", "fixture", "other"),
        "handoff_failure": ("fixture",),
    }.get(scenario, ("fixture", "other"))
    if scenario == "account_emergency":
        tape = (
            bar(NOW, SYMBOL),
            bar(NOW + MINUTE, SYMBOL, volume=200),
            bar(NOW + 2 * MINUTE, SYMBOL, closing=102, volume=200),
            bar(NOW + 3 * MINUTE, SYMBOL, closing=102),
        )
    else:
        tape = (
            *scenario_bars(),
            bar(
                CLOSE - 2 * MINUTE,
                SYMBOL,
                closing=102,
                volume=50 if scenario in {"partial_then_complete", "unresolved_liquidity"} else 200,
            ),
            clock(CLOSE - MINUTE)
            if scenario == "unresolved_liquidity"
            else bar(CLOSE - MINUTE, SYMBOL, closing=102, volume=200),
            bar(
                CLOSE, SYMBOL, closing=102, volume=0 if scenario == "unresolved_liquidity" else 200
            ),
        )
    checkpoints = []

    def propose(observation):
        nonlocal armed
        at = observation.decision_time_utc
        if observation is tape[1]:
            armed = scenario == "handoff_failure"
            if scenario == "account_emergency":
                sim.coordinate_emergency_liquidation(
                    at=at,
                    operator_id="research-owner",
                    detail="synthetic risk reduction",
                    registry=registry,
                )
        positions = []
        active = sim.active_orders_snapshot(SYMBOL)
        for owner in owners:
            ledger = book.position_ledger
            quantity = ledger.quantity_for_owner(SYMBOL, owner)
            positions.append(
                {
                    "strategy_id": owner,
                    "product": ledger.product_for_owner(SYMBOL, owner),
                    "quantity": quantity,
                    "reserved": ledger.reserved_for_owner(SYMBOL, owner),
                    "without_eligible_stop": quantity
                    - sum(
                        order.remaining_quantity
                        for order in active
                        if order.strategy_id == owner
                        and order.side == OrderSide.SELL
                        and order.order_type == OrderType.STOP_MARKET
                        and not order.stop_triggered
                        and order.earliest_executable_time_utc <= at
                    ),
                    "lots": tuple(
                        lot
                        for lot in ledger.get_position(SYMBOL).open_lots
                        if lot.strategy_id == owner
                    ),
                }
            )
        checkpoints.append(
            {
                "at": at,
                "positions": positions,
                "active_orders": active,
                "equity": book.value_portfolio(as_of_utc=at, record=False),
                "loss": monitor.state(),
            }
        )
        if observation is tape[0]:
            return tuple(
                entry(
                    owner,
                    at=at,
                    quantity=10
                    if scenario in {"partial_then_complete", "unresolved_liquidity"}
                    else 5,
                )
                for owner in owners
            )
        return ()

    try:
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            instruments=refs,
            loss_monitor=monitor,
            batches=tape,
            propose=propose,
            concentration=concentration,
        )
        at = tape[-1].decision_time_utc
        accounting = book.build_report(final_as_of_utc=at)
        verify_accounting(result, accounting)
        rows = accounting.owner_positions
        if (
            any(row.quantity != sum(lot.remaining_qty for lot in row.lots) for row in rows)
            or sum(row.quantity for row in rows) != book.position_for(SYMBOL)
            or sum(row.reserved_sell_quantity for row in rows) != sim.reserved_sell_for(SYMBOL)
        ):
            raise ValueError("Owner lots and reservations do not reconcile with the account.")
        expected_fills, expected_residual, expected_reserved = {
            "multi_owner_square_off": (4, 0, 0),
            "partial_then_complete": (3, 0, 0),
            "unresolved_liquidity": (2, 5, 0),
            "account_emergency": (6, 0, 0),
            "mixed_product_square_off": (5, 5, 5),
            "handoff_failure": (1, 5, 0),
        }[scenario]
        if (
            len(result.execution.fills) != expected_fills
            or book.position_for(SYMBOL) != expected_residual
            or sim.reserved_sell_for(SYMBOL) != expected_reserved
        ):
            raise ValueError(f"Unexpected benchmark lifecycle for {scenario}.")
        orders = {order.order_id: order for order in result.execution.final_orders}
        handoff_exposure = []
        for event in result.execution.liquidation_events:
            if event.status != "exit_pending":
                continue
            for oid in event.exit_order_ids:
                order = orders[oid]
                fills = [fill for fill in result.execution.fills if fill.order_id == oid]
                # Count from handoff to recognition. Price movement within the interval is unknown.
                share_seconds = (
                    sum(
                        Decimal(str((fill.recognized_at_utc - event.at_utc).total_seconds()))
                        * fill.quantity
                        for fill in fills
                    )
                    + Decimal(str((at - event.at_utc).total_seconds())) * order.remaining_quantity
                )
                handoff_exposure.append((oid, event.scope, share_seconds))
        return {
            "scenario": scenario,
            "batches": len(tape),
            "candles": sum(len(batch.observations) for batch in tape),
            "fingerprints": (
                result.replay_sha256,
                fingerprint(result.execution),
                fingerprint(accounting),
            ),
            "equity": accounting.final_equity_snapshot,
            "owners": accounting.owner_positions,
            "decisions": result.decisions,
            "orders": result.execution.final_orders,
            "audit_events": result.execution.audit_events,
            "fills": result.execution.fills,
            "initial_protection": result.execution.protection,
            "liquidation": result.execution.liquidation_events,
            "handoff_share_seconds_to_recognition_or_end": handoff_exposure,
            "loss_transitions": result.loss_transitions,
            "final_loss": result.final_loss,
            "checkpoints": checkpoints,
        }
    finally:
        book.close()


def main() -> None:
    scenarios = []
    with TemporaryDirectory(prefix="qe-5d2c-") as tmp:
        for scenario in SCENARIOS:
            evidence = []
            seconds = []
            for repeat in range(2):
                start = perf_counter()
                evidence.append(run(Path(tmp) / f"{scenario}-{repeat}.sqlite", scenario))
                seconds.append(perf_counter() - start)
            if evidence[0] != evidence[1]:
                raise ValueError(f"Non-deterministic results for {scenario}.")
            scenarios.append(evidence[0] | {"seconds": seconds})
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(
        json.dumps(
            {
                "benchmark_schema": "5D.2C.1",
                "peak_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
                "scenarios": scenarios,
            },
            default=lambda obj: (
                obj.model_dump(mode="json") if isinstance(obj, BaseModel) else str(obj)
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
