"""Repeat verified synthetic warehouse replay and scaled-down adversarial cases."""

from __future__ import annotations

import json
import resource
import sys
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pydantic import BaseModel
from scripts.benchmark_phase5d1d import verify_accounting
from tests.integration.test_governed_warehouse import (
    MINUTE,
    OPEN,
    SYMBOL,
    binding,
    setup,
)
from tests.unit.test_causal_session_governance import delay
from tests.unit.test_governed_intraday import clock
from tests.unit.test_governed_replay import batch

from quantedge.backtesting import BacktestGovernanceError, FixedLotSyntheticIntentProposer
from quantedge.backtesting.execution_sim import OhlcExecutionSimulator
from quantedge.backtesting.governed_replay import run_governed_replay
from quantedge.portfolio import (
    FeeScheduleRegistry,
    PortfolioAccountant,
    TransactionCostEngine,
)
from quantedge.research.governed_warehouse import GovernedWarehouseEmergency
from quantedge.risk import ConcentrationEvidence, InstrumentEvidence, LossMonitor

CASES = (
    "delivery",
    "intraday",
    "mixed_owners",
    "reduced_request",
    "missing_sector",
    "stale_revalidation",
    "unresolved_close",
    "scoped_emergency",
    "protection_recovery",
    "proposer_bypass",
)


def comparison(fixture, warehouse_result, journal: Path, *, close_delay_seconds=0):
    """Compare direct local execution on equivalent minute data and risk inputs."""
    args = fixture.arguments
    config, risk = args["config"], args["risk_policy"]
    registry = args["registry"]
    calendar = args["reference_repository"].load_calendar()
    with closing(
        PortfolioAccountant(
            policy=config.accounting_policy,
            opened_at_utc=OPEN,
            settlement_calendar=args["settlement_calendar"],
            cost_engine=TransactionCostEngine(registry=FeeScheduleRegistry(config.fee_schedules)),
        )
    ) as account:
        monitor = LossMonitor.initialize(
            journal, risk, account.latest_equity_snapshot, at=OPEN, calendar=calendar
        )
        sim = OhlcExecutionSimulator(
            policy=config.execution_policy,
            accountant=account,
            loss_monitor=monitor,
            governed_policy=risk,
        )
        proposals = tuple(row.proposal for row in warehouse_result.intents)
        tape = []
        for n in range(14):
            price = (100, 101, 100, 102, 100)[n % 5] if n < 5 else 100
            observed = batch(OPEN + (n + 1) * MINUTE, (SYMBOL, price, price, price, 200))
            if n == 13 and close_delay_seconds:
                tape.append(clock(observed.decision_time_utc))
                observed = delay(observed, close_delay_seconds)
            tape.append(observed)
        if tape[-1].decision_time_utc != config.end_time_utc:
            tape.append(clock(config.end_time_utc))
        result = run_governed_replay(
            sim,
            calendar=calendar,
            registry=registry,
            loss_monitor=monitor,
            batches=tape,
            instruments={
                SYMBOL: InstrumentEvidence(
                    instrument=registry.get(SYMBOL),
                    reference_id=fixture.snapshot.snapshot_id,
                    available_at_utc=OPEN,
                )
            },
            propose=lambda observation: tuple(
                proposal
                for proposal in proposals
                if proposal.intent.processing_time_utc == observation.decision_time_utc
            ),
            concentration=lambda _: ConcentrationEvidence(classifications=args["sectors"]),
        )
        accounting = account.build_report(final_as_of_utc=config.end_time_utc)
        if (
            result.execution.fills != warehouse_result.replay.execution.fills
            or result.final_equity != warehouse_result.replay.final_equity
            or accounting.owner_positions != warehouse_result.accounting.owner_positions
        ):
            raise ValueError("Equivalent local and warehouse economic outcomes diverged.")
        return {
            "fills": result.execution.fills,
            "final_equity": result.final_equity,
            "owners": accounting.owner_positions,
            "replay_sha256": result.replay_sha256,
        }


def synthetic_fixture(path: Path, name: str):
    options = {
        "intraday": {"owners": ("other",)},
        "mixed_owners": {"owners": ("fixture", "other")},
        "reduced_request": {"requests": {"fixture": 100}},
        "stale_revalidation": {"delayed": {5: 1}},
        "unresolved_close": {
            "owners": ("other",),
            "missing": (11,),
            "zero": (12,),
            "delayed": {13: 1},
        },
        "scoped_emergency": {"owners": ("fixture", "other")},
    }.get(name, {})
    return setup(path, **options)


def scenario(fixture, case: str):
    class SpoofedOwner(FixedLotSyntheticIntentProposer):
        def propose_intents(self, **kwargs):
            return tuple(
                intent.model_copy(update={"strategy_id": "foreign"})
                for intent in super().propose_intents(**kwargs)
            )

    def install_fault(stage):
        if stage == "after_governed_protect_reservation":
            raise RuntimeError("synthetic protection fault")

    strategies = ()
    if case == "proposer_bypass":
        strategies = (binding("fixture", proposer=SpoofedOwner(quantity_per_signal=5)),)
        try:
            fixture.run(strategies=strategies)
        except BacktestGovernanceError as exc:
            return {
                "scenario": case,
                "blocked": True,
                "reason": str(exc),
                "snapshot": fixture.snapshot.snapshot_id,
            }
        raise ValueError("Spoofed order escaped governed admission.")

    kwargs = {}
    if case == "missing_sector":
        kwargs["sectors"] = ()
    if case == "stale_revalidation":
        kwargs["risk_policy"] = fixture.arguments["risk_policy"].model_copy(
            update={"max_market_age_seconds": 60}
        )
    if case == "protection_recovery":
        kwargs["_commit_fault_hook"] = install_fault
    if case == "scoped_emergency":
        from quantedge.backtesting.orders import LiquidationScope
        from quantedge.portfolio import ProductType

        kwargs["emergency_commands"] = (
            GovernedWarehouseEmergency(
                at_utc=OPEN + 7 * MINUTE,
                operator_id="research-owner",
                detail="synthetic emergency",
                scope=(
                    LiquidationScope(
                        strategy_id="fixture",
                        instrument_id=SYMBOL,
                        product_type=ProductType.DELIVERY,
                    ),
                ),
            ),
        )
    replay = fixture.run(**kwargs)
    verify_accounting(replay.replay, replay.accounting)
    rows = replay.accounting.owner_positions
    equity = replay.replay.final_equity
    if (
        sum(row.cumulative_fees for row in rows) != equity.cumulative_transaction_costs
        or sum(row.net_realized_pnl for row in rows) != equity.net_realized_pnl
        or sum((row.net_unrealized_pnl for row in rows), Decimal(0)) != equity.net_unrealized_pnl
    ):
        raise ValueError("Synthetic warehouse owner accounting does not reconcile.")
    expected_fills = {
        "delivery": 1,
        "intraday": 2,
        "mixed_owners": 3,
        "reduced_request": 1,
        "missing_sector": 0,
        "stale_revalidation": 0,
        "unresolved_close": 1,
        "scoped_emergency": 4,
        "protection_recovery": 2,
    }
    if len(replay.replay.execution.fills) != expected_fills[case]:
        raise ValueError(f"{case} did not exercise the expected fills.")
    return {"scenario": case, "result": replay, "result_sha256": replay.result_sha256}


def main() -> None:
    scenarios = []
    with TemporaryDirectory(prefix="qe-5d2d-") as tmp:
        for case in CASES:
            started = perf_counter()
            fixture = synthetic_fixture(Path(tmp) / case, case)
            seal_elapsed = perf_counter() - started
            pairs = []
            timings = []
            for _ in range(2):
                started = perf_counter()
                pairs.append(scenario(fixture, case))
                timings.append(perf_counter() - started)
            if pairs[0] != pairs[1]:
                raise ValueError(f"{case} did not reproduce complete evidence.")
            row = pairs[0] | {"replay_seconds": timings, "fixture_seconds": seal_elapsed}
            if case == "delivery":
                row["equivalent_local_replay"] = comparison(
                    fixture, pairs[0]["result"], Path(tmp) / "local.sqlite"
                )
            scenarios.append(row)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(
        json.dumps(
            {
                "benchmark_schema": "5D.2D.1",
                "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
                "scenarios": scenarios,
            },
            indent=2,
            default=lambda obj: (
                obj.model_dump(mode="json") if isinstance(obj, BaseModel) else str(obj)
            ),
        )
    )


if __name__ == "__main__":
    main()
