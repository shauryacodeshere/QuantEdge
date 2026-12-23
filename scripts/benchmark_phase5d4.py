"""Reproduce the three Phase 5D.4 remediations using independently sealed fixtures."""

from __future__ import annotations

import json
import resource
import sys
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pydantic import BaseModel
from scripts.benchmark_phase5d1d import verify_accounting
from scripts.benchmark_phase5d2d import comparison
from tests.integration.test_governed_warehouse import CLOSE, OPEN, PEER, SYMBOL, binding, setup
from tests.integration.test_phase5d4_remediation import audit_announced_delisting, run_build
from tests.unit.test_pretrade_risk import instrument

from quantedge.market_data import InstrumentRegistry
from quantedge.market_data.strategy_metadata import project_strategy_instrument
from quantedge.portfolio import ProductType
from quantedge.research.governed_warehouse import GovernedStrategyBinding, GovernedWarehouseResult
from quantedge.strategies import BarCountProbeStrategy

CASES = (
    "independent_seals",
    "on_time",
    "delayed_one_second",
    "grace_boundary",
    "expired_close",
    "valuation_age_bound",
    "staggered_held_close",
    "future_metadata",
)


def run_case(path: Path, case: str, repeat: int) -> GovernedWarehouseResult:
    layout = {"buckets": 1 if repeat == 0 else 16, "reverse_instruments": bool(repeat)}
    if case in ("independent_seals", "staggered_held_close"):
        delays = {(13, SYMBOL): 1, (13, PEER): 5} if case == "staggered_held_close" else None
        fixture = setup(
            path, symbols=(SYMBOL, PEER), owners=("fixture", "other"), delayed=delays, **layout
        )
        if case == "independent_seals":
            return run_build(fixture)
        policy = fixture.arguments["risk_policy"]
        budgets = tuple(
            row.model_copy(update={"product_type": ProductType.DELIVERY})
            for row in policy.allocation.strategies
        )
        policy = policy.model_copy(
            update={"allocation": policy.allocation.model_copy(update={"strategies": budgets})}
        )
        return fixture.run(
            risk_policy=policy, strategies=(binding("fixture"), binding("other", name=PEER))
        )
    if case == "future_metadata":
        event = audit_announced_delisting()
        canonical = instrument(delisting_date=event.effective_date, lifecycle_events=(event,))
        registry = InstrumentRegistry.from_instruments((canonical,))
        fixture = setup(path, lifecycle=(event,), warmup=0, **layout)

        class LookAheadProbe(BarCountProbeStrategy):
            def on_market_observation(self, batch, context):
                signals = super().on_market_observation(batch, context)
                metadata = context.get_instrument_metadata(SYMBOL)
                return signals if metadata.delisting_date is not None else ()

        return fixture.run(
            registry=registry,
            strategies=(
                GovernedStrategyBinding(
                    LookAheadProbe(
                        strategy_id="fixture",
                        target_instrument_id=SYMBOL,
                        emit_every_n_bars=1,
                        record_observations=False,
                    ),
                    5,
                    100,
                ),
            ),
        )
    options = {
        "on_time": {},
        "delayed_one_second": {"delayed": {13: 1}},
        "grace_boundary": {"delayed": {13: 5}},
        "expired_close": {"delayed": {13: 6}, "sessions": 2},
        "valuation_age_bound": {"delayed": {13: 4}, "max_valuation_age": 3},
    }[case]
    fixture = setup(path, **layout, **options)
    result = fixture.run()
    if case == "grace_boundary":
        comparison(fixture, result, path / "local-comparison.sqlite", close_delay_seconds=5)
    return result


def reconcile(result: GovernedWarehouseResult, case: str) -> None:
    verify_accounting(result.replay, result.accounting)
    equity = result.replay.final_equity
    rows = result.accounting.owner_positions
    if (
        sum(row.cumulative_fees for row in rows) != equity.cumulative_transaction_costs
        or sum(row.net_realized_pnl for row in rows) != equity.net_realized_pnl
        or sum(row.net_unrealized_pnl for row in rows) != equity.net_unrealized_pnl
        or equity.total_equity != equity.cash_balance + equity.positions_market_value
    ):
        raise ValueError(f"Owner and portfolio financial evidence disagree in {case}.")
    expected_coverage = {
        "independent_seals": 28,
        "on_time": 14,
        "delayed_one_second": 14,
        "grace_boundary": 14,
        "expired_close": 27,
        "valuation_age_bound": 13,
        "staggered_held_close": 28,
        "future_metadata": 14,
    }
    if result.coverage.eligible_valuation_minutes != expected_coverage[case]:
        raise ValueError(f"Unexpected closing evidence in {case}.")
    if case == "future_metadata" and (result.intents or result.replay.execution.fills):
        raise ValueError("Withheld future metadata influenced the strategy.")
    if case == "staggered_held_close":
        closing = result.replay.final_loss.last_good.closing
        if closing is None or {row.available_at_utc for row in closing.marks} != {
            CLOSE + timedelta(seconds=1),
            CLOSE + timedelta(seconds=5),
        }:
            raise ValueError("Staggered marks were not carried into one closing receipt.")


def main() -> None:
    scenarios = []
    with TemporaryDirectory(prefix="qe-5d4-") as directory:
        for case in CASES:
            pair = []
            durations = []
            for repeat in range(2):
                start = perf_counter()
                result = run_case(Path(directory) / f"{case}-{repeat}", case, repeat)
                reconcile(result, case)
                durations.append(perf_counter() - start)
                pair.append(result)
            first, second = pair
            # Exclude ancillary provenance only through the artifact's versioned identity contract.
            for field in (
                "logical_dataset_sha256",
                "replay_sha256",
                "execution_sha256",
                "accounting_sha256",
                "result_sha256",
            ):
                if getattr(first, field) != getattr(second, field):
                    raise ValueError(f"{case} failed independent-seal reproducibility of {field}.")
            if first.physical_provenance_sha256 == second.physical_provenance_sha256:
                raise ValueError(f"{case} failed to produce independent physical manifests.")
            scenarios.append(
                {
                    "scenario": case,
                    "seconds": durations,
                    "result": first,
                    "semantic_result_sha256": first.result_sha256,
                    "physical_provenance_sha256": [row.physical_provenance_sha256 for row in pair],
                    "physical_dataset_sha256": [row.dataset.snapshot_digest for row in pair],
                    "manifest_checksums": [row.manifest_checksums for row in pair],
                }
            )
    event = audit_announced_delisting()
    canonical = instrument(delisting_date=event.effective_date, lifecycle_events=(event,))
    dates = (OPEN, event.availability_time_utc, OPEN + timedelta(days=30))
    views = [project_strategy_instrument(canonical, at) for at in dates]
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(
        json.dumps(
            {
                "benchmark_schema": "5D.4.1",
                "peak_process_rss_mib": rss / (2**20 if sys.platform == "darwin" else 2**10),
                "metadata_views": views,
                "scenarios": scenarios,
            },
            indent=2,
            default=lambda value: (
                value.model_dump(mode="json") if isinstance(value, BaseModel) else str(value)
            ),
        )
    )


if __name__ == "__main__":
    main()
