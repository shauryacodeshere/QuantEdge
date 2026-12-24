"""Process interruption and integrity checks for durable synthetic warehouse execution."""

import json
import multiprocessing
import os
import sqlite3
import tempfile
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

import pytest

from quantedge.backtesting.broker_reconciliation import BrokerBinding
from quantedge.backtesting.contracts import BacktestConfig, CorporateActionCoverage
from quantedge.backtesting.exceptions import BacktestGovernanceError
from quantedge.backtesting.execution_recovery import ExecutionJournalError
from quantedge.backtesting.fingerprints import digest
from quantedge.backtesting.synthetic_broker import SyntheticBrokerAdapter
from quantedge.features import FeatureConfig, FeatureKind, FeatureSpec
from quantedge.market_data import InstrumentRegistry, Timeframe
from quantedge.portfolio import SettlementCalendar, SettlementVerificationStatus
from quantedge.reference_data import ReferenceDataRepository
from quantedge.research.governed_warehouse import (
    GovernedWarehouseEmergency,
    run_governed_warehouse_replay,
)
from quantedge.research.warehouse_recovery import WarehouseDurability
from quantedge.risk import LossStatus, RiskPolicy, SectorClassification
from quantedge.storage import HistoricalWarehouse
from quantedge.storage.contracts import WarehouseConfig
from tests.integration.test_governed_warehouse import CLOSE, MINUTE, OPEN, binding, setup

BROKER = BrokerBinding(
    account_id="warehouse-synthetic",
    stream_id="ware-recovery",
    max_age_seconds=15,
    acknowledgment_grace_seconds=5,
)


def warehouse_fixture(root, *, sessions=2):
    fixture = setup(root, sessions=sessions, requests={"fixture": 15}, volumes={5: 50})
    fixture.arguments["config"] = fixture.arguments["config"].model_copy(
        update={
            "features": FeatureConfig(
                specs=(FeatureSpec(kind=FeatureKind.EMA, timeframe=Timeframe.M1, periods=3),)
            )
        },
    )
    return fixture


def emergency():
    return GovernedWarehouseEmergency(
        at_utc=OPEN + 7 * MINUTE,
        operator_id="research-owner",
        detail="synthetic exit",
    )


def capture_reference(fixture, path, **kwargs):
    checkpoints = {}
    adapter = SyntheticBrokerAdapter(BROKER, OPEN)

    def collect(state):
        at = state.equity.snapshot_time_utc
        checkpoints[at] = adapter.capture(
            state,
            sequence=len(checkpoints) + 1,
            observed_at=at,
        )

    expected = fixture.run(
        durability=WarehouseDurability(path, BROKER, on_checkpoint=collect), **kwargs
    )
    return expected, checkpoints


def _wire(fixture, path):
    a = fixture.arguments
    fields = ("config", "risk_policy", "corporate_action_coverage")
    wire = {name: a[name].model_dump(mode="json") for name in fields}
    wire.update(
        warehouse=a["warehouse"].config.model_dump(mode="json"),
        registry=json.loads(a["registry"].to_canonical_json()),
        ref_path=str(a["reference_repository"].db_path),
        settlement=a["settlement_calendar"].identity_payload(),
        sectors=[row.model_dump(mode="json") for row in a["sectors"]],
    )
    path.write_text(json.dumps(wire))


def _run_child(wire_path, journal_path, scratch, point, stage, use_halt):
    tempfile.tempdir = str(scratch)
    wire = json.loads(wire_path.read_text())
    settlement = wire["settlement"]
    calendar = SettlementCalendar(
        calendar_id=settlement["calendar_id"],
        verification_status=SettlementVerificationStatus.SYNTHETIC_TEST,
        settlement_business_dates={date.fromisoformat(d) for d in settlement["business_dates"]},
        covered_dates={date.fromisoformat(d) for d in settlement["covered_dates"]},
    )

    def crash_decision(phase, at):
        if phase == stage and at == point:
            os._exit(77)

    def crash_simulator(phase):
        if phase == stage:
            os._exit(77)

    run_governed_warehouse_replay(
        warehouse=HistoricalWarehouse(WarehouseConfig.model_validate(wire["warehouse"])),
        config=BacktestConfig.model_validate(wire["config"]),
        risk_policy=RiskPolicy.model_validate(wire["risk_policy"]),
        strategies=(binding("fixture", quantity=15),),
        registry=InstrumentRegistry.from_canonical_json(json.dumps(wire["registry"])),
        reference_repository=ReferenceDataRepository(Path(wire["ref_path"])),
        corporate_action_coverage=CorporateActionCoverage.model_validate(
            wire["corporate_action_coverage"]
        ),
        settlement_calendar=calendar,
        sectors=tuple(SectorClassification.model_validate(row) for row in wire["sectors"]),
        emergency_commands=(emergency(),) if use_halt else (),
        durability=WarehouseDurability(
            journal_path,
            BROKER,
            checkpoint_every=1 if stage.endswith("checkpoint_commit") else None,
        ),
        _journal_fault_hook=crash_decision,
        _commit_fault_hook=crash_simulator,
    )


def last_decision(path):
    with closing(sqlite3.connect(path)) as conn:
        commands = [
            json.loads(raw)
            for (raw,) in conn.execute("SELECT command FROM execution_events ORDER BY seq")
        ]
        returns = [row for row in commands if row["kind"] == "decision"]
        assert returns
        return returns[-1]["at_utc"]


@pytest.mark.parametrize(
    ("stage", "point", "cutoff", "use_halt"),
    [
        ("before_strategy", OPEN + 5 * MINUTE, OPEN + 4 * MINUTE, False),
        ("after_governed_reservation", None, OPEN + 4 * MINUTE, False),
        ("after_machine_fill", None, OPEN + 5 * MINUTE, False),
        ("after_governed_protect_reservation", None, OPEN + 5 * MINUTE, False),
        ("before_commit", OPEN + 6 * MINUTE, OPEN + 5 * MINUTE, False),
        ("after_commit", OPEN + 6 * MINUTE, OPEN + 6 * MINUTE, False),
        ("before_checkpoint_commit", OPEN + 6 * MINUTE, OPEN + 6 * MINUTE, False),
        ("after_checkpoint_commit", OPEN + 6 * MINUTE, OPEN + 6 * MINUTE, False),
        ("after_commit", CLOSE + timedelta(seconds=5), CLOSE + timedelta(seconds=5), False),
        ("after_commit", OPEN + 7 * MINUTE, OPEN + 7 * MINUTE, True),
    ],
)
def test_process_interruptions_match_uninterrupted_governed_warehouse(
    tmp_path,
    stage,
    point,
    cutoff,
    use_halt,
):
    fixture = warehouse_fixture(tmp_path / "data")
    args = {"emergency_commands": (emergency(),)} if use_halt else {}
    expected, evidence = capture_reference(fixture, tmp_path / "expected.sqlite", **args)
    assert expected == fixture.run(**args)
    assert expected.replay.execution.fills[0].is_partial
    path = tmp_path / "interrupted.sqlite"
    wire = tmp_path / "fixture.json"
    _wire(fixture, wire)
    process = multiprocessing.get_context("spawn").Process(
        target=_run_child, args=(wire, path, tmp_path, point, stage, use_halt)
    )
    process.start()
    process.join(30)
    if process.is_alive():
        process.kill()
        process.join()
        pytest.fail("Warehouse did not reach requested interruption.")
    assert process.exitcode == 77
    assert last_decision(path) == evidence[cutoff].as_of_utc.isoformat().replace("+00:00", "Z")

    if stage.endswith("checkpoint_commit"):
        with closing(sqlite3.connect(path)) as conn:
            seq = conn.execute("SELECT MAX(seq) FROM execution_events").fetchone()[0]
            checkpoint = conn.execute("SELECT MAX(seq) FROM execution_checkpoints").fetchone()[0]
            assert checkpoint == (seq - 1 if stage.startswith("before") else seq)
    resumed = fixture.run(durability=WarehouseDurability(path, BROKER, evidence[cutoff]), **args)
    assert resumed == expected
    assert resumed.replay_sha256 == expected.replay_sha256
    assert resumed.accounting_sha256 == expected.accounting_sha256
    assert resumed.execution_sha256 == expected.execution_sha256
    assert resumed.result_sha256 == expected.result_sha256
    if use_halt:
        assert resumed.replay.final_loss.status == LossStatus.EMERGENCY_HALT
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM execution_events").fetchone()[0] == (
            resumed.replay.batches + 2
        )
    # A completed journal can be verified without obtaining another recovery receipt.
    assert fixture.run(durability=WarehouseDurability(path, BROKER), **args) == expected


class InterruptedCheckpointError(RuntimeError):
    pass


def pause_after_checkpoint(fixture, path, at, **kwargs):
    def stop(state):
        if state.equity.snapshot_time_utc == at:
            raise InterruptedCheckpointError("committed checkpoint")

    with pytest.raises(InterruptedCheckpointError):
        fixture.run(durability=WarehouseDurability(path, BROKER, on_checkpoint=stop), **kwargs)


def test_resume_requires_complete_reconciled_broker_evidence(tmp_path):
    fixture = warehouse_fixture(tmp_path / "data")
    expected, snapshots = capture_reference(fixture, tmp_path / "expected.sqlite")
    path = tmp_path / "interrupted.sqlite"
    cutoff = OPEN + 6 * MINUTE
    pause_after_checkpoint(fixture, path, cutoff)
    with pytest.raises(BacktestGovernanceError, match="verified broker snapshot"):
        fixture.run(durability=WarehouseDurability(path, BROKER))
    snapshot = snapshots[cutoff]
    bad = snapshot.model_copy(update={"page_count": snapshot.page_count + 1})
    with pytest.raises(BacktestGovernanceError, match="missing_or_duplicate_pages"):
        fixture.run(durability=WarehouseDurability(path, BROKER, bad))

    # A complete snapshot with internally consistent funds still cannot change local cash.
    first, *rest = snapshot.pages
    assert first.funds is not None
    wrong = first.funds.model_copy(
        update={"cash": first.funds.cash + 1, "available": first.funds.available + 1}
    )
    bad = snapshot.model_copy(update={"pages": (first.model_copy(update={"funds": wrong}), *rest)})
    with pytest.raises(BacktestGovernanceError, match="balance_difference"):
        fixture.run(durability=WarehouseDurability(path, BROKER, bad))
    assert last_decision(path) == cutoff.isoformat().replace("+00:00", "Z")
    assert fixture.run(durability=WarehouseDurability(path, BROKER, snapshot)) == expected


@pytest.mark.parametrize(
    "mutation", ["configuration", "strategy", "physical_seal", "truncated", "receipt"]
)
def test_recovery_rejects_incompatible_or_incomplete_evidence(tmp_path, mutation):
    from quantedge.backtesting.execution_event_log import ExecutionEvent
    from quantedge.backtesting.fingerprints import canonical_bytes

    fixture = warehouse_fixture(tmp_path / "data")
    cutoff = OPEN + 5 * MINUTE
    path = tmp_path / "prefix.sqlite"
    pause_after_checkpoint(fixture, path, cutoff)
    overrides = {}
    expected = "bound settings mismatch"
    if mutation == "configuration":
        cfg = fixture.arguments["config"]
        overrides["config"] = cfg.model_copy(
            update={"max_history_window": cfg.max_history_window + 1}
        )
    elif mutation == "strategy":
        overrides["strategies"] = (binding("fixture", quantity=10),)
    elif mutation == "physical_seal":
        fixture = warehouse_fixture(tmp_path / "resealed")
    elif mutation == "truncated":
        expected = "missing committed events"
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute(
                "DELETE FROM execution_events WHERE seq=(SELECT MAX(seq) FROM execution_events)"
            )
    else:
        expected = "contradicts committed evidence"
        with closing(sqlite3.connect(path)) as conn, conn:
            seq, event_id, prev, command, evidence = conn.execute(
                "SELECT seq,event_id,previous_sha,command,evidence FROM execution_events "
                "ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            body = json.loads(evidence)
            body["execution"]["equity"]["total_equity"] = "1.00"
            raw = canonical_bytes(body).decode()
            sealed = ExecutionEvent.seal(seq, event_id, prev, command, raw)
            conn.execute(
                "UPDATE execution_events SET evidence=?,event_sha=? WHERE seq=?",
                (raw, sealed.checksum, seq),
            )
            conn.execute("UPDATE journal SET head_sha=?", (sealed.checksum,))
    with pytest.raises((BacktestGovernanceError, ExecutionJournalError), match=expected):
        fixture.run(durability=WarehouseDurability(path, BROKER), **overrides)


def test_same_journal_rejects_overlapping_run(tmp_path):
    from quantedge.research.warehouse_recovery import warehouse_execution_lease

    fixture = warehouse_fixture(tmp_path / "data")
    path = tmp_path / "exclusive.sqlite"
    fixture.run()
    strategy = fixture.arguments["strategies"][0].strategy
    prior = strategy.state()
    with warehouse_execution_lease(path):
        with pytest.raises(BacktestGovernanceError, match="active owner"):
            fixture.run(durability=WarehouseDurability(path, BROKER))
        assert strategy.state() == prior
        assert not path.exists()
    assert fixture.run(durability=WarehouseDurability(path, BROKER)).replay.batches > 0


def test_reconciliation_committed_before_crash_is_not_reapplied(tmp_path):
    fixture = warehouse_fixture(tmp_path / "data")
    expected, snapshots = capture_reference(fixture, tmp_path / "expected.sqlite")
    path = tmp_path / "recovery.sqlite"
    cutoff = OPEN + 6 * MINUTE
    pause_after_checkpoint(fixture, path, cutoff)

    def stop(phase, at):
        if phase == "after_commit" and at == cutoff + MINUTE:
            raise InterruptedCheckpointError("committed broker evidence")

    with pytest.raises(InterruptedCheckpointError, match="broker evidence"):
        fixture.run(
            durability=WarehouseDurability(path, BROKER, snapshots[cutoff]),
            _journal_fault_hook=stop,
        )
    with pytest.raises(BacktestGovernanceError, match="verified broker snapshot"):
        fixture.run(durability=WarehouseDurability(path, BROKER))
    assert fixture.run(durability=WarehouseDurability(path, BROKER, snapshots[cutoff])) == expected
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM execution_events").fetchone()[0] == (
            expected.replay.batches + 2
        )


@pytest.mark.parametrize("contradiction", [False, True])
def test_periodic_warehouse_checkpoint_verifies_reconstructed_state(tmp_path, contradiction):
    fixture = warehouse_fixture(tmp_path / "data")
    args = {"emergency_commands": (emergency(),)}
    expected, snapshots = capture_reference(fixture, tmp_path / "expected.sqlite", **args)
    path = tmp_path / "interrupted.sqlite"
    cutoff = OPEN + 7 * MINUTE

    def stop(state):
        if state.equity.snapshot_time_utc == cutoff:
            raise InterruptedCheckpointError("warehouse checkpoint")

    with pytest.raises(InterruptedCheckpointError):
        fixture.run(
            durability=WarehouseDurability(path, BROKER, on_checkpoint=stop, checkpoint_every=2),
            **args,
        )
    with closing(sqlite3.connect(path)) as conn, conn:
        seq, schema, anchor, settings, payload = conn.execute(
            "SELECT seq, schema_version, journal_sha, settings_sha, payload "
            "FROM execution_checkpoints ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        assert seq > 1
        assert conn.execute("SELECT COUNT(*) FROM execution_events").fetchone()[0] >= seq
        if contradiction:
            # A valid envelope cannot make contradictory strategy evidence authoritative.
            evidence = json.loads(payload)
            evidence["strategy_evidence"]["signals_sha256"] = "0" * 64
            payload = json.dumps(evidence, sort_keys=True, separators=(",", ":"))
            checksum = digest((seq, schema, anchor, settings, payload))
            conn.execute(
                "UPDATE execution_checkpoints SET payload=?, sha=? WHERE seq=?",
                (payload, checksum, seq),
            )
    if not contradiction:
        with pytest.raises(BacktestGovernanceError, match="verified broker snapshot"):
            fixture.run(durability=WarehouseDurability(path, BROKER), **args)
    else:
        with pytest.raises(BacktestGovernanceError, match="contradicts its committed checkpoint"):
            fixture.run(durability=WarehouseDurability(path, BROKER, snapshots[cutoff]), **args)

    options = WarehouseDurability(path, BROKER, snapshots[cutoff], use_checkpoint=not contradiction)
    recovered = fixture.run(durability=options, **args)
    assert recovered == expected
    assert recovered.replay.final_loss.status == LossStatus.EMERGENCY_HALT
    assert fixture.run(
        durability=WarehouseDurability(path, BROKER, use_checkpoint=False), **args
    ) == (expected)


def test_completed_warehouse_journal_rejects_unused_resume_evidence(tmp_path):
    fixture = warehouse_fixture(tmp_path / "data", sessions=1)
    path = tmp_path / "complete.sqlite"
    expected, snapshots = capture_reference(fixture, path)
    with pytest.raises(BacktestGovernanceError, match=r"completed.*resume snapshot"):
        fixture.run(durability=WarehouseDurability(path, BROKER, next(iter(snapshots.values()))))
    assert fixture.run(durability=WarehouseDurability(path, BROKER)) == expected


def test_durable_warehouse_rejects_replaced_lease_before_another_decision(tmp_path):
    fixture = warehouse_fixture(tmp_path / "data", sessions=1)
    path = tmp_path / "owned.sqlite"
    lease = path.with_name(path.name + ".lease")
    retired = lease.with_suffix(".old")
    first = []

    def replace_lease(state):
        first.append(state.equity.snapshot_time_utc)
        lease.rename(retired)
        lease.touch(exist_ok=False)

    with pytest.raises(BacktestGovernanceError, match="lease ownership changed"):
        fixture.run(durability=WarehouseDurability(path, BROKER, on_checkpoint=replace_lease))
    assert len(first) == 1
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM execution_events").fetchone()[0] == 1
