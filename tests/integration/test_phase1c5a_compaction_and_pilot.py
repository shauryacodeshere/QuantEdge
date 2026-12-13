"""Integration & fault-injection tests for Phase 1C.5A compaction & pilot rehearsal."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from quantedge.cli import main as cli_main
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    DataQualityFlag,
    Timeframe,
    candles_to_polars,
)
from quantedge.storage import (
    CandleQuery,
    CompactionOutcome,
    CompactionPolicyConfig,
    DatasetIdentity,
    DatasetLifecycleState,
    GovernanceStatus,
    HistoricalWarehouse,
    PublicationState,
    WarehouseConfig,
    WarehouseConflictError,
    WarehouseCorruptionError,
    WarehouseLayer,
    WarehouseQueryError,
    compact_sealed_dataset,
)


def _bar(
    inst_id: str,
    open_utc: datetime,
    *,
    tf: Timeframe = Timeframe.M1,
    vol: int | None = 500,
) -> CandleRecord:
    close_utc = open_utc + (timedelta(days=1) if tf == Timeframe.D1 else timedelta(minutes=1))
    return CandleRecord(
        instrument_id=inst_id,
        timeframe=tf,
        bar_open_time=open_utc,
        bar_close_time=close_utc,
        event_time=close_utc,
        availability_time=close_utc,
        availability_source=AvailabilitySource.ESTIMATED_RULE,
        ingestion_time=datetime(2026, 3, 1, 10, 0, tzinfo=UTC),
        timestamp_provenance="synthetic:phase1c5a",
        open=Decimal("500.00"),
        high=Decimal("502.00"),
        low=Decimal("499.00"),
        close=Decimal("501.25"),
        volume=vol,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        quality_flags=(DataQualityFlag.NULL_VOLUME,) if vol is None else (),
    )


def _seed_sealed_multi_partition_source(
    tmp_path: Path,
) -> tuple[HistoricalWarehouse, DatasetIdentity, Path]:
    wh_root = tmp_path / "wh"
    cfg = WarehouseConfig(
        warehouse_root=wh_root,
        catalog_path=wh_root / "catalog.sqlite",
        instrument_buckets=4,
    )
    wh = HistoricalWarehouse(cfg)
    gov = GovernanceStatus(
        fyers_licensing_verified=False,
        cash_dividend_adjustment_verified=False,
        raw_execution_prices_available=False,
        historical_constituents_verified=False,
        official_nse_calendar_verified=False,
        reference_snapshot_id="ref-snap-1c5a-test",
        contains_synthetic_reference_data=True,
        notes=("Phase 1C.5A integration fixture",),
    )
    ds = DatasetIdentity(
        dataset_id="silver_int_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        governance=gov,
    )
    # 3 incremental days for 2 instruments + 1 index -> multiple partitions & multiple files
    base_d = datetime(2025, 4, 7, 3, 45, tzinfo=UTC)
    for day_idx in range(3):
        d_utc = base_d + timedelta(days=day_idx)
        bars = [_bar("NSE:EQ:RELIANCE", d_utc + timedelta(minutes=m)) for m in range(5)] + [
            _bar("NSE:IDX:NIFTY50", d_utc + timedelta(minutes=m), vol=None) for m in range(5)
        ]
        wh.write_silver_candles(candles_to_polars(bars), dataset=ds)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    cfg_toml = tmp_path / "test_wh.toml"
    cfg_toml.write_text(
        f'warehouse_root = "{wh_root.as_posix()}"\nwarehouse_instrument_buckets = 4\n',
        encoding="utf-8",
    )
    return wh, ds, cfg_toml


@pytest.mark.integration
def test_compaction_interrupted_recovery_idempotency_and_immutability(tmp_path: Path) -> None:
    wh, ds, _ = _seed_sealed_multi_partition_source(tmp_path)
    src_snap_before = wh.catalog.get_dataset_snapshot(ds.dataset_id, "v1")
    assert src_snap_before is not None
    src_manifests_before = wh.catalog.list_manifests(
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        publication_states=(PublicationState.COMMITTED,),
    )

    policy = CompactionPolicyConfig(min_eligible_file_count=2)

    # 1. Crash mid-compaction after first partition batch completes -> destination remains BUILDING
    def _crash_after_step_0(stage: str) -> None:
        if stage == "after_step_0":
            raise RuntimeError("Simulated crash after step 0")

    with pytest.raises(RuntimeError, match="Simulated crash after step 0"):
        compact_sealed_dataset(
            wh,
            dataset_id=ds.dataset_id,
            source_version="v1",
            destination_version="v2",
            policy=policy,
            fault_hook=_crash_after_step_0,
        )

    dst_mid = wh.catalog.get_dataset_snapshot(ds.dataset_id, "v2")
    assert dst_mid is not None
    assert dst_mid.lifecycle_state == DatasetLifecycleState.BUILDING
    assert dst_mid.parent_version == "v1"
    with pytest.raises(WarehouseQueryError, match="BUILDING"):
        wh.query_candles(
            CandleQuery(
                dataset_id=ds.dataset_id,
                dataset_version="v2",
                timeframe=Timeframe.M1,
                adjustment_status=AdjustmentStatus.UNVERIFIED,
                require_sealed=True,
            )
        )

    # 2. Resume and crash right before sealing -> final recovery + seal check
    def _crash_before_seal(stage: str) -> None:
        if stage == "before_seal":
            raise RuntimeError("Simulated crash before seal")

    with pytest.raises(RuntimeError, match="Simulated crash before seal"):
        compact_sealed_dataset(
            wh,
            dataset_id=ds.dataset_id,
            source_version="v1",
            destination_version="v2",
            policy=policy,
            fault_hook=_crash_before_seal,
        )
    dst_pre_seal = wh.catalog.get_dataset_snapshot(ds.dataset_id, "v2")
    assert dst_pre_seal is not None
    assert dst_pre_seal.lifecycle_state == DatasetLifecycleState.BUILDING

    # 3. Resume cleanly -> completes & seals idempotently
    res = compact_sealed_dataset(
        wh,
        dataset_id=ds.dataset_id,
        source_version="v1",
        destination_version="v2",
        policy=policy,
    )
    assert res.outcome == CompactionOutcome.COMPACTED_AND_SEALED
    assert res.destination_snapshot is not None
    assert res.destination_snapshot.lifecycle_state == DatasetLifecycleState.SEALED
    assert res.destination_snapshot.parent_version == "v1"
    assert res.destination_snapshot.inherits_parent_records is False
    assert res.equivalence_report is not None and res.equivalence_report.equivalent is True
    assert res.measured_files_before == 6
    assert res.measured_files_after == 2

    # Governance metadata preserved identically
    dst_gov = wh.catalog.get_dataset_governance(ds.dataset_id, "v2")
    assert dst_gov is not None
    assert dst_gov.reference_snapshot_id == "ref-snap-1c5a-test"
    assert dst_gov.fyers_licensing_verified is False
    assert dst_gov.contains_synthetic_reference_data is True

    # Source dataset completely immutable
    src_snap_after = wh.catalog.get_dataset_snapshot(ds.dataset_id, "v1")
    src_manifests_after = wh.catalog.list_manifests(
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        publication_states=(PublicationState.COMMITTED,),
    )
    assert src_snap_after == src_snap_before
    assert [(m.file_id, m.sha256_checksum) for m in src_manifests_after] == [
        (m.file_id, m.sha256_checksum) for m in src_manifests_before
    ]

    # 4. Repeated identical execution -> IDEMPOTENT_NOOP
    res_again = compact_sealed_dataset(
        wh,
        dataset_id=ds.dataset_id,
        source_version="v1",
        destination_version="v2",
        policy=policy,
    )
    assert res_again.outcome == CompactionOutcome.IDEMPOTENT_NOOP
    assert res_again.steps_executed == 0
    assert wh.verify_integrity().is_healthy is True


@pytest.mark.integration
def test_compaction_rejects_conflicts_and_corrupted_source(tmp_path: Path) -> None:
    wh, ds, _ = _seed_sealed_multi_partition_source(tmp_path)

    # Same source and destination rejected
    with pytest.raises(WarehouseConflictError, match="distinct destination_version"):
        compact_sealed_dataset(
            wh, dataset_id=ds.dataset_id, source_version="v1", destination_version="v1"
        )

    # Conflicting pre-existing destination dataset rejected
    conflicting_ds = ds.model_copy(update={"dataset_version": "v_conflict", "parent_version": None})
    bar_extra = _bar("NSE:EQ:RELIANCE", datetime(2025, 4, 10, 3, 45, tzinfo=UTC))
    wh.write_silver_candles(candles_to_polars([bar_extra]), dataset=conflicting_ds)
    with pytest.raises(WarehouseConflictError, match="parent_version"):
        compact_sealed_dataset(
            wh,
            dataset_id=ds.dataset_id,
            source_version="v1",
            destination_version="v_conflict",
        )

    # Pre-existing BUILDING destination with matching parent but non-compaction batch rejected
    non_comp_ds = ds.model_copy(update={"dataset_version": "v_bad_batch", "parent_version": "v1"})
    wh.write_silver_candles(
        candles_to_polars([bar_extra]),
        dataset=non_comp_ds,
        write_idempotency_key="manual-non-compaction-batch",
    )
    with pytest.raises(WarehouseConflictError, match="non-matching"):
        compact_sealed_dataset(
            wh,
            dataset_id=ds.dataset_id,
            source_version="v1",
            destination_version="v_bad_batch",
        )

    # Corrupted source Parquet file MUST be rejected before touching destination
    m0 = wh.catalog.list_manifests(
        dataset_id=ds.dataset_id,
        dataset_version="v1",
        publication_states=(PublicationState.COMMITTED,),
    )[0]
    p0 = wh.config.warehouse_root / m0.relative_path
    orig = p0.read_bytes()
    p0.write_bytes(b"\x00" + orig[1:])
    with pytest.raises(WarehouseCorruptionError, match="SHA-256"):
        compact_sealed_dataset(
            wh,
            dataset_id=ds.dataset_id,
            source_version="v1",
            destination_version="v2_should_fail",
        )


@pytest.mark.integration
def test_compaction_and_pilot_offline_cli_and_rehearsal_e2e(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    wh, ds, cfg_toml = _seed_sealed_multi_partition_source(tmp_path)

    # 1. Offline CLI: compact-plan -> compact-run -> compact-status -> compact-verify
    rc_plan = cli_main(
        [
            "warehouse-compact-plan",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--dataset-id",
            ds.dataset_id,
            "--source-version",
            "v1",
            "--destination-version",
            "v2",
        ]
    )
    assert rc_plan == 0
    plan_out = json.loads(capsys.readouterr().out)
    assert plan_out["plan"]["estimated_files_before"] == 6
    assert plan_out["plan"]["estimated_files_after"] == 2
    assert plan_out["network_contacted"] is False

    rc_run = cli_main(
        [
            "warehouse-compact-run",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--dataset-id",
            ds.dataset_id,
            "--source-version",
            "v1",
            "--destination-version",
            "v2",
        ]
    )
    assert rc_run == 0
    run_out = json.loads(capsys.readouterr().out)
    assert run_out["result"]["outcome"] == "COMPACTED_AND_SEALED"
    assert run_out["result"]["equivalence_report"]["equivalent"] is True

    rc_status = cli_main(
        [
            "warehouse-compact-status",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--dataset-id",
            ds.dataset_id,
            "--dataset-version",
            "v2",
        ]
    )
    assert rc_status == 0
    status_out = json.loads(capsys.readouterr().out)
    assert status_out["snapshot"]["parent_version"] == "v1"
    assert status_out["committed_file_count"] == 2
    assert status_out["total_rows"] == 30

    rc_verify = cli_main(
        [
            "warehouse-compact-verify",
            "--config",
            str(cfg_toml),
            "--env-file",
            "/dev/null",
            "--dataset-id",
            ds.dataset_id,
            "--source-version",
            "v1",
            "--target-version",
            "v2",
        ]
    )
    assert rc_verify == 0
    verify_out = json.loads(capsys.readouterr().out)
    assert verify_out["equivalence"]["equivalent"] is True

    # 2. Offline CLI: pilot-governance-checklist, pilot-plan (both blocked real & preview synthetic)
    assert cli_main(["pilot-governance-checklist"]) == 0
    gov_out = json.loads(capsys.readouterr().out)
    findings = {item["permission_key"]: item["finding_status"] for item in gov_out["checklist"]}
    assert findings["CROSS_BROKER_SIGNALS"] == "DENIED"
    assert findings["CROSS_BROKER_DERIVED_MODELS"] == "UNRESOLVED"
    assert gov_out["default_storage_governance"]["fyers_licensing_verified"] is False

    assert (
        cli_main(
            [
                "pilot-plan",
                "--config",
                str(cfg_toml),
                "--env-file",
                "/dev/null",
                "--synthetic-calendar",
            ]
        )
        == 0
    )
    pplan_out = json.loads(capsys.readouterr().out)
    assert pplan_out["preflight"]["cleared_to_run"] is True
    assert pplan_out["preflight"]["verified_trading_days_count"] == 20
    assert pplan_out["preflight"]["planned_jobs_total"] == 12
    assert pplan_out["network_contacted"] is False

    # 3. Full mocked end-to-end 20-day pilot rehearsal (6 instruments, 1m & 1d, post-close, compact)
    rehearsal_dir = tmp_path / "pilot_ws"
    assert cli_main(["pilot-rehearse", "--workspace-dir", str(rehearsal_dir)]) == 0
    reh_out = json.loads(capsys.readouterr().out)
    assert reh_out["is_mocked_rehearsal"] is True
    assert reh_out["real_preflight_blocked"] is True
    assert reh_out["planned_jobs_total"] == 12
    assert reh_out["http_attempts_used"] == 12
    assert reh_out["quarantined_rows_total"] == 1
    assert reh_out["abort_triggered"] is False
    assert reh_out["compacted_parent_version"] == "v1"
    assert reh_out["logical_equivalent"] is True
    assert reh_out["raw_m1_report_id"] != reh_out["compacted_m1_report_id"]
    assert reh_out["network_contacted"] is False
    assert wh.config.warehouse_root.exists()
