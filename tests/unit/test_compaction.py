"""Unit tests for Phase 1C.5A Parquet compaction planner, equivalence, and pilot checklist."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from quantedge.core import load_settings
from quantedge.ingestion.contracts import AuthenticationState, AuthStatus, ProviderCapabilities
from quantedge.ingestion.pilot import (
    FyersGovernancePermissionKey,
    evaluate_pilot_preflight,
    fyers_approval_mapping_checklist,
    load_pilot_spec,
)
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    AvailabilitySource,
    CandleRecord,
    DataQualityFlag,
    InstrumentType,
    Timeframe,
    candles_to_polars,
)
from quantedge.quality.pilot_rehearsal import (
    build_synthetic_pilot_calendar,
    map_fyers_checklist_to_governance,
)
from quantedge.storage import (
    CompactionOutcome,
    CompactionPolicyConfig,
    DatasetIdentity,
    GovernanceStatus,
    HistoricalWarehouse,
    WarehouseConfig,
    WarehouseConfigError,
    WarehouseConflictError,
    WarehouseLayer,
    compact_sealed_dataset,
    plan_dataset_compaction,
    verify_logical_equivalence,
)


def _candle(
    inst_id: str,
    open_utc: datetime,
    *,
    timeframe: Timeframe = Timeframe.M1,
    close_px: Decimal = Decimal("100.50"),
    volume: int | None = 1000,
    avail_utc: datetime | None = None,
    avail_src: AvailabilitySource = AvailabilitySource.ESTIMATED_RULE,
    flags: tuple[DataQualityFlag, ...] = (),
) -> CandleRecord:
    delta = timedelta(days=1) if timeframe == Timeframe.D1 else timedelta(minutes=1)
    close_utc = open_utc + delta
    return CandleRecord(
        instrument_id=inst_id,
        timeframe=timeframe,
        bar_open_time=open_utc,
        bar_close_time=close_utc,
        event_time=close_utc,
        availability_time=avail_utc,
        availability_source=avail_src,
        ingestion_time=datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
        timestamp_provenance="synthetic:unit_1m",
        open=Decimal("100.00"),
        high=Decimal("101.50"),
        low=Decimal("99.50"),
        close=close_px,
        volume=volume,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        quality_flags=flags,
    )


def _setup_small_files_warehouse(
    tmp_path: Path, *, seed_singletons: bool = True
) -> tuple[HistoricalWarehouse, DatasetIdentity]:
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=tmp_path / "wh",
            catalog_path=tmp_path / "wh" / "catalog.sqlite",
            instrument_buckets=4,
            daily_buckets=1,
        )
    )
    gov = GovernanceStatus(
        fyers_licensing_verified=False,
        reference_snapshot_id="ref-snap-unit-1",
        contains_synthetic_reference_data=True,
        notes=("Unit synthetic governance note",),
    )
    ds = DatasetIdentity(
        dataset_id="unit_compact_ds",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        governance=gov,
    )

    # Write 3 incremental Jan 2025 batches for NSE:EQ:ALPHA -> 3 small files in same partition
    t_base = datetime(2025, 1, 6, 3, 45, tzinfo=UTC)
    for day_offset in range(3):
        open_dt = t_base + timedelta(days=day_offset)
        bars = [
            _candle(
                "NSE:EQ:ALPHA",
                open_dt + timedelta(minutes=m),
                avail_utc=open_dt + timedelta(minutes=m + 1),
            )
            for m in range(5)
        ]
        wh.write_silver_candles(candles_to_polars(bars), dataset=ds)

    if seed_singletons:
        # Write 1 daily singleton file -> tests CARRY_FORWARD + never mixing 1m/1d partitions
        d_bar = _candle(
            "NSE:IDX:BETA_IDX",
            datetime(2025, 1, 6, 3, 45, tzinfo=UTC),
            timeframe=Timeframe.D1,
            volume=None,
            avail_utc=None,
            avail_src=AvailabilitySource.UNKNOWN,
            flags=(DataQualityFlag.NULL_VOLUME,),
        )
        wh.write_silver_candles(candles_to_polars([d_bar]), dataset=ds)

    return wh, ds


@pytest.mark.unit
def test_compaction_plan_dry_run_and_compatibility_invariants(tmp_path: Path) -> None:
    wh, ds = _setup_small_files_warehouse(tmp_path)

    # Unsealed source MUST be rejected
    with pytest.raises(WarehouseConflictError, match="SEALED"):
        plan_dataset_compaction(
            wh,
            dataset_id=ds.dataset_id,
            source_version="v1",
            destination_version="v2",
        )

    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    plan = plan_dataset_compaction(
        wh,
        dataset_id=ds.dataset_id,
        source_version="v1",
        destination_version="v2",
        policy=CompactionPolicyConfig(min_eligible_file_count=2, dry_run=True),
    )
    assert plan.dry_run is True
    assert plan.partitions_total == 2
    assert plan.partitions_eligible_for_merge == 1
    assert plan.partitions_carried_forward == 1
    assert plan.estimated_files_before == 4
    assert plan.estimated_files_after == 2
    assert plan.estimated_file_reduction == 2
    assert "Estimated" in plan.estimate_disclaimer

    # Dry-run compact leaves zero destination manifests and zero destination snapshot
    dry_res = compact_sealed_dataset(
        wh,
        dataset_id=ds.dataset_id,
        source_version="v1",
        destination_version="v2",
        policy=CompactionPolicyConfig(min_eligible_file_count=2, dry_run=True),
    )
    assert dry_res.outcome == CompactionOutcome.DRY_RUN_PLANNED
    assert dry_res.destination_snapshot is None
    assert wh.catalog.get_dataset_snapshot(ds.dataset_id, "v2") is None

    # Bucket config mismatch MUST be rejected cleanly instead of silently re-bucketing
    mismatched_wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=tmp_path / "wh",
            catalog_path=tmp_path / "wh" / "catalog.sqlite",
            instrument_buckets=16,
        )
    )
    with pytest.raises(WarehouseConfigError, match="partition configuration"):
        plan_dataset_compaction(
            mismatched_wh,
            dataset_id=ds.dataset_id,
            source_version="v1",
            destination_version="v2",
        )


@pytest.mark.unit
def test_compaction_bounded_memory_splitting_and_budget_rejection(tmp_path: Path) -> None:
    wh, ds = _setup_small_files_warehouse(tmp_path, seed_singletons=False)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    # Force very small target size (1024 bytes) -> splits the 3 files into multiple bounded groups
    split_plan = plan_dataset_compaction(
        wh,
        dataset_id=ds.dataset_id,
        source_version="v1",
        destination_version="v2",
        policy=CompactionPolicyConfig(
            target_file_size_bytes=1_024,
            min_eligible_file_count=2,
            max_input_batch_bytes=8_192,
            max_memory_budget_bytes=1 * 1024 * 1024,
        ),
    )
    assert len(split_plan.partition_plans[0].groups) == 3

    # Test single-manifest memory budget exceeded rejection (> 1 MiB estimated memory)
    base_big = datetime(2025, 2, 3, 3, 45, tzinfo=UTC)
    big_bars = [
        _candle(
            "NSE:EQ:ALPHA",
            base_big + timedelta(minutes=i),
            avail_utc=base_big + timedelta(minutes=i + 1),
        )
        for i in range(6_000)
    ]
    ds2 = ds.model_copy(update={"dataset_version": "v_big"})
    wh.write_silver_candles(candles_to_polars(big_bars), dataset=ds2)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v_big")
    with pytest.raises(WarehouseConfigError, match="budget"):
        plan_dataset_compaction(
            wh,
            dataset_id=ds.dataset_id,
            source_version="v_big",
            destination_version="v_big_c",
            policy=CompactionPolicyConfig(
                target_file_size_bytes=100_000,
                max_input_batch_bytes=100_000,
                max_memory_budget_bytes=1 * 1024 * 1024,
            ),
        )


@pytest.mark.unit
def test_logical_equivalence_detects_value_and_quality_flag_diffs(tmp_path: Path) -> None:
    wh, ds = _setup_small_files_warehouse(tmp_path, seed_singletons=False)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v1")

    # Build a second version differing by ONE quality flag or close price
    ds_diff = ds.model_copy(update={"dataset_version": "v_diff", "parent_version": "v1"})
    t_base = datetime(2025, 1, 6, 3, 45, tzinfo=UTC)
    bars_diff = []
    for day_offset in range(3):
        open_dt = t_base + timedelta(days=day_offset)
        for m in range(5):
            is_mut = day_offset == 0 and m == 0
            bars_diff.append(
                _candle(
                    "NSE:EQ:ALPHA",
                    open_dt + timedelta(minutes=m),
                    close_px=Decimal("100.75") if is_mut else Decimal("100.50"),
                    avail_utc=open_dt + timedelta(minutes=m + 1),
                    flags=(DataQualityFlag.HALT_OR_NO_TRADE_GAP,) if is_mut else (),
                )
            )
    wh.write_silver_candles(candles_to_polars(bars_diff), dataset=ds_diff)
    wh.seal_dataset(dataset_id=ds.dataset_id, dataset_version="v_diff")

    equiv = verify_logical_equivalence(
        wh, dataset_id=ds.dataset_id, source_version="v1", target_version="v_diff"
    )
    assert equiv.equivalent is False
    assert equiv.source_row_count == equiv.target_row_count == 15
    assert equiv.multiset_diff_row_count > 0
    assert equiv.source_logical_digest != equiv.target_logical_digest
    assert any("multiset" in r.lower() or "digest" in r.lower() for r in equiv.mismatch_reasons)


@pytest.mark.unit
def test_fyers_scoped_written_findings_and_pilot_preflight_blocks_real(
    tmp_path: Path,
) -> None:
    checklist = fyers_approval_mapping_checklist()
    keys = {item.permission_key for item in checklist}
    assert keys == set(FyersGovernancePermissionKey)
    findings = {item.permission_key.value: item.finding_status for item in checklist}
    assert findings["LOCAL_HISTORICAL_STORAGE"] == "CONFIRMED"
    assert findings["PAPER_OR_VIRTUAL_TRADING"] == "DENIED"
    assert findings["RAW_PRICE_AVAILABILITY"] == "DENIED"
    for topic in (
        "PRIVATE_CLOUD_STORAGE",
        "CORPORATE_ACTION_ADJUSTMENT_METHOD",
        "CROSS_BROKER_DERIVED_MODELS",
    ):
        assert findings[topic] == "UNRESOLVED"
    assert findings["RETENTION_POST_SUBSCRIPTION_EXPIRY"] == "CONFIRMED"
    assert findings["RETROSPECTIVE_REVISIONS"] == "CONFIRMED"
    assert findings["REALTIME_PAPER_RESTRICTION_SCOPE"] == "DENIED"
    assert findings["CROSS_BROKER_SIGNALS"] == "DENIED"
    retention = next(
        item
        for item in checklist
        if item.permission_key.value == "RETENTION_POST_SUBSCRIPTION_EXPIRY"
    )
    assert "Prime" in retention.answer_summary and "API terms" in retention.answer_summary

    storage_gov, source_gov = map_fyers_checklist_to_governance(checklist)
    assert storage_gov.fyers_licensing_verified is False
    assert storage_gov.cash_dividend_adjustment_verified is False
    assert storage_gov.raw_execution_prices_available is False
    assert storage_gov.is_authoritative_research_ready is False
    assert source_gov.is_permission_granted("local_storage_approved")
    assert source_gov.historical_retrieval_approved is False
    assert not source_gov.cloud_storage_approved
    assert not source_gov.retention_post_expiry_approved
    assert source_gov.is_permission_granted("derived_research_approved")

    spec = load_pilot_spec(Path("configs/pilot_fyers_standard.toml"))
    assert spec.allow_real_provider_execution is False
    assert spec.allow_real_provider_archival is False
    assert len(spec.instruments) == 6
    assert spec.trading_sessions_target == 20

    cfg_file = tmp_path / "test.toml"
    cfg_file.write_text(f'warehouse_root = "{(tmp_path / "wh").as_posix()}"\n', encoding="utf-8")
    settings = load_settings(config_file=cfg_file, env_file=Path("/dev/null"))
    cal, start_d, end_d = build_synthetic_pilot_calendar(
        start_date=date(2025, 10, 1), trading_sessions_target=20
    )
    reg = spec.build_instrument_registry()
    caps = ProviderCapabilities(
        provider_name="fyers",
        supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
        supported_instrument_types=frozenset({InstrumentType.EQUITY, InstrumentType.INDEX}),
        max_intraday_days_per_request=100,
        max_daily_days_per_request=366,
    )
    real_preflight = evaluate_pilot_preflight(
        spec,
        settings=settings,
        calendar=cal,
        registry=reg,
        capabilities=caps,
        auth_state=AuthenticationState(provider="fyers", status=AuthStatus.UNAUTHENTICATED),
        governance_checklist=checklist,
        reference_snapshot_id="ref-1",
        start_date_ist=start_d,
        end_date_ist=end_d,
        as_of_utc=datetime(2025, 11, 1, 10, 0, tzinfo=UTC),
        is_mocked_rehearsal=False,
    )
    assert real_preflight.cleared_to_run is False
    assert real_preflight.real_execution_allowed is False
    assert real_preflight.real_archival_allowed is False
    assert len(real_preflight.blocking_reasons) >= 4
    assert pl.DataFrame is not None
    assert IST is not None
