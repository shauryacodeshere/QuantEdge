"""Unit tests for Phase 1C.1 warehouse config, path safety, contracts, and SQLite catalog."""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from quantedge.core import ParquetCompression, load_settings
from quantedge.market_data import AdjustmentStatus, Timeframe
from quantedge.storage import (
    BronzePayloadSpec,
    CandleQuery,
    CatalogError,
    DatasetIdentity,
    FileManifest,
    GoldDatasetSpec,
    PartitionKey,
    PublicationState,
    WarehouseCatalog,
    WarehouseConfig,
    WarehouseLayer,
    WarehousePathError,
    partition_bucket_id,
    period_for_timestamp,
    resolve_safe_path,
)


@pytest.mark.unit
def test_warehouse_config_from_app_settings_and_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    custom_root = tmp_path / "custom_wh"
    monkeypatch.setenv("QUANTEDGE_WAREHOUSE_ROOT", str(custom_root))
    monkeypatch.setenv("QUANTEDGE_WAREHOUSE_COMPRESSION", "snappy")
    monkeypatch.setenv("QUANTEDGE_WAREHOUSE_INSTRUMENT_BUCKETS", "8")

    settings = load_settings(env_file=tmp_path / "missing.env")
    wh_cfg = WarehouseConfig.from_app_settings(settings)

    assert wh_cfg.warehouse_root == custom_root
    assert wh_cfg.catalog_path == custom_root / "catalog.sqlite"
    assert wh_cfg.compression == ParquetCompression.SNAPPY
    assert wh_cfg.instrument_buckets == 8
    assert wh_cfg.candle_schema_version == "1.0.0"
    assert wh_cfg.catalog_schema_version == "1.2.0"
    assert settings.safe_summary()["warehouse_compression"] == "snappy"


@pytest.mark.unit
def test_safe_path_resolution_and_traversal_rejection(tmp_path: Path) -> None:
    root = tmp_path / "warehouse"
    root.mkdir()

    safe = resolve_safe_path(root, "silver", "dataset=nse_eq", "period=2026-12", "part.parquet")
    assert safe.is_relative_to(root.resolve())

    for bad_seg in ("../escape", "a/b", r"a\b", "bad:colon", "bad\x00null", ".hidden", ""):
        with pytest.raises(WarehousePathError):
            resolve_safe_path(root, "silver", bad_seg)

    # Symlink escape outside warehouse_root must be rejected
    outside = tmp_path / "outside_dir"
    outside.mkdir()
    escape_link = root / "silver_link"
    os.symlink(outside, escape_link)
    with pytest.raises(WarehousePathError, match="escapes warehouse root"):
        resolve_safe_path(root, "silver_link", "payload.parquet")


@pytest.mark.unit
def test_partition_helpers_bronze_gold_and_query_contracts(tmp_path: Path) -> None:
    b1 = partition_bucket_id("NSE:EQ:RELIANCE", bucket_count=16)
    b2 = partition_bucket_id("NSE:EQ:RELIANCE", bucket_count=16)
    assert 0 <= b1 < 16
    assert b1 == b2

    # 2026-12-01 03:45 UTC == 09:15 IST -> 2026-12 for intraday, 2026 for 1d
    ts = datetime(2026, 12, 1, 3, 45, tzinfo=UTC)
    assert period_for_timestamp(ts, Timeframe.M1) == "2026-12"
    assert period_for_timestamp(ts, Timeframe.D1) == "2026"

    # Bronze rejects sensitive keys
    with pytest.raises(ValueError, match="sensitive key"):
        BronzePayloadSpec(
            provider="fyers",
            source_endpoint="/data/history",
            request_id="req_1",
            provider_symbol="NSE:RELIANCE-EQ",
            timeframe=Timeframe.M1,
            received_at_utc=ts,
            http_status=200,
            sanitized_query_params={"authorization": "secret"},
            raw_row_count=1,
        )

    # Gold requires GOLD layer
    bad_ds = DatasetIdentity(
        dataset_id="ds_silver",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
    )
    with pytest.raises(ValueError, match=r"WarehouseLayer\.GOLD"):
        GoldDatasetSpec(
            dataset=bad_ds,
            upstream_dataset_id="ds_silver",
            upstream_dataset_version="v1",
            timeframe=Timeframe.M5,
            derivation_description="5m aggregate",
        )

    # Query rejects naive datetime and empty instrument tuple
    with pytest.raises(ValueError, match="timezone-aware"):
        CandleQuery(
            dataset_id="ds1",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 1, 9, 15),
        )
    with pytest.raises(ValueError, match="empty tuple"):
        CandleQuery(
            dataset_id="ds1",
            dataset_version="v1",
            timeframe=Timeframe.M1,
            instrument_ids=(),
        )


@pytest.mark.unit
def test_catalog_initialization_version_check_fk_and_writer_lock(tmp_path: Path) -> None:
    cfg = WarehouseConfig(
        warehouse_root=tmp_path / "wh",
        catalog_path=tmp_path / "wh" / "catalog.sqlite",
    )
    catalog = WarehouseCatalog(cfg)
    assert catalog.initialize() == "1.2.0"
    assert catalog.schema_version() == "1.2.0"

    # Foreign key constraint rejects staging manifest for unregistered partition
    bad_manifest = FileManifest(
        file_id="deadbeef1234",
        dataset_id="missing_ds",
        dataset_version="v1",
        partition_key="silver/missing_ds/v1/1m/UNVERIFIED/2026-12/b00",
        layer=WarehouseLayer.SILVER,
        relative_path="silver/part.parquet",
        staging_relative_path="staging/part.tmp",
        timeframe=Timeframe.M1,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        candle_schema_version="1.0.0",
        row_count=1,
        min_bar_open_utc=datetime(2026, 12, 1, 3, 45, tzinfo=UTC),
        max_bar_open_utc=datetime(2026, 12, 1, 3, 45, tzinfo=UTC),
        min_bar_close_utc=datetime(2026, 12, 1, 3, 46, tzinfo=UTC),
        max_bar_close_utc=datetime(2026, 12, 1, 3, 46, tzinfo=UTC),
        file_size_bytes=100,
        sha256_checksum="a" * 64,
        content_digest="b" * 64,
        validation_provenance="test",
        transformation_provenance="test",
        publication_state=PublicationState.STAGING,
        created_at_utc=datetime(2026, 12, 1, 4, 0, tzinfo=UTC),
    )
    with pytest.raises(CatalogError, match="FOREIGN KEY constraint"):
        catalog.register_staging_manifest(bad_manifest)

    # Single-writer advisory lock rejects non-blocking contention
    catalog2 = WarehouseCatalog(cfg)
    with (
        catalog.writer_lock(),
        pytest.raises(CatalogError, match="single-writer lock"),
        catalog2.writer_lock(non_blocking=True),
    ):
        pass

    # Valid dataset + partition registration keeps schema integrity
    ds = DatasetIdentity(
        dataset_id="nse_eq_m1",
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.UNVERIFIED,
    )
    pkey = PartitionKey(
        layer=WarehouseLayer.SILVER,
        dataset_id="nse_eq_m1",
        dataset_version="v1",
        timeframe=Timeframe.M1,
        adjustment_status=AdjustmentStatus.UNVERIFIED,
        period="2026-12",
        bucket_id=date(2026, 12, 1).day % 16,
    )
    catalog.ensure_dataset_and_partition(
        dataset=ds, partition=pkey, now_utc=datetime(2026, 12, 1, 4, 0, tzinfo=UTC)
    )
