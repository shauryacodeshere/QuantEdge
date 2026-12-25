"""Measure local API request latency using a bounded, temporary synthetic warehouse."""

import json
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter

from fastapi.testclient import TestClient
from scripts import benchmark_warehouse as fixture

from quantedge.api.app import create_app
from quantedge.core import AppSettings
from quantedge.market_data import AdjustmentStatus
from quantedge.storage import DatasetIdentity, HistoricalWarehouse, WarehouseConfig, WarehouseLayer


def main() -> None:
    fixture.NUM_INSTRUMENTS = 4
    fixture.NUM_TRADING_DAYS = 20
    rows, dates = fixture._build_synthetic_dataset()
    count = rows.height
    with tempfile.TemporaryDirectory(prefix="quantedge-phase8a2-") as scratch:
        settings = AppSettings(data_dir=Path(scratch), _env_file=None)
        warehouse = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        identity = DatasetIdentity(
            dataset_id="bounded_probe",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic_bench",
            adjustment_status=AdjustmentStatus.UNVERIFIED,
        )
        warehouse.write_silver_candles(rows, dataset=identity)
        del rows
        snapshot = warehouse.seal_dataset(dataset_id="bounded_probe", dataset_version="v1")
        client = TestClient(
            create_app(settings),
            base_url="http://127.0.0.1",
            client=("127.0.0.1", 43210),
        )
        root = "/api/v1/warehouse/datasets"
        workload = {
            "catalog": (root, {}),
            "verified_manifest_detail": (root + "/bounded_probe/v1/governance", {}),
            "candles": (
                root + "/bounded_probe/v1/candles",
                {
                    "instrument_id": "NSE:EQ:BENCH00",
                    "timeframe": "1m",
                    "start": f"{dates[0]}T00:00:00Z",
                    "end": f"{dates[-1]}T23:59:59Z",
                    "limit": 2000,
                },
            ),
        }
        measurements = {}
        for name, (path, query) in workload.items():
            samples = []
            for _ in range(7):
                start = perf_counter()
                response = client.get(path, params=query)
                samples.append((perf_counter() - start) * 1000)
                response.raise_for_status()
            data = response.json()["data"]
            measurements[name] = {
                "first_ms": round(samples[0], 2),
                "warm_median_ms": round(median(samples[1:]), 2),
                "warm_max_ms": round(max(samples[1:]), 2),
                "response_bytes": len(response.content),
            }
            if name == "candles":
                if len(data["items"]) != 2000 or data["next_offset"] != 2000:
                    raise RuntimeError("Expected a full candle page and a continuation offset.")
                measurements[name]["verified_parquet_files"] = data["verified_files"]
        print(
            json.dumps(
                {
                    "synthetic_candles": count,
                    "manifest_count": snapshot.manifest_count,
                    "peak_process_rss_mib": round(fixture._rss_mib(), 1),
                    "requests": measurements,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
