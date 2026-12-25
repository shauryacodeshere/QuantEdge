"""Storage and query limits for Phase 8A.2 inspection ports."""

import sqlite3
from contextlib import closing
from datetime import UTC, datetime

import pytest

from quantedge.core.readonly_sqlite import ReadSchemaError, read_sqlite
from quantedge.market_data import Timeframe
from quantedge.storage.contracts import CandleQuery, WarehouseConfig
from quantedge.storage.exceptions import WarehouseQueryLimitError
from quantedge.storage.warehouse import WarehouseReader

pytestmark = pytest.mark.unit


def test_read_sqlite_uses_a_read_only_transaction_and_checks_version(tmp_path):
    path = tmp_path / "evidence.sqlite"
    with closing(sqlite3.connect(path)) as writer, writer:
        writer.execute("CREATE TABLE meta(version TEXT)")
        writer.execute("INSERT INTO meta VALUES ('1')")
    before = path.read_bytes()
    with read_sqlite(path, version_query="SELECT version FROM meta", versions={"1"}) as reader:
        assert reader.in_transaction
        # Disabling query_only cannot turn the underlying read-only connection into a writer.
        reader.execute("PRAGMA query_only = OFF")
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            reader.execute("INSERT INTO meta VALUES ('2')")
    with (
        pytest.raises(ReadSchemaError),
        read_sqlite(path, version_query="SELECT version FROM meta", versions={"2"}),
    ):
        pytest.fail("An incompatible store must not be opened.")
    assert path.read_bytes() == before


def test_candle_reader_enforces_independent_memory_and_query_bounds(tmp_path):
    reader = WarehouseReader(
        WarehouseConfig(
            warehouse_root=tmp_path,
            catalog_path=tmp_path / "missing.sqlite",
        )
    )
    with closing(reader._query_connection()) as conn:
        value, threads, spill = conn.execute(
            "SELECT current_setting('memory_limit'), current_setting('threads'), "
            "current_setting('max_temp_directory_size')"
        ).fetchone()
        size, units = value.split()
        assert units == "MiB" and float(size) <= 256_000_000 / (1024 * 1024) + 0.1
        assert threads == 1 and spill == "0 bytes"
    with pytest.raises(WarehouseQueryLimitError):
        reader.query_candles(
            CandleQuery(
                dataset_id="bounded",
                dataset_version="v1",
                timeframe=Timeframe.M1,
                require_sealed=True,
                limit=2002,
                instrument_ids=("NSE:EQ:FIXTURE",),
                start_time_utc=datetime(2026, 12, 1, tzinfo=UTC),
                end_time_utc=datetime(2026, 12, 2, tzinfo=UTC),
            )
        )
    assert not reader.catalog.db_path.exists()
