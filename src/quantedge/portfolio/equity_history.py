"""Bounded-memory streaming Parquet persistence for complete Phase 2C equity history."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import tempfile
import weakref
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from quantedge.portfolio.contracts import (
    EQUITY_HISTORY_SCHEMA_VERSION,
    EquityHistoryRef,
    PortfolioEquitySnapshot,
    PortfolioReconciliationError,
    round_inr,
)

EQUITY_HISTORY_ARROW_SCHEMA = pa.schema(
    [
        pa.field("sequence_number", pa.int64(), nullable=False),
        pa.field("portfolio_id", pa.string(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("snapshot_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("cash_balance", pa.decimal128(18, 2), nullable=False),
        pa.field("reserved_cash", pa.decimal128(18, 2), nullable=False),
        pa.field("unsettled_cash", pa.decimal128(18, 2), nullable=False),
        pa.field("available_cash", pa.decimal128(18, 2), nullable=False),
        pa.field("positions_market_value", pa.decimal128(18, 2), nullable=True),
        pa.field("total_equity", pa.decimal128(18, 2), nullable=True),
        pa.field("gross_realized_pnl", pa.decimal128(18, 2), nullable=False),
        pa.field("net_realized_pnl", pa.decimal128(18, 2), nullable=False),
        pa.field("gross_unrealized_pnl", pa.decimal128(18, 2), nullable=True),
        pa.field("net_unrealized_pnl", pa.decimal128(18, 2), nullable=True),
        pa.field("cumulative_transaction_costs", pa.decimal128(18, 2), nullable=False),
        pa.field("gross_exposure", pa.decimal128(18, 2), nullable=True),
        pa.field("exposure_pct", pa.decimal128(12, 4), nullable=True),
        pa.field("open_positions_count", pa.int64(), nullable=False),
        pa.field("stale_instrument_ids", pa.list_(pa.string()), nullable=False),
        pa.field("unvalued_instrument_ids", pa.list_(pa.string()), nullable=False),
        pa.field("valuation_complete", pa.bool_(), nullable=False),
    ],
    metadata={
        b"schema_version": EQUITY_HISTORY_SCHEMA_VERSION.encode("utf-8"),
        b"is_complete_history": b"true",
    },
)

_EXPOSURE_QUANTUM = Decimal("0.0001")


def canonical_equity_snapshot_bytes(snap: PortfolioEquitySnapshot) -> bytes:
    """Serialize snapshot deterministically for streaming SHA-256 history integrity."""
    return json.dumps(snap.model_dump(mode="json"), sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )


def _sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1_048_576)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def _rows_to_table(rows: list[tuple[int, PortfolioEquitySnapshot]]) -> pa.Table:
    return pa.table(
        {
            "sequence_number": pa.array([seq for seq, _ in rows], type=pa.int64()),
            "portfolio_id": pa.array([s.portfolio_id for _, s in rows], type=pa.string()),
            "currency": pa.array([s.currency for _, s in rows], type=pa.string()),
            "snapshot_time_utc": pa.array(
                [s.snapshot_time_utc.astimezone(UTC) for _, s in rows],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "cash_balance": pa.array(
                [round_inr(s.cash_balance) for _, s in rows], type=pa.decimal128(18, 2)
            ),
            "reserved_cash": pa.array(
                [round_inr(s.reserved_cash) for _, s in rows], type=pa.decimal128(18, 2)
            ),
            "unsettled_cash": pa.array(
                [round_inr(s.unsettled_cash) for _, s in rows], type=pa.decimal128(18, 2)
            ),
            "available_cash": pa.array(
                [round_inr(s.available_cash) for _, s in rows], type=pa.decimal128(18, 2)
            ),
            "positions_market_value": pa.array(
                [
                    round_inr(s.positions_market_value)
                    if s.positions_market_value is not None
                    else None
                    for _, s in rows
                ],
                type=pa.decimal128(18, 2),
            ),
            "total_equity": pa.array(
                [
                    round_inr(s.total_equity) if s.total_equity is not None else None
                    for _, s in rows
                ],
                type=pa.decimal128(18, 2),
            ),
            "gross_realized_pnl": pa.array(
                [round_inr(s.gross_realized_pnl) for _, s in rows], type=pa.decimal128(18, 2)
            ),
            "net_realized_pnl": pa.array(
                [round_inr(s.net_realized_pnl) for _, s in rows], type=pa.decimal128(18, 2)
            ),
            "gross_unrealized_pnl": pa.array(
                [
                    round_inr(s.gross_unrealized_pnl)
                    if s.gross_unrealized_pnl is not None
                    else None
                    for _, s in rows
                ],
                type=pa.decimal128(18, 2),
            ),
            "net_unrealized_pnl": pa.array(
                [
                    round_inr(s.net_unrealized_pnl) if s.net_unrealized_pnl is not None else None
                    for _, s in rows
                ],
                type=pa.decimal128(18, 2),
            ),
            "cumulative_transaction_costs": pa.array(
                [round_inr(s.cumulative_transaction_costs) for _, s in rows],
                type=pa.decimal128(18, 2),
            ),
            "gross_exposure": pa.array(
                [
                    round_inr(s.gross_exposure) if s.gross_exposure is not None else None
                    for _, s in rows
                ],
                type=pa.decimal128(18, 2),
            ),
            "exposure_pct": pa.array(
                [
                    round_inr(s.exposure_pct, _EXPOSURE_QUANTUM)
                    if s.exposure_pct is not None
                    else None
                    for _, s in rows
                ],
                type=pa.decimal128(12, 4),
            ),
            "open_positions_count": pa.array(
                [s.open_positions_count for _, s in rows], type=pa.int64()
            ),
            "stale_instrument_ids": pa.array(
                [list(s.stale_instrument_ids) for _, s in rows], type=pa.list_(pa.string())
            ),
            "unvalued_instrument_ids": pa.array(
                [list(s.unvalued_instrument_ids) for _, s in rows], type=pa.list_(pa.string())
            ),
            "valuation_complete": pa.array(
                [s.valuation_complete for _, s in rows], type=pa.bool_()
            ),
        },
        schema=EQUITY_HISTORY_ARROW_SCHEMA,
    )


def _cleanup_temp_dir(tmp_dir: Path) -> None:
    if not tmp_dir.exists():
        return
    for item in tmp_dir.iterdir():
        with contextlib.suppress(OSError):
            item.unlink()
    with contextlib.suppress(OSError):
        tmp_dir.rmdir()


def _decode_batch(
    rb: pa.RecordBatch,
    *,
    prev_seq: int,
    prev_ts: datetime | None,
) -> tuple[list[PortfolioEquitySnapshot], int, datetime | None]:
    cols = [rb.column(i).to_pylist() for i in range(21)]
    out: list[PortfolioEquitySnapshot] = []
    cur_seq = prev_seq
    cur_ts = prev_ts
    for (
        seq_no,
        port_id,
        curr,
        ts_utc,
        cash_bal,
        res_cash,
        uns_cash,
        avail_cash,
        pos_mv,
        tot_eq,
        gross_real,
        net_real,
        gross_unr,
        net_unr,
        cum_costs,
        gross_exp,
        exp_pct,
        open_cnt,
        stale_ids,
        unvalued_ids,
        val_complete,
    ) in zip(*cols, strict=True):
        if seq_no != cur_seq + 1:
            raise PortfolioReconciliationError(
                f"Non-sequential equity history index: expected {cur_seq + 1}, got {seq_no}."
            )
        cur_seq = seq_no
        ts = ts_utc.astimezone(UTC)
        if cur_ts is not None and ts < cur_ts:
            raise PortfolioReconciliationError(
                f"Non-monotonic equity snapshot timestamp {ts.isoformat()} < {cur_ts.isoformat()}."
            )
        cur_ts = ts
        out.append(
            PortfolioEquitySnapshot(
                portfolio_id=port_id,
                currency=curr,
                snapshot_time_utc=ts,
                cash_balance=cash_bal,
                reserved_cash=res_cash,
                unsettled_cash=uns_cash,
                available_cash=avail_cash,
                positions_market_value=pos_mv,
                total_equity=tot_eq,
                gross_realized_pnl=gross_real,
                net_realized_pnl=net_real,
                gross_unrealized_pnl=gross_unr,
                net_unrealized_pnl=net_unr,
                cumulative_transaction_costs=cum_costs,
                gross_exposure=gross_exp,
                exposure_pct=exp_pct,
                open_positions_count=open_cnt,
                stale_instrument_ids=tuple(stale_ids or ()),
                unvalued_instrument_ids=tuple(unvalued_ids or ()),
                valuation_complete=bool(val_complete),
            )
        )
    return out, cur_seq, cur_ts


class EquityHistoryStreamWriter:
    """Streams every `PortfolioEquitySnapshot` in bounded RAM via chunked Parquet part files."""

    def __init__(self, *, chunk_size: int = 4_096) -> None:
        if chunk_size < 1:
            raise ValueError("chunk_size must be >= 1.")
        self._chunk_size = chunk_size
        self._spool_dir = Path(tempfile.mkdtemp(prefix="qe_eqhist_"))
        self._finalizer = weakref.finalize(self, _cleanup_temp_dir, self._spool_dir)
        self._part_count = 0
        self._buffer: list[tuple[int, PortfolioEquitySnapshot]] = []
        self._row_count = 0
        self._first_ts: datetime | None = None
        self._last_ts: datetime | None = None

    @property
    def row_count(self) -> int:
        """Return total snapshots emitted chronologically across parts and active buffer."""
        return self._row_count

    @property
    def first_snapshot_utc(self) -> datetime | None:
        """Return timestamp of earliest recorded equity snapshot."""
        return self._first_ts

    @property
    def last_snapshot_utc(self) -> datetime | None:
        """Return timestamp of latest recorded equity snapshot."""
        return self._last_ts

    def append(self, snapshot: PortfolioEquitySnapshot) -> None:
        """Append one snapshot, flushing a bounded Parquet part whenever chunk_size fills."""
        if self._last_ts is not None and snapshot.snapshot_time_utc < self._last_ts:
            raise PortfolioReconciliationError(
                f"Non-monotonic equity snapshot timestamp {snapshot.snapshot_time_utc.isoformat()}"
                f" < {self._last_ts.isoformat()}."
            )
        self._row_count += 1
        if self._first_ts is None:
            self._first_ts = snapshot.snapshot_time_utc
        self._last_ts = snapshot.snapshot_time_utc
        self._buffer.append((self._row_count, snapshot))
        if len(self._buffer) >= self._chunk_size:
            self._flush_part()

    def _flush_part(self) -> None:
        if not self._buffer:
            return
        part_path = self._spool_dir / f"part_{self._part_count:06d}.parquet"
        pq.write_table(_rows_to_table(self._buffer), part_path, compression="zstd")
        self._part_count += 1
        self._buffer.clear()

    def _parts(self) -> Iterator[Path]:
        for index in range(self._part_count):
            yield self._spool_dir / f"part_{index:06d}.parquet"

    def iter_snapshots(self) -> Iterator[PortfolioEquitySnapshot]:
        """Yield complete chronological equity snapshots from Parquet parts plus tail buffer."""
        previous_sequence = 0
        previous_time = None
        for part_path in self._parts():
            pf = pq.ParquetFile(part_path)
            for rb in pf.iter_batches(batch_size=self._chunk_size):
                decoded, previous_sequence, previous_time = _decode_batch(
                    rb, prev_seq=previous_sequence, prev_ts=previous_time
                )
                yield from decoded
        for _, snap in self._buffer:
            yield snap

    def export_parquet(
        self,
        destination_path: Path,
        *,
        relative_path: str | None = None,
        content_sha256: str,
    ) -> EquityHistoryRef:
        """Write complete single-file SHA-256 Parquet artifact in bounded streaming memory."""
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{destination_path.name}.",
            suffix=".tmp",
            dir=destination_path.parent,
        )
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            writer = pq.ParquetWriter(tmp_path, EQUITY_HISTORY_ARROW_SCHEMA, compression="zstd")
            try:
                for part_path in self._parts():
                    pf = pq.ParquetFile(part_path)
                    for rb in pf.iter_batches(batch_size=self._chunk_size):
                        writer.write_batch(rb)
                if self._buffer:
                    writer.write_table(_rows_to_table(self._buffer))
            finally:
                writer.close()
            os.replace(tmp_path, destination_path)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise

        file_sha = _sha256_file(destination_path)
        return EquityHistoryRef(
            relative_path=relative_path or destination_path.name,
            sha256_checksum=file_sha,
            content_sha256=content_sha256,
            row_count=self._row_count,
            first_snapshot_utc=self._first_ts,
            last_snapshot_utc=self._last_ts,
            is_complete_history=True,
        )

    def close(self) -> None:
        """Delete temporary spooled part files cleanly."""
        self._buffer.clear()
        self._part_count = 0
        self._finalizer()


def iter_equity_history_parquet(
    path: Path,
    *,
    expected_file_sha256: str | None = None,
    expected_content_sha256: str | None = None,
    expected_row_count: int | None = None,
    batch_size: int = 4_096,
) -> Iterator[PortfolioEquitySnapshot]:
    """Stream validated `PortfolioEquitySnapshot` rows from persisted Parquet with verification."""
    if not path.is_file():
        raise PortfolioReconciliationError(f"Equity history Parquet file missing: {path!r}.")
    if expected_file_sha256 is not None:
        actual_sha = _sha256_file(path)
        if actual_sha != expected_file_sha256:
            raise PortfolioReconciliationError(
                f"Equity history file SHA-256 mismatch for {path.name!r}: "
                f"expected {expected_file_sha256}, got {actual_sha}."
            )

    pf = pq.ParquetFile(path)
    if not pf.schema_arrow.equals(EQUITY_HISTORY_ARROW_SCHEMA) or (
        pf.schema_arrow.metadata != EQUITY_HISTORY_ARROW_SCHEMA.metadata
    ):
        raise PortfolioReconciliationError(
            "Unexpected equity history schema or completeness marker."
        )
    if expected_row_count is not None and pf.metadata.num_rows != expected_row_count:
        raise PortfolioReconciliationError(
            f"Equity history row count mismatch: expected {expected_row_count}, "
            f"got {pf.metadata.num_rows}."
        )

    content_hasher = hashlib.sha256()
    prev_seq = 0
    prev_ts: datetime | None = None

    for rb in pf.iter_batches(batch_size=batch_size):
        decoded, prev_seq, prev_ts = _decode_batch(rb, prev_seq=prev_seq, prev_ts=prev_ts)
        for snap in decoded:
            content_hasher.update(canonical_equity_snapshot_bytes(snap))
            yield snap

    if expected_content_sha256 is not None:
        actual_content_sha = content_hasher.hexdigest()
        if actual_content_sha != expected_content_sha256:
            raise PortfolioReconciliationError(
                f"Equity history content digest mismatch: expected {expected_content_sha256}, "
                f"got {actual_content_sha}."
            )


def read_equity_history_page(
    path: Path,
    *,
    offset: int,
    limit: int,
    expected_file_sha256: str,
    expected_content_sha256: str,
    expected_row_count: int,
    batch_size: int = 4_096,
) -> tuple[list[PortfolioEquitySnapshot], Decimal | None, int, bool]:
    """Read a bounded page `[offset, offset+limit)` with column-pruned prior-peak tracking.

    Always verifies full-file SHA-256, Arrow schema/completeness marker, and row count.
    Verifies streaming `expected_content_sha256` when the requested slice covers all rows,
    returning `(snapshots, prior_peak_equity, total_rows, content_digest_verified)`.
    """
    if offset < 0 or limit < 1:
        raise ValueError("offset must be >= 0 and limit must be >= 1.")
    if not path.is_file():
        raise PortfolioReconciliationError(f"Equity history Parquet file missing: {path!r}.")
    actual_sha = _sha256_file(path)
    if actual_sha != expected_file_sha256:
        raise PortfolioReconciliationError(
            f"Equity history file SHA-256 mismatch for {path.name!r}: "
            f"expected {expected_file_sha256}, got {actual_sha}."
        )

    pf = pq.ParquetFile(path)
    if not pf.schema_arrow.equals(EQUITY_HISTORY_ARROW_SCHEMA) or (
        pf.schema_arrow.metadata != EQUITY_HISTORY_ARROW_SCHEMA.metadata
    ):
        raise PortfolioReconciliationError(
            "Unexpected equity history schema or completeness marker."
        )
    total_rows = int(pf.metadata.num_rows)
    if total_rows != expected_row_count:
        raise PortfolioReconciliationError(
            f"Equity history row count mismatch: expected {expected_row_count}, got {total_rows}."
        )

    # Column-pruned peak scan strictly for rows before `offset` (zero full-row decode).
    prior_peak: Decimal | None = None
    if offset > 0 and total_rows > 0:
        seen = 0
        for rb in pf.iter_batches(
            batch_size=batch_size, columns=["total_equity", "valuation_complete"]
        ):
            remaining = offset - seen
            if remaining <= 0:
                break
            take = min(rb.num_rows, remaining)
            eq_vals = rb.column(0).slice(0, take).to_pylist()
            ok_vals = rb.column(1).slice(0, take).to_pylist()
            for eq, ok in zip(eq_vals, ok_vals, strict=True):
                if eq is not None and ok and (prior_peak is None or eq > prior_peak):
                    prior_peak = eq
            seen += take

    # Decode only the overlapping batches for `[offset, offset + limit)`.
    end = offset + limit
    verify_content = offset == 0 and end >= total_rows
    content_hasher = hashlib.sha256() if verify_content else None
    out: list[PortfolioEquitySnapshot] = []
    if offset < total_rows:
        row_cursor = 0
        prev_seq = offset
        prev_ts: datetime | None = None
        for rb in pf.iter_batches(batch_size=batch_size):
            batch_end = row_cursor + rb.num_rows
            if batch_end <= offset:
                row_cursor = batch_end
                continue
            if row_cursor >= end:
                break
            slice_start = max(0, offset - row_cursor)
            slice_len = min(rb.num_rows, end - row_cursor) - slice_start
            sliced = rb.slice(slice_start, slice_len)
            decoded, prev_seq, prev_ts = _decode_batch(sliced, prev_seq=prev_seq, prev_ts=prev_ts)
            if content_hasher is not None:
                for snap in decoded:
                    content_hasher.update(canonical_equity_snapshot_bytes(snap))
            out.extend(decoded)
            row_cursor = batch_end

    if verify_content and content_hasher is not None:
        actual_content_sha = content_hasher.hexdigest()
        if actual_content_sha != expected_content_sha256:
            raise PortfolioReconciliationError(
                f"Equity history content digest mismatch: expected {expected_content_sha256}, "
                f"got {actual_content_sha}."
            )
    return out, prior_peak, total_rows, verify_content
