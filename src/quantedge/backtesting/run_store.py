"""Local checksum-verified JSON persistence for Phase 2A backtest replay metadata & runs."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path

from quantedge.backtesting.contracts import BacktestReplayResult
from quantedge.backtesting.exceptions import BacktestDataError
from quantedge.backtesting.fingerprints import evidence_digest, verify_run_fingerprints
from quantedge.backtesting.orders import ExecutionProfile
from quantedge.portfolio import (
    PortfolioAccountant,
    PortfolioEquitySnapshot,
    PortfolioReconciliationError,
    iter_equity_history_parquet,
)
from quantedge.portfolio.equity_history import read_equity_history_page
from quantedge.storage import resolve_safe_path, validate_safe_token


class BacktestRunStore:
    """Stores serialized `BacktestReplayResult` & complete SHA-256 equity history artifacts."""

    def __init__(self, warehouse_root: Path) -> None:
        self._root = warehouse_root.resolve()
        self._runs_dir = resolve_safe_path(self._root, "gold", "backtest_runs")
        self._runs_dir.mkdir(parents=True, exist_ok=True)

    def _run_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.json")

    def _sha_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.sha256")

    def _equity_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.equity.parquet")

    def _equity_sha_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.equity.sha256")

    @staticmethod
    def _check_execution_profile(result: BacktestReplayResult) -> None:
        profile = (
            None if result.execution_report is None else result.execution_report.execution_profile
        )
        if profile != result.manifest.execution_profile or profile not in (
            None,
            ExecutionProfile.LEGACY_EXPLORATORY,
        ):
            raise BacktestDataError(
                "Warehouse persistence requires a consistent legacy execution profile."
            )

    def save_run(
        self,
        result: BacktestReplayResult,
        *,
        accountant: PortfolioAccountant | None = None,
    ) -> BacktestReplayResult:
        """Atomically persist `result`, complete Parquet equity history, and SHA-256 digests."""
        result.config.require_supported_execution(
            execution_requested=result.has_execution_evidence or accountant is not None
        )
        self._check_execution_profile(result)
        if result.evidence_sha256 is not None:
            verify_run_fingerprints(result)
        stored = result
        if stored.accounting_report is not None and accountant is not None:
            eq_target = self._equity_path(stored.identity.run_id)
            eq_sha_target = self._equity_sha_path(stored.identity.run_id)
            eq_ref = accountant.export_equity_history(
                eq_target,
                relative_path=eq_target.name,
            )
            self._atomic_write(eq_sha_target, eq_ref.sha256_checksum.encode("utf-8"))
            updated_acct = stored.accounting_report.model_copy(
                update={
                    "equity_history_complete_persisted": True,
                    "equity_history_ref": eq_ref,
                }
            )
            stored = stored.model_copy(update={"accounting_report": updated_acct})

        if stored.integrity_version is not None:
            stored = stored.model_copy(update={"evidence_sha256": evidence_digest(stored)})
            verify_run_fingerprints(stored)
        target = self._run_path(stored.identity.run_id)
        sha_target = self._sha_path(stored.identity.run_id)
        payload = json.dumps(stored.model_dump(mode="json"), indent=2, sort_keys=True).encode(
            "utf-8"
        )
        digest = hashlib.sha256(payload).hexdigest().encode("utf-8")

        self._atomic_write(target, payload)
        self._atomic_write(sha_target, digest)
        return stored

    def load_run(self, run_id: str) -> BacktestReplayResult:
        """Load and verify SHA-256 integrity of a stored `BacktestReplayResult`."""
        target = self._run_path(run_id)
        sha_target = self._sha_path(run_id)
        if not target.is_file() or not sha_target.is_file():
            raise BacktestDataError(f"Backtest run {run_id!r} not found in {self._runs_dir}.")
        raw = target.read_bytes()
        expected = sha_target.read_text(encoding="utf-8").strip()
        actual = hashlib.sha256(raw).hexdigest()
        if actual != expected:
            raise BacktestDataError(
                f"Checksum mismatch for backtest run {run_id!r}: expected {expected}, got {actual}."
            )
        result = BacktestReplayResult.model_validate_json(raw)
        self._check_execution_profile(result)
        return result

    def load_equity_history(
        self, run_id: str, *, batch_size: int = 4_096
    ) -> Iterator[PortfolioEquitySnapshot]:
        """Stream complete chronological equity history for `run_id`, verifying SHA-256."""
        yield from self.iter_verified_equity_history(self.load_run(run_id), batch_size=batch_size)

    def iter_verified_equity_history(
        self,
        result: BacktestReplayResult,
        *,
        batch_size: int = 4_096,
    ) -> Iterator[PortfolioEquitySnapshot]:
        """Verify the stream against the exact metadata object selected by the reader."""
        run_id = result.identity.run_id
        if result.accounting_report is None:
            raise BacktestDataError(f"Backtest run {run_id!r} has no Phase 2C accounting_report.")
        ref = result.accounting_report.equity_history_ref
        if ref is None or not result.accounting_report.equity_history_complete_persisted:
            raise BacktestDataError(
                f"Backtest run {run_id!r} lacks complete persisted equity_history_ref."
            )
        eq_path = self._equity_path(run_id)
        eq_sha_path = self._equity_sha_path(run_id)
        if not eq_path.is_file() or not eq_sha_path.is_file():
            raise BacktestDataError(f"Equity history artifact missing for backtest run {run_id!r}.")
        sidecar_sha = eq_sha_path.read_text(encoding="utf-8").strip()
        if sidecar_sha != ref.sha256_checksum:
            raise BacktestDataError(
                f"Equity sidecar checksum mismatch for {run_id!r}: "
                f"{sidecar_sha} != {ref.sha256_checksum}."
            )
        try:
            yield from iter_equity_history_parquet(
                eq_path,
                expected_file_sha256=ref.sha256_checksum,
                expected_content_sha256=result.accounting_report.equity_history_sha256,
                expected_row_count=result.accounting_report.equity_history_total_count,
                batch_size=batch_size,
            )
        except PortfolioReconciliationError as exc:
            raise BacktestDataError(f"Equity history integrity verification failed: {exc}") from exc

    def list_run_ids(self) -> tuple[str, ...]:
        """Return sorted saved run IDs."""
        if not self._runs_dir.exists():
            return ()
        return tuple(sorted(p.stem for p in self._runs_dir.glob("*.json")))

    def _atomic_write(self, target: Path, data: bytes) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, target)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise


class BacktestRunReader:
    """Strictly read-only access to persisted `BacktestReplayResult` artifacts."""

    def __init__(self, warehouse_root: Path) -> None:
        self._root = warehouse_root.resolve()
        self._runs_dir = resolve_safe_path(self._root, "gold", "backtest_runs")

    def _run_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.json")

    def _sha_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.sha256")

    def _equity_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.equity.parquet")

    def _equity_sha_path(self, run_id: str) -> Path:
        safe_id = validate_safe_token(run_id, field_name="run_id")
        return resolve_safe_path(self._runs_dir, f"{safe_id}.equity.sha256")

    def _is_safe_file(self, path: Path) -> bool:
        try:
            return path.is_file() and not path.is_symlink()
        except OSError:
            return False

    def list_run_ids(self, *, limit: int | None = None, offset: int = 0) -> tuple[str, ...]:
        """Return deterministically sorted regular-file run IDs without creating directories."""
        if not self._runs_dir.is_dir():
            return ()
        run_ids: list[str] = []
        for entry in self._runs_dir.iterdir():
            if entry.suffix != ".json" or entry.name.startswith("."):
                continue
            if not self._is_safe_file(entry):
                continue
            try:
                safe_id = validate_safe_token(entry.stem, field_name="run_id")
            except ValueError:
                continue
            run_ids.append(safe_id)
        run_ids.sort()
        if limit is None:
            return tuple(run_ids[offset:])
        return tuple(run_ids[offset : offset + limit])

    def load_run(self, run_id: str) -> BacktestReplayResult:
        """Load and verify SHA-256 integrity of a stored run without writing anything."""
        target = self._run_path(run_id)
        sha_target = self._sha_path(run_id)
        if not self._is_safe_file(target):
            raise FileNotFoundError(f"Backtest run {run_id!r} not found.")
        if not self._is_safe_file(sha_target):
            raise BacktestDataError(f"Checksum sidecar missing for backtest run {run_id!r}.")
        raw = target.read_bytes()
        expected = sha_target.read_text(encoding="utf-8").strip()
        actual = hashlib.sha256(raw).hexdigest()
        if actual != expected:
            raise BacktestDataError(f"Checksum mismatch for backtest run {run_id!r}.")
        result = BacktestReplayResult.model_validate_json(raw)
        BacktestRunStore._check_execution_profile(result)
        return result

    def iter_verified_equity_history(
        self,
        result: BacktestReplayResult,
        *,
        batch_size: int = 512,
    ) -> Iterator[PortfolioEquitySnapshot]:
        """Stream verified equity snapshots for an already loaded run."""
        run_id = result.identity.run_id
        if result.accounting_report is None:
            raise BacktestDataError(f"Backtest run {run_id!r} has no accounting_report.")
        ref = result.accounting_report.equity_history_ref
        if ref is None or not result.accounting_report.equity_history_complete_persisted:
            raise BacktestDataError(
                f"Backtest run {run_id!r} lacks complete persisted equity_history_ref."
            )
        eq_path = self._equity_path(run_id)
        eq_sha_path = self._equity_sha_path(run_id)
        if not self._is_safe_file(eq_path) or not self._is_safe_file(eq_sha_path):
            raise BacktestDataError(f"Equity history artifact missing for backtest run {run_id!r}.")
        sidecar_sha = eq_sha_path.read_text(encoding="utf-8").strip()
        if sidecar_sha != ref.sha256_checksum:
            raise BacktestDataError(f"Equity sidecar checksum mismatch for {run_id!r}.")
        try:
            yield from iter_equity_history_parquet(
                eq_path,
                expected_file_sha256=ref.sha256_checksum,
                expected_content_sha256=result.accounting_report.equity_history_sha256,
                expected_row_count=result.accounting_report.equity_history_total_count,
                batch_size=batch_size,
            )
        except PortfolioReconciliationError as exc:
            raise BacktestDataError(f"Equity history integrity verification failed: {exc}") from exc

    def read_equity_page(
        self,
        result: BacktestReplayResult,
        *,
        offset: int,
        limit: int,
        batch_size: int = 4_096,
    ) -> tuple[list[PortfolioEquitySnapshot], Decimal | None, int, bool]:
        """Read a bounded verified equity page without decoding skipped rows."""
        run_id = result.identity.run_id
        if result.accounting_report is None:
            raise BacktestDataError(f"Backtest run {run_id!r} has no accounting_report.")
        ref = result.accounting_report.equity_history_ref
        if ref is None or not result.accounting_report.equity_history_complete_persisted:
            raise BacktestDataError(
                f"Backtest run {run_id!r} lacks complete persisted equity_history_ref."
            )
        eq_path = self._equity_path(run_id)
        eq_sha_path = self._equity_sha_path(run_id)
        if not self._is_safe_file(eq_path) or not self._is_safe_file(eq_sha_path):
            raise BacktestDataError(f"Equity history artifact missing for backtest run {run_id!r}.")
        sidecar_sha = eq_sha_path.read_text(encoding="utf-8").strip()
        if sidecar_sha != ref.sha256_checksum:
            raise BacktestDataError(f"Equity sidecar checksum mismatch for {run_id!r}.")
        try:
            return read_equity_history_page(
                eq_path,
                offset=offset,
                limit=limit,
                expected_file_sha256=ref.sha256_checksum,
                expected_content_sha256=result.accounting_report.equity_history_sha256,
                expected_row_count=result.accounting_report.equity_history_total_count,
                batch_size=batch_size,
            )
        except PortfolioReconciliationError as exc:
            raise BacktestDataError(f"Equity history integrity verification failed: {exc}") from exc
