"""Canonical logical digests shared by replay and downstream verification."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING

from quantedge.backtesting.exceptions import BacktestDataError

if TYPE_CHECKING:
    from quantedge.backtesting.contracts import (
        BacktestReplayResult,
        ReplayStateSnapshot,
        ReproducibilityManifest,
        SimulationDiagnostics,
    )
    from quantedge.backtesting.orders import ExecutionReport
    from quantedge.portfolio.accounting import AccountingReport
    from quantedge.strategies import TradingSignal


def canonical_bytes(payload: object) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")


def digest(payload: object) -> str:
    return hashlib.sha256(canonical_bytes(payload)).hexdigest()


def signal_digest(signals: Iterable[TradingSignal]) -> str:
    hasher = hashlib.sha256()
    for signal in signals:
        hasher.update(canonical_bytes(signal.model_dump(mode="json")))
    return hasher.hexdigest()


def execution_digest(report: ExecutionReport, policy_digest: str | None) -> str:
    return digest(
        {
            "execution_policy_digest": policy_digest,
            "execution_report": report.model_dump(mode="json"),
        }
    )


def accounting_digest(
    report: AccountingReport,
    policy_digest: str | None,
    sizing_digest: str | None,
    fees: tuple[str, ...],
    evidence: Mapping[str, object],
) -> str:
    return digest(
        {
            **evidence,
            "accounting_policy_digest": policy_digest,
            "sizing_policy_digest": sizing_digest,
            "fee_schedule_digests": fees,
            "accounting_report": report.model_dump(
                mode="json", exclude={"equity_history_complete_persisted", "equity_history_ref"}
            ),
        }
    )


def result_digest(
    manifest: ReproducibilityManifest,
    state: ReplayStateSnapshot,
    diagnostics: SimulationDiagnostics,
    signals_sha256: str,
    execution_sha256: str | None,
    accounting_sha256: str | None,
) -> str:
    payload: dict[str, object] = {
        "dataset_snapshot_digest": manifest.dataset_ref.snapshot_digest,
        "reference_snapshot_id": manifest.reference_snapshot_id,
        "quality_report_ref": manifest.quality_report_ref.model_dump(mode="json")
        if manifest.quality_report_ref
        else None,
        "strategy_config_digest": manifest.strategy_config_digest,
        "backtest_config_digest": manifest.backtest_config_digest,
        "replay_state": state.model_dump(mode="json"),
        "diagnostics": diagnostics.model_dump(mode="json"),
        "signals_sha256": signals_sha256,
    }
    if manifest.universe_provenance is not None:
        payload["universe_provenance"] = manifest.universe_provenance.model_dump(mode="json")
    if manifest.feature_manifest is not None:
        payload["feature_manifest_id"] = manifest.feature_manifest.manifest_id
    if execution_sha256 is not None:
        payload.update(
            execution_policy_digest=manifest.execution_policy_digest,
            execution_fingerprint_sha256=execution_sha256,
        )
    if accounting_sha256 is not None:
        payload.update(
            accounting_policy_digest=manifest.accounting_policy_digest,
            accounting_fingerprint_sha256=accounting_sha256,
        )
    return digest(payload)


def evidence_digest(run: BacktestReplayResult) -> str:
    return digest(
        run.model_dump(
            mode="json",
            include={
                "position_fill_entries",
                "session_bounds",
                "closing_valuations",
                "config",
                "manifest",
                "integrity_version",
                "accounting_evidence",
                "signals_sha256",
                "accounting_report",
            },
        )
        | {"result_sha256": run.identity.result_fingerprint_sha256}
    )


def verify_run_fingerprints(run: BacktestReplayResult) -> bool:
    """Check independently recomputable hashes and report whether a run has a versioned seal."""
    manifest = run.manifest
    execution = run.execution_report
    if manifest.execution_profile != (None if execution is None else execution.execution_profile):
        raise BacktestDataError("Replay execution profile mismatch.")
    if (
        execution is not None
        and execution_digest(execution, manifest.execution_policy_digest)
        != run.execution_fingerprint_sha256
    ):
        raise BacktestDataError("Execution report fingerprint mismatch.")
    if run.integrity_version is None:
        if (
            run.evidence_sha256 is not None
            or run.accounting_evidence is not None
            or run.signals_sha256 is not None
        ):
            raise BacktestDataError("Incomplete replay integrity metadata.")
        return False
    if run.accounting_evidence is None or run.signals_sha256 is None:
        raise BacktestDataError("Missing replay fingerprint inputs.")
    accounting = run.accounting_report
    actual_accounting = (
        accounting_digest(
            accounting,
            manifest.accounting_policy_digest,
            manifest.sizing_policy_digest,
            manifest.fee_schedule_digests,
            run.accounting_evidence,
        )
        if accounting
        else None
    )
    if actual_accounting != run.accounting_fingerprint_sha256:
        raise BacktestDataError("Accounting report fingerprint mismatch.")
    if execution is None and run.execution_fingerprint_sha256 is not None:
        raise BacktestDataError("Missing fingerprinted execution report.")
    if (run.config.collect_signals or run.signals) and signal_digest(
        run.signals
    ) != run.signals_sha256:
        raise BacktestDataError("Collected signal fingerprint mismatch.")
    if (
        result_digest(
            manifest,
            run.replay_state,
            run.diagnostics,
            run.signals_sha256,
            run.execution_fingerprint_sha256,
            actual_accounting,
        )
        != run.identity.result_fingerprint_sha256
    ):
        raise BacktestDataError("Replay result fingerprint mismatch.")
    if run.evidence_sha256 != evidence_digest(run):
        raise BacktestDataError("Persisted replay evidence fingerprint mismatch.")
    return True
