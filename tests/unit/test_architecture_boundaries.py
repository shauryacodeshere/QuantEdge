"""Lightweight AST-based architectural import boundary enforcement tests."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

SRC_ROOT = Path(__file__).resolve().parents[2] / "src" / "quantedge"

FORBIDDEN_INTERNAL_IMPORTS: dict[str, set[str]] = {
    "core": {
        "analytics",
        "api",
        "backtesting",
        "execution",
        "features",
        "ingestion",
        "market_data",
        "models",
        "monitoring",
        "portfolio",
        "quality",
        "reference_data",
        "research",
        "risk",
        "storage",
        "strategies",
    },
    "market_data": {
        "analytics",
        "api",
        "backtesting",
        "execution",
        "features",
        "ingestion",
        "models",
        "monitoring",
        "portfolio",
        "quality",
        "reference_data",
        "research",
        "risk",
        "storage",
        "strategies",
    },
    "reference_data": {
        "analytics",
        "api",
        "backtesting",
        "execution",
        "features",
        "ingestion",
        "models",
        "monitoring",
        "portfolio",
        "quality",
        "research",
        "risk",
        "storage",
        "strategies",
    },
    "quality": {
        "analytics",
        "api",
        "backtesting",
        "execution",
        "features",
        "models",
        "monitoring",
        "portfolio",
        "research",
        "risk",
        "strategies",
    },
    "features": {
        "analytics",
        "api",
        "backtesting",
        "execution",
        "ingestion",
        "models",
        "portfolio",
        "quality",
        "reference_data",
        "research",
        "risk",
        "storage",
        "strategies",
    },
    "strategies": {"api", "backtesting", "execution", "portfolio", "quality", "research", "risk"},
    "models": {"api", "backtesting", "execution", "portfolio", "quality", "research", "risk"},
    "portfolio": {
        "analytics",
        "api",
        "backtesting",
        "execution",
        "ingestion",
        "quality",
        "research",
        "risk",
        "storage",
        "strategies",
    },
    "risk": {
        "api",
        "backtesting",
        "execution",
        "models",
        "quality",
        "reference_data",
        "research",
        "strategies",
    },
    "research": {"api", "execution"},
    "analytics": {"execution", "ingestion", "strategies"},
    "backtesting": {"api", "execution", "analytics"},
    "ingestion": {
        "analytics",
        "api",
        "backtesting",
        "execution",
        "features",
        "models",
        "monitoring",
        "portfolio",
        "quality",
        "research",
        "risk",
        "storage",
        "strategies",
    },
    "storage": {
        "api",
        "backtesting",
        "execution",
        "ingestion",
        "models",
        "quality",
        "research",
        "risk",
        "strategies",
    },
    "execution": {"analytics", "models", "quality", "research", "strategies"},
}

# Only ingestion.orchestrator coordinates storage; provider adapters & state stores must not.
_INGESTION_ALLOWED_STORAGE_FILES = frozenset({"orchestrator.py"})

FORBIDDEN_BROKER_MODULES: dict[str, set[str]] = {
    "core": {"fyers", "fyers_apiv3", "duckdb", "polars", "pyarrow", "httpx"},
    "market_data": {"fyers", "fyers_apiv3", "duckdb", "httpx"},
    "reference_data": {"fyers", "fyers_apiv3", "duckdb", "httpx"},
    "quality": {"fyers", "fyers_apiv3", "httpx"},
    "storage": {"fyers", "fyers_apiv3", "httpx"},
    "features": {"fyers", "fyers_apiv3", "httpx", "duckdb"},
    "strategies": {"fyers", "fyers_apiv3", "httpx"},
    "models": {"fyers", "fyers_apiv3", "httpx"},
    "research": {"fyers", "fyers_apiv3"},
    "backtesting": {"fyers", "fyers_apiv3", "httpx"},
    "risk": {"fyers", "fyers_apiv3", "httpx"},
}


def _extract_imported_modules(source: str, package_parts: tuple[str, ...]) -> set[str]:
    """Extract fully-qualified module names imported in `source`."""
    tree = ast.parse(source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0:
                if node.module:
                    imported.add(node.module)
            else:
                # Resolve relative import against package parts (package_parts excludes filename).
                keep = len(package_parts) - (node.level - 1)
                base = package_parts[:keep] if keep > 0 else ()
                if node.module:
                    imported.add(".".join((*base, node.module)))
                else:
                    for alias in node.names:
                        imported.add(".".join((*base, alias.name)))
    return imported


_API_ALLOWED_ADAPTERS = {
    "quantedge.__version__",
    "quantedge.core.readonly_sqlite.ReadSchemaError",
    "quantedge.ingestion.job_store.SQLiteJobStoreReader",
    "quantedge.ingestion.jobs.FailureCategory",
    "quantedge.ingestion.jobs.IngestionJobError",
    "quantedge.ingestion.jobs.JobStatus",
    "quantedge.ingestion.ops_db.IngestionOpsReader",
    "quantedge.market_data.AdjustmentStatus",
    "quantedge.market_data.AvailabilitySource",
    "quantedge.market_data.CalendarDayStatus",
    "quantedge.market_data.ExchangeCalendar",
    "quantedge.market_data.Timeframe",
    "quantedge.market_data.scaled_int64_to_decimal",
    "quantedge.quality.contracts.DatasetQualityMetrics",
    "quantedge.quality.contracts.DatasetReconciliationReport",
    "quantedge.quality.contracts.MissingCauseCategory",
    "quantedge.quality.contracts.ResearchPurpose",
    "quantedge.quality.exceptions.QualityReportIntegrityError",
    "quantedge.quality.exceptions.QualityReportNotFoundError",
    "quantedge.quality.readiness.evaluate_all_readiness_purposes",
    "quantedge.quality.report_store.QualityReportReader",
    "quantedge.reference_data.constituents.HistoricalConstituentRegistry",
    "quantedge.reference_data.contracts.CorporateActionType",
    "quantedge.reference_data.contracts.ReferenceSnapshot",
    "quantedge.reference_data.contracts.SourceGovernanceRecord",
    "quantedge.reference_data.contracts.VerificationStatus",
    "quantedge.reference_data.exceptions.ReferenceDataError",
    "quantedge.reference_data.repository.ReferenceDataReader",
    "quantedge.storage.contracts.CandleQuery",
    "quantedge.storage.contracts.DatasetHealthState",
    "quantedge.storage.contracts.DatasetLifecycleState",
    "quantedge.storage.contracts.DatasetSnapshot",
    "quantedge.storage.contracts.GovernanceStatus",
    "quantedge.storage.contracts.PublicationState",
    "quantedge.storage.contracts.WarehouseConfig",
    "quantedge.storage.contracts.WarehouseLayer",
    "quantedge.storage.exceptions.StorageError",
    "quantedge.storage.exceptions.WarehouseQueryLimitError",
    "quantedge.storage.warehouse.WarehouseReader",
    "quantedge.core.config.AppSettings",
    "quantedge.core.config.Environment",
    "quantedge.core.config.ExecutionMode",
    "quantedge.core.exceptions.ConfigurationError",
    "quantedge.core.exceptions.UnsafeExecutionModeError",
    "quantedge.core.config.load_settings",
    "quantedge.monitoring.alerts.AlertStoreReader",
    "quantedge.monitoring.alerts.AlertStoreError",
    "quantedge.monitoring.alerts.AlertEvent",
    "quantedge.monitoring.alerts.Incident",
    "quantedge.monitoring.health.HealthReason",
    "quantedge.monitoring.health.HealthState",
    "quantedge.analytics.contracts.DrawdownMetrics",
    "quantedge.analytics.contracts.MetricResult",
    "quantedge.analytics.contracts.PerformanceReport",
    "quantedge.analytics.report_store.ReportReader",
    "quantedge.backtesting.contracts.BacktestReplayResult",
    "quantedge.backtesting.contracts.SourceIdentityRecord",
    "quantedge.backtesting.exceptions.BacktestDataError",
    "quantedge.backtesting.run_store.BacktestRunReader",
    "quantedge.research.contracts.ResultReference",
    "quantedge.research.contracts.TrialStatus",
    "quantedge.research.ml_training.contracts.Evaluation",
    "quantedge.research.model_registry.reader.ModelRegistryReader",
    "quantedge.research.objectives.metric_evidence",
    "quantedge.research.objectives.non_dominated_sort",
    "quantedge.research.objectives.score",
    "quantedge.research.readers.ExperimentRegistryReader",
    "quantedge.research.readers.WalkRegistryReader",
    "quantedge.research.readers.parse_selection_parameters",
    "quantedge.research.walk_forward.FoldStatus",
    "quantedge.research.walk_forward.Window",
}
_API_FORBIDDEN_PACKAGES = {
    "pickle",
    "cloudpickle",
    "dill",
    "joblib",
    "torch",
    "fyers",
    "fyers_apiv3",
    "httpx",
    "requests",
    "importlib",
    "subprocess",
}


def _api_violations(source: str, package_parts: tuple[str, ...]) -> list[str]:
    """Allow specific local read ports, including individual from-import symbols."""
    targets: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            targets.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            keep = len(package_parts) - node.level + 1
            base = package_parts[:keep] if node.level else ()
            module = (*base, node.module) if node.module else base
            targets.update(".".join((*module, alias.name)) for alias in node.names)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "__import__"
        ):
            targets.add("__import__")
    return [
        f"API imports forbidden dependency {target!r}"
        for target in sorted(targets)
        if (
            target.startswith("quantedge.")
            and not target.startswith("quantedge.api.")
            and target not in _API_ALLOWED_ADAPTERS
        )
        or target.split(".")[0] in _API_FORBIDDEN_PACKAGES
        or target in {"quantedge", "__import__"}
    ]


def _find_violations(
    source: str,
    owner_module: str,
    package_parts: tuple[str, ...],
    rel_file: str = "",
) -> list[str]:
    """Return human-readable boundary violations for a single Python source string."""
    if owner_module == "api":
        return _api_violations(source, package_parts)
    imported = _extract_imported_modules(source, package_parts)
    forbidden_internal = set(FORBIDDEN_INTERNAL_IMPORTS.get(owner_module, set()))
    if owner_module == "ingestion" and rel_file in _INGESTION_ALLOWED_STORAGE_FILES:
        forbidden_internal.discard("storage")
    forbidden_external = FORBIDDEN_BROKER_MODULES.get(owner_module, set())

    violations: list[str] = []
    for target in sorted(imported):
        parts = target.split(".")
        if len(parts) >= 2 and parts[0] == "quantedge" and parts[1] in forbidden_internal:
            violations.append(f"{owner_module} imports forbidden internal module {target!r}")
        if parts[0] in forbidden_external:
            violations.append(f"{owner_module} imports forbidden broker package {target!r}")
    return violations


@pytest.mark.unit
def test_repository_respects_module_dependency_boundaries() -> None:
    all_violations: list[str] = []
    py_files = sorted(SRC_ROOT.rglob("*.py"))
    assert py_files, "Expected Python modules under src/quantedge"

    for path in py_files:
        rel = path.relative_to(SRC_ROOT)
        if len(rel.parts) < 2:
            continue
        owner_module = rel.parts[0]
        if owner_module.startswith("__"):
            continue
        package_parts = ("quantedge", *rel.parts[:-1])
        source = path.read_text(encoding="utf-8")
        rel_file = "/".join(rel.parts[1:])
        for violation in _find_violations(source, owner_module, package_parts, rel_file=rel_file):
            all_violations.append(f"{rel}: {violation}")

    assert not all_violations, "Architectural boundary violations:\n" + "\n".join(all_violations)


@pytest.mark.unit
def test_boundary_checker_catches_absolute_and_relative_prohibited_imports() -> None:
    strategy_abs = "from quantedge.execution import oms\nimport fyers_apiv3\n"
    assert len(_find_violations(strategy_abs, "strategies", ("quantedge", "strategies"))) == 2

    strategy_rel = "from ..execution.broker import FyersBroker\n"
    assert len(_find_violations(strategy_rel, "strategies", ("quantedge", "strategies"))) == 1

    storage_ing = "from quantedge.ingestion import FyersRestClient\n"
    assert len(_find_violations(storage_ing, "storage", ("quantedge", "storage"))) == 1

    adapter_sto = "from quantedge.storage import HistoricalWarehouse\n"
    assert (
        len(
            _find_violations(
                adapter_sto,
                "ingestion",
                ("quantedge", "ingestion"),
                rel_file="fyers_adapter.py",
            )
        )
        == 1
    )
    assert (
        len(
            _find_violations(
                adapter_sto,
                "ingestion",
                ("quantedge", "ingestion"),
                rel_file="orchestrator.py",
            )
        )
        == 0
    )

    core_bad = "import quantedge.risk\n"
    assert len(_find_violations(core_bad, "core", ("quantedge", "core"))) == 1

    research_bad = "from quantedge.execution import live\n"
    assert len(_find_violations(research_bad, "research", ("quantedge", "research"))) == 1

    backtest_bad = "from quantedge.execution import paper\n"
    assert len(_find_violations(backtest_bad, "backtesting", ("quantedge", "backtesting"))) == 1

    portfolio_bad = "from quantedge.execution import live\n"
    assert len(_find_violations(portfolio_bad, "portfolio", ("quantedge", "portfolio"))) == 1


@pytest.mark.parametrize(
    "source",
    [
        "from quantedge import execution",
        "from ..execution.broker import SubmitOrder",
        "from quantedge.backtesting.execution_sim import OhlcExecutionSimulator",
        "from quantedge.ingestion.fyers_client import HttpxTransport",
        "from quantedge.research.model_registry import ModelRegistry",
        "from quantedge.monitoring.alerts import AlertStore",
        "from quantedge.storage.warehouse import HistoricalWarehouse",
        "from quantedge.storage.catalog import WarehouseCatalog",
        "from quantedge.reference_data.repository import ReferenceDataRepository",
        "from quantedge.quality.report_store import QualityReportStore",
        "from quantedge.ingestion.job_store import SQLiteJobStore",
        "from quantedge.ingestion.ops_db import IngestionOpsDatabase",
        "from quantedge.monitoring.alerts import *",
        "import pickle",
        "from joblib import load",
        "__import__('quantedge.execution')",
    ],
)
def test_api_boundary_rejects_execution_transport_and_deserialization(source: str) -> None:
    assert _find_violations(source, "api", ("quantedge", "api"))


def test_api_boundary_allows_the_read_only_monitoring_capability() -> None:
    source = "from quantedge.monitoring.alerts import AlertStoreReader"
    assert not _find_violations(source, "api", ("quantedge", "api"))


@pytest.mark.unit
def test_api_factory_import_does_not_load_operational_adapters() -> None:
    pytest.importorskip("fastapi")
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            "import sys; import quantedge.api.app; "
            "print(*sorted(name for name in sys.modules if name.startswith('quantedge.')))",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    loaded = set(result.stdout.split())
    assert "quantedge.api.app" in loaded
    forbidden = (
        "quantedge.execution",
        "quantedge.ingestion.fyers",
        "quantedge.ingestion.http",
        "quantedge.ingestion.orchestrator",
        "quantedge.ingestion.probe",
        "quantedge.models",
        "quantedge.research",
        "quantedge.backtesting.engine",
        "quantedge.backtesting.execution_sim",
        "quantedge.backtesting.governed_replay",
        "quantedge.backtesting.warehouse",
    )
    assert not {name for name in loaded if name.startswith(forbidden)}
