"""Lightweight AST-based architectural import boundary enforcement tests."""

from __future__ import annotations

import ast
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


def _find_violations(
    source: str,
    owner_module: str,
    package_parts: tuple[str, ...],
    rel_file: str = "",
) -> list[str]:
    """Return human-readable boundary violations for a single Python source string."""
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
