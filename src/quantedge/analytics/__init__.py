"""Read-only evaluation of persisted research runs."""

from quantedge.analytics.contracts import AnalyticsConfig, BenchmarkInput, PerformanceReport
from quantedge.analytics.engine import evaluate
from quantedge.analytics.metrics import observation_returns
from quantedge.analytics.report_store import ReportStore

__all__ = [
    "AnalyticsConfig",
    "BenchmarkInput",
    "PerformanceReport",
    "ReportStore",
    "evaluate",
    "observation_returns",
]
