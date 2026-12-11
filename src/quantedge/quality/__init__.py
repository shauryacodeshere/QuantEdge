"""Phase 1C.4 data quality metrics, expected coverage, reconciliation & research readiness."""

from quantedge.quality.contracts import (
    QUALITY_REPORT_SCHEMA_VERSION,
    READINESS_POLICY_VERSION,
    SUPPORTED_QUALITY_REPORT_SCHEMA_VERSIONS,
    DatasetQualityMetrics,
    DatasetReconciliationReport,
    ExpectedCoverageSummary,
    ExpectedSessionExpectation,
    IngestionJobEvidenceRecord,
    InstrumentQualityMetrics,
    IntervalClassification,
    MissingCauseCategory,
    MissingIntervalDiagnostic,
    QualityReportRevisionEntry,
    ReadinessGateCheck,
    ResearchPurpose,
    ResearchReadinessAssessment,
    SessionQualityMetrics,
)
from quantedge.quality.exceptions import (
    QualityConfigurationError,
    QualityError,
    QualityReportIntegrityError,
)
from quantedge.quality.expected_coverage import (
    compute_expected_coverage,
    compute_universe_expected_coverage,
)
from quantedge.quality.readiness import (
    evaluate_all_readiness_purposes,
    evaluate_readiness_for_purpose,
)
from quantedge.quality.reconciler import reconcile_dataset_coverage
from quantedge.quality.report_store import QualityReportStore

__all__ = [
    "QUALITY_REPORT_SCHEMA_VERSION",
    "READINESS_POLICY_VERSION",
    "SUPPORTED_QUALITY_REPORT_SCHEMA_VERSIONS",
    "DatasetQualityMetrics",
    "DatasetReconciliationReport",
    "ExpectedCoverageSummary",
    "ExpectedSessionExpectation",
    "IngestionJobEvidenceRecord",
    "InstrumentQualityMetrics",
    "IntervalClassification",
    "MissingCauseCategory",
    "MissingIntervalDiagnostic",
    "QualityConfigurationError",
    "QualityError",
    "QualityReportIntegrityError",
    "QualityReportRevisionEntry",
    "QualityReportStore",
    "ReadinessGateCheck",
    "ResearchPurpose",
    "ResearchReadinessAssessment",
    "SessionQualityMetrics",
    "compute_expected_coverage",
    "compute_universe_expected_coverage",
    "evaluate_all_readiness_purposes",
    "evaluate_readiness_for_purpose",
    "reconcile_dataset_coverage",
]
