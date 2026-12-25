"""Domain exceptions for data quality metrics, coverage reconciliation, and report integrity."""

from __future__ import annotations


class QualityError(Exception):
    """Base error for Phase 1C.4 data quality, reconciliation, and readiness."""


class QualityConfigurationError(QualityError):
    """Raised on invalid reconciliation scope or unsupported schema versions."""


class QualityReportIntegrityError(QualityError):
    """Raised when a persisted quality report fails SHA-256 or path integrity checks."""


class QualityReportNotFoundError(QualityReportIntegrityError):
    """The requested quality revision has no index entry."""
