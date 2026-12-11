"""Domain exceptions for historical reference data, governance, and point-in-time integrity."""

from __future__ import annotations


class ReferenceDataError(Exception):
    """Base exception for historical reference data errors."""


class ReferenceConflictError(ReferenceDataError):
    """Raised on overlapping contradictory membership or conflicting historical revisions."""


class ReferenceCoverageError(ReferenceDataError):
    """Raised when required authoritative reference coverage is missing or incomplete."""


class ReferenceAdjustmentError(ReferenceDataError):
    """Raised on unsafe, unverified, double, or unsupported corporate-action adjustments."""


class ReferenceGovernanceError(ReferenceDataError):
    """Raised when an operation violates data-source licensing or fixture governance rules."""
