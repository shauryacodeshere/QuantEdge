"""Domain exceptions for historical data warehouse storage, catalog, and query layers."""

from __future__ import annotations

from quantedge.core.exceptions import QuantEdgeError


class StorageError(QuantEdgeError):
    """Base exception for QuantEdge warehouse storage failures."""


class WarehouseConfigError(StorageError):
    """Raised when warehouse paths, schema versions, or parameters are invalid."""


class WarehousePathError(StorageError):
    """Raised when path resolution fails safe-token or root-containment checks."""


class CatalogError(StorageError):
    """Raised on SQLite catalog initialization, schema mismatch, or transaction failure."""


class WarehouseConflictError(StorageError):
    """Raised when a write conflicts with committed logical candles or dataset invariants."""


class WarehouseCorruptionError(StorageError):
    """Raised when checksum, schema, or file-manifest integrity verification fails."""


class WarehouseQueryError(StorageError):
    """Raised when an analytical query is ambiguous, unsafe, or invalid."""


class WarehouseQueryLimitError(WarehouseQueryError):
    """An inspection request exceeds the bounded query profile."""
