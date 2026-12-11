"""Domain exceptions for QuantEdge deterministic backtesting and historical replay."""

from __future__ import annotations

from quantedge.core import QuantEdgeError


class BacktestError(QuantEdgeError):
    """Base exception for backtesting configuration, replay, and determinism failures."""


class BacktestConfigError(BacktestError):
    """Raised when backtest configuration or strategy validation fails."""


class BacktestDataError(BacktestError):
    """Raised when snapshot integrity, sealing, or schema prerequisites fail."""


class BacktestLookaheadError(BacktestError):
    """Raised when a temporal causality, availability, or clock monotonicity check fails."""


class BacktestGovernanceError(BacktestError):
    """Raised when synthetic/unverified data is used in an authoritative backtest."""
