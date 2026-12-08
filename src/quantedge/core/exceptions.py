"""Core exception hierarchy for QuantEdge."""


class QuantEdgeError(Exception):
    """Base exception for all QuantEdge domain and platform errors."""


class ConfigurationError(QuantEdgeError):
    """Raised when application configuration cannot be loaded or validated."""


class UnsafeExecutionModeError(ConfigurationError):
    """Raised when an unauthorized or disabled execution mode is requested."""
