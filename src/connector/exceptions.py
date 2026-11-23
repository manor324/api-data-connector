"""Custom exceptions for the API Data Connector Platform."""

from typing import Optional


class ConnectorError(Exception):
    """Base exception for all connector errors."""


class ConfigurationError(ConnectorError):
    """Raised when application configuration is missing or invalid."""


class AdapterError(ConnectorError):
    """Base exception for external API adapter failures."""


class TransientError(AdapterError):
    """Errors that may succeed upon retry (5xx, network timeouts)."""


class PermanentError(AdapterError):
    """Errors that will not succeed upon retry (401, 403 non-rate-limit, 404)."""


class RateLimitError(TransientError):
    """Raised when an external API rate limit is exceeded (HTTP 429 or 403)."""

    def __init__(
        self,
        message: str,
        retry_after: Optional[float] = None,
        reset_timestamp: Optional[float] = None,
        limit: Optional[int] = None,
        remaining: Optional[int] = None,
    ) -> None:
        super().__init__(message)
        self.retry_after = retry_after
        self.reset_timestamp = reset_timestamp
        self.limit = limit
        self.remaining = remaining


class ValidationError(ConnectorError):
    """Raised when record validation fails."""


class DatabaseError(ConnectorError):
    """Raised when database operations encounter an unrecoverable failure."""
