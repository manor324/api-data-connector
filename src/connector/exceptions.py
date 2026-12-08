from __future__ import annotations

from enum import Enum
from typing import Optional


class ErrorClass(str, Enum):
    AUTH_ERROR = "auth_error"
    RATE_LIMIT = "rate_limit"
    SERVER_ERROR = "server_error"
    NETWORK_ERROR = "network_error"
    PAYLOAD_VALIDATION = "payload_validation"
    CLIENT_ERROR = "client_error"
    UNEXPECTED_ERROR = "unexpected_error"


class ConnectorError(Exception):
    def __init__(
        self,
        message: str = "",
        error_class: ErrorClass = ErrorClass.UNEXPECTED_ERROR,
    ) -> None:
        super().__init__(message)
        self.error_class = error_class


class ConfigurationError(ConnectorError):
    pass


class AdapterError(ConnectorError):
    pass


class TransientError(AdapterError):
    def __init__(
        self,
        message: str = "",
        error_class: ErrorClass = ErrorClass.SERVER_ERROR,
    ) -> None:
        super().__init__(message, error_class=error_class)


class PermanentError(AdapterError):
    def __init__(
        self,
        message: str = "",
        error_class: ErrorClass = ErrorClass.CLIENT_ERROR,
    ) -> None:
        super().__init__(message, error_class=error_class)


class AuthError(PermanentError):
    def __init__(self, message: str = "") -> None:
        super().__init__(message, error_class=ErrorClass.AUTH_ERROR)


class RateLimitError(TransientError):
    def __init__(
        self,
        message: str,
        retry_after: Optional[float] = None,
        reset_timestamp: Optional[float] = None,
        limit: Optional[int] = None,
        remaining: Optional[int] = None,
    ) -> None:
        super().__init__(message, error_class=ErrorClass.RATE_LIMIT)
        self.retry_after = retry_after
        self.reset_timestamp = reset_timestamp
        self.limit = limit
        self.remaining = remaining


class ValidationError(ConnectorError):
    def __init__(self, message: str = "") -> None:
        super().__init__(message, error_class=ErrorClass.PAYLOAD_VALIDATION)


class DatabaseError(ConnectorError):
    pass
