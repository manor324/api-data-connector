from typing import Optional


class ConnectorError(Exception):
    pass


class ConfigurationError(ConnectorError):
    pass


class AdapterError(ConnectorError):
    pass


class TransientError(AdapterError):
    pass


class PermanentError(AdapterError):
    pass


class RateLimitError(TransientError):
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
    pass


class DatabaseError(ConnectorError):
    pass
