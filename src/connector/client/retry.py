"""Retry policy and rate-limit handling with exponential backoff and jitter."""

from __future__ import annotations

import email.utils
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional


@dataclass
class RateLimitInfo:
    """Rate limit metadata parsed from response headers."""

    limit: Optional[int] = None
    remaining: Optional[int] = None
    reset_timestamp: Optional[float] = None
    retry_after: Optional[float] = None


@dataclass
class RetryPolicy:
    """Bounded exponential backoff policy with full jitter."""

    max_retries: int = 4
    backoff_factor: float = 1.5
    max_backoff_seconds: float = 60.0
    jitter: bool = True

    def calculate_backoff(
        self, attempt: int, retry_after: Optional[float] = None
    ) -> float:
        """Calculate wait time in seconds for a given attempt.

        Attempt starts at 0 for the first retry.
        If retry_after is provided, honors it bounded by max_backoff_seconds.
        Otherwise applies full jitter exponential backoff:
            sleep = uniform(0, min(max_backoff, factor * (2 ** attempt)))
        """
        if retry_after is not None and retry_after > 0:
            return min(retry_after, self.max_backoff_seconds)

        ceiling = min(self.max_backoff_seconds, self.backoff_factor * (2**attempt))
        if self.jitter:
            return random.uniform(0.1, ceiling)
        return ceiling

    @staticmethod
    def parse_retry_after(header_val: Optional[str]) -> Optional[float]:
        """Parse Retry-After header which can be either seconds or an HTTP-date."""
        if not header_val:
            return None
        header_val = header_val.strip()
        # Case 1: integer seconds
        if header_val.isdigit():
            return float(header_val)

        # Case 2: RFC 7231 HTTP date
        try:
            parsed_date = email.utils.parsedate_to_datetime(header_val)
            now = datetime.now(timezone.utc)
            diff = (parsed_date - now).total_seconds()
            return max(0.0, diff)
        except Exception:
            return None

    @staticmethod
    def parse_github_rate_limits(headers: dict[str, str]) -> RateLimitInfo:
        """Parse standard GitHub x-ratelimit-* headers."""
        headers_lower = {k.lower(): v for k, v in headers.items()}
        limit = None
        remaining = None
        reset_ts = None
        retry_after = RetryPolicy.parse_retry_after(headers_lower.get("retry-after"))

        if "x-ratelimit-limit" in headers_lower:
            try:
                limit = int(headers_lower["x-ratelimit-limit"])
            except ValueError:
                pass

        if "x-ratelimit-remaining" in headers_lower:
            try:
                remaining = int(headers_lower["x-ratelimit-remaining"])
            except ValueError:
                pass

        if "x-ratelimit-reset" in headers_lower:
            try:
                reset_ts = float(headers_lower["x-ratelimit-reset"])
                if remaining == 0 and retry_after is None:
                    # Calculate wait time from reset timestamp
                    now_ts = time.time()
                    if reset_ts > now_ts:
                        retry_after = reset_ts - now_ts
            except ValueError:
                pass

        return RateLimitInfo(
            limit=limit,
            remaining=remaining,
            reset_timestamp=reset_ts,
            retry_after=retry_after,
        )

    @staticmethod
    def is_retryable_status(status_code: int) -> bool:
        """Determine whether an HTTP status code warrants retry."""
        return status_code in (429, 500, 502, 503, 504)
