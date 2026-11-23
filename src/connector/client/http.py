"""Reliable synchronous HTTP client with bounded retries and rate limit handling."""

from __future__ import annotations

import logging
import time
from typing import Any, Callable, Dict, Optional

import httpx

from connector.client.retry import RateLimitInfo, RetryPolicy
from connector.exceptions import (
    PermanentError,
    RateLimitError,
    TransientError,
)

logger = logging.getLogger(__name__)


class HttpClient:
    """Wrapper around httpx.Client implementing bounded retries, rate-limiting, and error taxonomy."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        token: Optional[str] = None,
        retry_policy: Optional[RetryPolicy] = None,
        timeout: float = 30.0,
        client: Optional[httpx.Client] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.retry_policy = retry_policy or RetryPolicy()
        self.sleep_fn = sleep_fn

        default_headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": "api-data-connector/0.1.0",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if token:
            default_headers["Authorization"] = f"Bearer {token}"

        if client is not None:
            self._client = client
        else:
            self._client = httpx.Client(
                base_url=base_url or "",
                headers=default_headers,
                timeout=timeout,
            )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def get(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> httpx.Response:
        """Execute a GET request with bounded retries and rate limit handling."""
        attempt = 0
        last_exception: Optional[Exception] = None

        while attempt <= self.retry_policy.max_retries:
            try:
                response = self._client.get(url, params=params, headers=headers)
                rate_info = RetryPolicy.parse_github_rate_limits(dict(response.headers))

                # Check for rate-limiting
                is_rate_limited = (
                    response.status_code == 429
                    or (response.status_code == 403 and rate_info.remaining == 0)
                    or "rate limit exceeded" in response.text.lower()
                )

                if is_rate_limited:
                    wait_seconds = self.retry_policy.calculate_backoff(
                        attempt, retry_after=rate_info.retry_after
                    )
                    logger.warning(
                        "Rate limit encountered (status %d). Remaining: %s. Retrying in %.2fs (attempt %d/%d).",
                        response.status_code,
                        rate_info.remaining,
                        wait_seconds,
                        attempt + 1,
                        self.retry_policy.max_retries,
                    )
                    if attempt < self.retry_policy.max_retries:
                        self.sleep_fn(wait_seconds)
                        attempt += 1
                        continue
                    raise RateLimitError(
                        f"Rate limit exceeded after {attempt} retries: {response.text}",
                        retry_after=rate_info.retry_after,
                        reset_timestamp=rate_info.reset_timestamp,
                        limit=rate_info.limit,
                        remaining=rate_info.remaining,
                    )

                # Check for transient server errors (5xx)
                if self.retry_policy.is_retryable_status(response.status_code):
                    wait_seconds = self.retry_policy.calculate_backoff(
                        attempt, retry_after=rate_info.retry_after
                    )
                    logger.warning(
                        "Transient HTTP %d received. Retrying in %.2fs (attempt %d/%d).",
                        response.status_code,
                        wait_seconds,
                        attempt + 1,
                        self.retry_policy.max_retries,
                    )
                    if attempt < self.retry_policy.max_retries:
                        self.sleep_fn(wait_seconds)
                        attempt += 1
                        continue
                    raise TransientError(
                        f"Server error HTTP {response.status_code} persisted after {attempt} retries: {response.text}"
                    )

                # Check for non-retryable 4xx client errors
                if 400 <= response.status_code < 500:
                    raise PermanentError(
                        f"Client error HTTP {response.status_code}: {response.text}"
                    )

                response.raise_for_status()
                return response

            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                last_exception = exc
                wait_seconds = self.retry_policy.calculate_backoff(attempt)
                logger.warning(
                    "Network error %s. Retrying in %.2fs (attempt %d/%d).",
                    type(exc).__name__,
                    wait_seconds,
                    attempt + 1,
                    self.retry_policy.max_retries,
                )
                if attempt < self.retry_policy.max_retries:
                    self.sleep_fn(wait_seconds)
                    attempt += 1
                    continue
                raise TransientError(
                    f"Network error persisted after {attempt} retries: {exc}"
                ) from exc

        if last_exception:
            raise TransientError(f"Request failed after retries: {last_exception}")
        raise TransientError("Request failed after max retries exhausted.")
