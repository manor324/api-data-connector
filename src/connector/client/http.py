from __future__ import annotations

import logging
import time
from typing import Any, Callable, Dict, Optional
from urllib.parse import urlparse
from uuid import uuid4

import httpx

from connector.client.retry import RetryPolicy
from connector.exceptions import (
    AuthError,
    ErrorClass,
    PermanentError,
    RateLimitError,
    TransientError,
)
from connector.logging import correlation_id_var, telemetry_var

logger = logging.getLogger(__name__)


def _endpoint_label(url: str) -> str:
    parsed = urlparse(url)
    return parsed.path or url


class HttpClient:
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
        correlation_id: Optional[str] = None,
    ) -> httpx.Response:
        corr_id = correlation_id or uuid4().hex[:12]
        token = correlation_id_var.set(corr_id)
        endpoint = _endpoint_label(url)
        telemetry = telemetry_var.get()

        attempt = 0
        last_exception: Optional[Exception] = None

        try:
            while attempt <= self.retry_policy.max_retries:
                req_start = time.perf_counter()
                try:
                    response = self._client.get(url, params=params, headers=headers)
                    latency_ms = round((time.perf_counter() - req_start) * 1000.0, 3)
                    if telemetry is not None:
                        telemetry.record_attempt(latency_ms)

                    rate_info = RetryPolicy.parse_github_rate_limits(dict(response.headers))
                    is_rate_limited = (
                        response.status_code == 429
                        or (response.status_code == 403 and rate_info.remaining == 0)
                        or "rate limit exceeded" in response.text.lower()
                    )

                    if is_rate_limited:
                        err_cls = ErrorClass.RATE_LIMIT.value
                        if telemetry is not None:
                            telemetry.record_error(err_cls)
                        wait_seconds = self.retry_policy.calculate_backoff(
                            attempt, retry_after=rate_info.retry_after
                        )
                        logger.warning(
                            "Rate limit encountered, retrying in %.2fs",
                            wait_seconds,
                            extra={
                                "endpoint": endpoint,
                                "status_code": response.status_code,
                                "attempt": attempt + 1,
                                "latency_ms": latency_ms,
                                "error_class": err_cls,
                            },
                        )
                        if attempt < self.retry_policy.max_retries:
                            if telemetry is not None:
                                telemetry.record_retry()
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

                    if response.status_code in (401, 403):
                        err_cls = ErrorClass.AUTH_ERROR.value
                        if telemetry is not None:
                            telemetry.record_error(err_cls)
                        logger.error(
                            "Authentication/authorization failed",
                            extra={
                                "endpoint": endpoint,
                                "status_code": response.status_code,
                                "attempt": attempt + 1,
                                "latency_ms": latency_ms,
                                "error_class": err_cls,
                            },
                        )
                        raise AuthError(
                            f"Client error HTTP {response.status_code}: {response.text}"
                        )

                    if self.retry_policy.is_retryable_status(response.status_code):
                        err_cls = ErrorClass.SERVER_ERROR.value
                        if telemetry is not None:
                            telemetry.record_error(err_cls)
                        wait_seconds = self.retry_policy.calculate_backoff(
                            attempt, retry_after=rate_info.retry_after
                        )
                        logger.warning(
                            "Transient HTTP error, retrying in %.2fs",
                            wait_seconds,
                            extra={
                                "endpoint": endpoint,
                                "status_code": response.status_code,
                                "attempt": attempt + 1,
                                "latency_ms": latency_ms,
                                "error_class": err_cls,
                            },
                        )
                        if attempt < self.retry_policy.max_retries:
                            if telemetry is not None:
                                telemetry.record_retry()
                            self.sleep_fn(wait_seconds)
                            attempt += 1
                            continue
                        raise TransientError(
                            f"Server error HTTP {response.status_code} persisted after {attempt} retries: {response.text}",
                            error_class=ErrorClass.SERVER_ERROR,
                        )

                    if 400 <= response.status_code < 500:
                        err_cls = ErrorClass.CLIENT_ERROR.value
                        if telemetry is not None:
                            telemetry.record_error(err_cls)
                        logger.error(
                            "Permanent HTTP client error",
                            extra={
                                "endpoint": endpoint,
                                "status_code": response.status_code,
                                "attempt": attempt + 1,
                                "latency_ms": latency_ms,
                                "error_class": err_cls,
                            },
                        )
                        raise PermanentError(
                            f"Client error HTTP {response.status_code}: {response.text}",
                            error_class=ErrorClass.CLIENT_ERROR,
                        )

                    response.raise_for_status()
                    logger.info(
                        "HTTP GET succeeded",
                        extra={
                            "endpoint": endpoint,
                            "status_code": response.status_code,
                            "attempt": attempt + 1,
                            "latency_ms": latency_ms,
                        },
                    )
                    return response

                except (httpx.TimeoutException, httpx.NetworkError) as exc:
                    latency_ms = round((time.perf_counter() - req_start) * 1000.0, 3)
                    err_cls = ErrorClass.NETWORK_ERROR.value
                    if telemetry is not None:
                        telemetry.record_attempt(latency_ms)
                        telemetry.record_error(err_cls)
                    last_exception = exc
                    wait_seconds = self.retry_policy.calculate_backoff(attempt)
                    logger.warning(
                        "Network error (%s), retrying in %.2fs",
                        type(exc).__name__,
                        wait_seconds,
                        extra={
                            "endpoint": endpoint,
                            "attempt": attempt + 1,
                            "latency_ms": latency_ms,
                            "error_class": err_cls,
                        },
                    )
                    if attempt < self.retry_policy.max_retries:
                        if telemetry is not None:
                            telemetry.record_retry()
                        self.sleep_fn(wait_seconds)
                        attempt += 1
                        continue
                    raise TransientError(
                        f"Network error persisted after {attempt} retries: {exc}",
                        error_class=ErrorClass.NETWORK_ERROR,
                    ) from exc

            if last_exception:
                raise TransientError(
                    f"Request failed after retries: {last_exception}",
                    error_class=ErrorClass.NETWORK_ERROR,
                )
            raise TransientError("Request failed after max retries exhausted.")
        finally:
            correlation_id_var.reset(token)
