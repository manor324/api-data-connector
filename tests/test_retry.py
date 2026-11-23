"""Tests for retry policy, rate limiting, and HTTP client behavior."""

import email.utils
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from connector.client.http import HttpClient
from connector.client.retry import RateLimitInfo, RetryPolicy
from connector.exceptions import (
    PermanentError,
    RateLimitError,
    TransientError,
)


def test_retry_policy_exponential_backoff_bounds():
    policy = RetryPolicy(max_retries=3, backoff_factor=2.0, max_backoff_seconds=10.0, jitter=False)
    # attempt 0: factor * (2^0) = 2.0
    assert policy.calculate_backoff(0) == 2.0
    # attempt 1: factor * (2^1) = 4.0
    assert policy.calculate_backoff(1) == 4.0
    # attempt 2: factor * (2^2) = 8.0
    assert policy.calculate_backoff(2) == 8.0
    # attempt 3: 16.0 capped at max_backoff_seconds (10.0)
    assert policy.calculate_backoff(3) == 10.0


def test_retry_policy_with_jitter_within_range():
    policy = RetryPolicy(max_retries=3, backoff_factor=2.0, max_backoff_seconds=10.0, jitter=True)
    for attempt in range(4):
        sleep_val = policy.calculate_backoff(attempt)
        assert 0.1 <= sleep_val <= 10.0


def test_retry_policy_honors_retry_after():
    policy = RetryPolicy(max_retries=3, max_backoff_seconds=30.0)
    assert policy.calculate_backoff(0, retry_after=5.0) == 5.0
    # Capped at max_backoff_seconds
    assert policy.calculate_backoff(0, retry_after=120.0) == 30.0


def test_parse_retry_after_integer_and_http_date():
    # Integer format
    assert RetryPolicy.parse_retry_after("15") == 15.0

    # RFC 7231 HTTP date format
    future_date = datetime.now(timezone.utc) + timedelta(seconds=20)
    date_str = email.utils.format_datetime(future_date)
    parsed = RetryPolicy.parse_retry_after(date_str)
    assert parsed is not None
    assert 18.0 <= parsed <= 22.0

    # Invalid header
    assert RetryPolicy.parse_retry_after("invalid-value") is None
    assert RetryPolicy.parse_retry_after(None) is None


def test_parse_github_rate_limits():
    headers = {
        "X-RateLimit-Limit": "60",
        "X-RateLimit-Remaining": "0",
        "X-RateLimit-Reset": "1735689600",
        "Retry-After": "10",
    }
    info = RetryPolicy.parse_github_rate_limits(headers)
    assert info.limit == 60
    assert info.remaining == 0
    assert info.reset_timestamp == 1735689600.0
    assert info.retry_after == 10.0


def test_http_client_success_no_retries():
    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"id": 1, "title": "Test"}])

    transport = httpx.MockTransport(mock_handler)
    mock_client = httpx.Client(transport=transport)

    slept_times = []
    client = HttpClient(
        client=mock_client,
        sleep_fn=slept_times.append,
    )

    response = client.get("https://api.github.com/test")
    assert response.status_code == 200
    assert response.json() == [{"id": 1, "title": "Test"}]
    assert len(slept_times) == 0


def test_http_client_transient_503_retry_success():
    calls = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(200, json={"status": "ok"})

    transport = httpx.MockTransport(mock_handler)
    mock_client = httpx.Client(transport=transport)

    slept_times = []
    client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=2, jitter=False),
        sleep_fn=slept_times.append,
    )

    response = client.get("https://api.github.com/test")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert calls == 2
    assert len(slept_times) == 1


def test_http_client_retry_exhaustion_raises_transient_error():
    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="Internal Server Error")

    transport = httpx.MockTransport(mock_handler)
    mock_client = httpx.Client(transport=transport)

    slept_times = []
    client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=2, jitter=False),
        sleep_fn=slept_times.append,
    )

    with pytest.raises(TransientError) as exc_info:
        client.get("https://api.github.com/test")

    assert "Server error HTTP 500 persisted" in str(exc_info.value)
    assert len(slept_times) == 2


def test_http_client_rate_limit_429_honors_retry_after_and_succeeds():
    calls = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "3", "X-RateLimit-Remaining": "0"},
                text="Too Many Requests",
            )
        return httpx.Response(200, json={"result": "success"})

    transport = httpx.MockTransport(mock_handler)
    mock_client = httpx.Client(transport=transport)

    slept_times = []
    client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=2),
        sleep_fn=slept_times.append,
    )

    response = client.get("https://api.github.com/test")
    assert response.status_code == 200
    assert len(slept_times) == 1
    assert slept_times[0] == 3.0


def test_http_client_rate_limit_exhaustion_raises_rate_limit_error():
    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            headers={"Retry-After": "5", "X-RateLimit-Remaining": "0"},
            text="Too Many Requests",
        )

    transport = httpx.MockTransport(mock_handler)
    mock_client = httpx.Client(transport=transport)

    slept_times = []
    client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=1),
        sleep_fn=slept_times.append,
    )

    with pytest.raises(RateLimitError) as exc_info:
        client.get("https://api.github.com/test")

    assert exc_info.value.retry_after == 5.0
    assert len(slept_times) == 1


def test_http_client_permanent_404_not_retried():
    calls = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(404, text="Not Found")

    transport = httpx.MockTransport(mock_handler)
    mock_client = httpx.Client(transport=transport)

    slept_times = []
    client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=3),
        sleep_fn=slept_times.append,
    )

    with pytest.raises(PermanentError) as exc_info:
        client.get("https://api.github.com/test")

    assert "Client error HTTP 404" in str(exc_info.value)
    assert calls == 1
    assert len(slept_times) == 0
