# RCA 01: Upstream API Rate Limiting (HTTP 429 Burst)

**Classification:** Controlled Test Scenario (Simulated Failure)

## Summary

During a simulated multi-page ingestion run using `httpx.MockTransport`, an upstream endpoint returned HTTP `429 Too Many Requests` with `Retry-After: 2` and `X-RateLimit-Remaining: 0`. Without rate-limit detection and `Retry-After` adherence, the fetch loop aborts the run and leaves partial pages unsynced. With `RetryPolicy` and `HttpClient` retry handling enabled, the connector classified the response as `rate_limit`, waited the requested interval, recovered on attempt 2, and persisted the run metrics to `sync_runs`.

## Trigger and Reproduction

Simulated via offline `httpx.MockTransport` fixture returning HTTP `429` before succeeding with HTTP `200`.

- Pytest test: `pytest tests/test_retry.py::test_http_client_rate_limit_429_honors_retry_after_and_succeeds`
- End-to-end orchestrator + report test: `pytest tests/test_observability.py::test_sync_runs_metrics_persistence_and_sql_report`

## Sample Structured JSON Log Excerpt

Captured from the simulated `MockTransport` run (`sleep_fn` stubbed to record sleep intervals without blocking):

```json
{"timestamp": "2026-12-08T17:45:36.940074Z", "level": "INFO", "logger": "connector.orchestrator.engine", "run_id": "446a8eda-ce4b-4579-8b59-916e20af2d1c", "page": 1, "message": "Fetching page 1 for github/issues"}
{"timestamp": "2026-12-08T17:45:36.940789Z", "level": "WARNING", "logger": "connector.client.http", "run_id": "446a8eda-ce4b-4579-8b59-916e20af2d1c", "correlation_id": "c694c35e5168", "endpoint": "/repos/psf/requests/issues", "page": 1, "status_code": 429, "attempt": 1, "latency_ms": 0.545, "error_class": "rate_limit", "message": "Rate limit encountered, retrying in 2.00s"}
{"timestamp": "2026-12-08T17:45:36.941174Z", "level": "INFO", "logger": "connector.client.http", "run_id": "446a8eda-ce4b-4579-8b59-916e20af2d1c", "correlation_id": "c694c35e5168", "endpoint": "/repos/psf/requests/issues", "page": 1, "status_code": 200, "attempt": 2, "latency_ms": 0.235, "message": "HTTP GET succeeded"}
{"timestamp": "2026-12-08T17:45:36.945901Z", "level": "INFO", "logger": "connector.orchestrator.engine", "run_id": "446a8eda-ce4b-4579-8b59-916e20af2d1c", "message": "Sync completed: fetched=1 succeeded=1 failed=0 retries=1 avg_ms=0.39 p95_ms=0.55 rps=165.24"}
```

Notice that both attempts share `correlation_id: "c694c35e5168"` and `run_id: "446a8eda-ce4b-4579-8b59-916e20af2d1c"`, tying the retry back to the exact page fetch.

## Root Cause

1. Naive HTTP clients call `response.raise_for_status()` immediately, turning recoverable HTTP `429` (and GitHub `403` with `X-RateLimit-Remaining: 0`) responses into fatal job failures.
2. Immediate fixed-interval retries without parsing `Retry-After` or `X-RateLimit-Reset` continue hitting an exhausted quota window and trigger retry storms.

## Mitigation and Code Changes

1. `RetryPolicy.parse_github_rate_limits` (`src/connector/client/retry.py`) parses `Retry-After` (both integer seconds and RFC 7231 HTTP dates) and falls back to `X-RateLimit-Reset` when `X-RateLimit-Remaining == 0`.
2. `RetryPolicy.calculate_backoff` honors `retry_after` capped by `max_backoff_seconds`, or falls back to bounded full-jitter exponential backoff (`uniform(0.1, min(max_backoff, factor * 2^attempt))`).
3. `HttpClient.get` (`src/connector/client/http.py`) classifies `429` / rate-limited `403` as `ErrorClass.RATE_LIMIT`, logs the attempt with `correlation_id`, increments `RunTelemetry.retry_count`, and raises `RateLimitError` only after `max_retries` is exhausted.

## Verification

- `tests/test_retry.py::test_http_client_rate_limit_429_honors_retry_after_and_succeeds` verifies exact 3.0s `Retry-After` sleep and recovery on attempt 2.
- `tests/test_retry.py::test_http_client_rate_limit_exhaustion_raises_rate_limit_error` verifies bounded failure when quota remains exhausted past `max_retries`.
- `tests/test_observability.py::test_sync_runs_metrics_persistence_and_sql_report` verifies `retry_count` and `error_counts_by_class["rate_limit"]` are persisted to `sync_runs`.
