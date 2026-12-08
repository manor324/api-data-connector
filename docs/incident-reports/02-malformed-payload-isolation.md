# RCA 02: Malformed Record Mid-Batch Isolation

**Classification:** Controlled Test Scenario (Simulated Failure)

## Summary

During a simulated page ingestion run using `httpx.MockTransport`, an upstream page returned one valid issue (`id: 1001`) alongside one malformed item (`id: 1003`) missing the required `number` field and containing invalid ISO timestamps (`"invalid-date"`). Rather than aborting the entire page batch or failing the sync run, Pydantic v2 validation isolated the malformed item, logged it with `error_class: "payload_validation"`, persisted a diagnostic row to `sync_errors` linked to `run_id`, and committed the valid record cleanly.

## Trigger and Reproduction

Simulated via offline `sample_malformed_issue` fixture in `tests/conftest.py`.

- Adapter unit test: `pytest tests/test_github_adapter.py::test_adapter_validate_and_normalize_mixed_and_malformed`
- Orchestrator isolation test: `pytest tests/test_orchestrator.py::test_orchestrator_validation_error_skipping_and_logging`
- End-to-end metrics + report test: `pytest tests/test_observability.py::test_sync_runs_metrics_persistence_and_sql_report`

## Sample Structured JSON Log Excerpt

Captured from the simulated mixed-batch `MockTransport` run:

```json
{"timestamp": "2026-12-08T17:45:36.947398Z", "level": "INFO", "logger": "connector.orchestrator.engine", "run_id": "9d03b51d-bde9-4088-bccf-4bb95352bc74", "page": 1, "message": "Fetching page 1 for github/issues"}
{"timestamp": "2026-12-08T17:45:36.947840Z", "level": "INFO", "logger": "connector.client.http", "run_id": "9d03b51d-bde9-4088-bccf-4bb95352bc74", "correlation_id": "93cd2c9ed97f", "endpoint": "/repos/psf/requests/issues", "page": 1, "status_code": 200, "attempt": 1, "latency_ms": 0.304, "message": "HTTP GET succeeded"}
{"timestamp": "2026-12-08T17:45:36.947971Z", "level": "WARNING", "logger": "connector.adapters.github", "run_id": "9d03b51d-bde9-4088-bccf-4bb95352bc74", "page": 1, "error_class": "payload_validation", "message": "Skipping malformed record ID 1003 in psf/requests: 3 validation errors for GitHubIssueRaw..."}
{"timestamp": "2026-12-08T17:45:36.950581Z", "level": "INFO", "logger": "connector.orchestrator.engine", "run_id": "9d03b51d-bde9-4088-bccf-4bb95352bc74", "message": "Sync completed: fetched=2 succeeded=1 failed=1 retries=0 avg_ms=0.30 p95_ms=0.30 rps=255.55"}
```

## Impact Without Isolation

If page-level validation raises an unhandled `pydantic.ValidationError` across the entire response array:
1. All valid records on the same page are rolled back and dropped.
2. The page watermark never advances, causing every subsequent incremental run to refetch the same poison-pill record and stall the pipeline indefinitely.

## Mitigation and Code Changes

1. `GitHubIssuesAdapter.validate_and_normalize` (`src/connector/adapters/github.py`) validates each record individually against `GitHubIssueRaw`, catching `ValidationError` per item and returning `(valid_records, validation_errors)` instead of failing the page.
2. `SyncOrchestrator.run_sync` (`src/connector/orchestrator/engine.py`) records each rejected item in `sync_errors` with `run_id`, `record_identifier`, `stage="validate"`, and `error_class="payload_validation"`, and increments `records_skipped` and `records_failed`.
3. Valid records from the same page proceed to `upsert_records_and_checkpoint`, advancing `sync_state.watermark` using the valid records so the pipeline does not get stuck on a single bad payload.

## Verification

- `tests/test_github_adapter.py::test_adapter_validate_and_normalize_mixed_and_malformed` confirms 2 valid items and 1 `ValidationErrorInfo` diagnostic are returned for `[sample_issue_raw, sample_malformed_issue, sample_pr_raw]`.
- `tests/test_orchestrator.py::test_orchestrator_validation_error_skipping_and_logging` confirms 2 valid rows are written to `source_records` and 1 error row is linked to `run_id` in `sync_errors`.
- `tests/test_observability.py::test_sync_runs_metrics_persistence_and_sql_report` confirms `payload_validation` appears in the SQL `Errors by Class:` breakdown.
