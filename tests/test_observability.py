import io
import json

import httpx
import pytest

from connector.adapters.github import GitHubIssuesAdapter
from connector.cli import main as cli_main
from connector.client.http import HttpClient
from connector.client.retry import RetryPolicy
from connector.exceptions import AuthError, ErrorClass, TransientError
from connector.logging import setup_logging
from connector.orchestrator.engine import SyncOrchestrator
from connector.report import main as report_main


def _make_issue(issue_id: int, number: int, updated_at: str = "2026-01-10T12:00:00Z") -> dict:
    return {
        "id": issue_id,
        "number": number,
        "title": f"Issue {number}",
        "state": "open",
        "user": {"id": 1, "login": "alice"},
        "labels": [],
        "comments": 0,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": updated_at,
        "closed_at": None,
        "html_url": f"https://github.com/psf/requests/issues/{number}",
    }


def test_structured_json_logging_and_correlation_ids(repository, sample_issue_raw):
    log_stream = io.StringIO()
    setup_logging(verbose=True, stream=log_stream)

    call_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return httpx.Response(
                200,
                json=[_make_issue(1, 1)],
                headers={
                    "Link": '<https://api.github.com/repos/psf/requests/issues?page=2>; rel="next"'
                },
            )
        return httpx.Response(200, json=[sample_issue_raw])

    mock_client = httpx.Client(transport=httpx.MockTransport(handler))
    http_client = HttpClient(client=mock_client, sleep_fn=lambda _: None)
    adapter = GitHubIssuesAdapter(http_client, owner="psf", repo="requests")
    orchestrator = SyncOrchestrator(adapter, repository)

    summary = orchestrator.run_sync(run_type="backfill")

    lines = [line for line in log_stream.getvalue().strip().splitlines() if line.strip()]
    assert len(lines) >= 4

    entries = [json.loads(line) for line in lines]
    for entry in entries:
        assert "timestamp" in entry
        assert "level" in entry
        assert "message" in entry
        assert entry["run_id"] == str(summary.run_id)

    http_entries = [e for e in entries if e.get("status_code") == 200]
    assert len(http_entries) == 2
    assert http_entries[0]["page"] == 1
    assert http_entries[1]["page"] == 2
    assert http_entries[0]["correlation_id"] != http_entries[1]["correlation_id"]
    assert http_entries[0]["endpoint"] == "/repos/psf/requests/issues"
    assert isinstance(http_entries[0]["latency_ms"], float)
    assert http_entries[0]["attempt"] == 1


@pytest.mark.parametrize("status_code", [401, 403])
def test_auth_error_classification_not_retried(repository, status_code):
    log_stream = io.StringIO()
    setup_logging(stream=log_stream)

    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status_code, text="Bad credentials")

    mock_client = httpx.Client(transport=httpx.MockTransport(handler))
    http_client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=3),
        sleep_fn=lambda _: None,
    )
    adapter = GitHubIssuesAdapter(http_client, owner="psf", repo="requests")
    orchestrator = SyncOrchestrator(adapter, repository)

    with pytest.raises(AuthError) as exc_info:
        orchestrator.run_sync(run_type="backfill")

    assert exc_info.value.error_class == ErrorClass.AUTH_ERROR
    assert calls == 1

    runs = repository.get_recent_runs(limit=1)
    assert runs[0]["status"] == "failed"
    assert runs[0]["retry_count"] == 0
    assert runs[0]["error_counts_by_class"] == {"auth_error": 1}
    assert repository.get_error_breakdown() == [{"error_class": "auth_error", "error_count": 1}]


def test_network_timeout_classification_and_recovery(repository, sample_issue_raw):
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ReadTimeout("timed out", request=request)
        return httpx.Response(200, json=[sample_issue_raw])

    mock_client = httpx.Client(transport=httpx.MockTransport(handler))
    http_client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=2, jitter=False),
        sleep_fn=lambda _: None,
    )
    adapter = GitHubIssuesAdapter(http_client, owner="psf", repo="requests")
    orchestrator = SyncOrchestrator(adapter, repository)

    summary = orchestrator.run_sync(run_type="backfill")
    assert summary.status == "success"
    assert summary.metrics.retry_count == 1
    assert summary.metrics.error_counts_by_class == {"network_error": 1}

    runs = repository.get_recent_runs(limit=1)
    assert runs[0]["retry_count"] == 1
    assert runs[0]["error_counts_by_class"] == {"network_error": 1}


def test_network_error_exhaustion_raises_network_class(repository):
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection reset", request=request)

    mock_client = httpx.Client(transport=httpx.MockTransport(handler))
    http_client = HttpClient(
        client=mock_client,
        retry_policy=RetryPolicy(max_retries=1, jitter=False),
        sleep_fn=lambda _: None,
    )
    adapter = GitHubIssuesAdapter(http_client, owner="psf", repo="requests")
    orchestrator = SyncOrchestrator(adapter, repository)

    with pytest.raises(TransientError) as exc_info:
        orchestrator.run_sync(run_type="backfill")

    assert exc_info.value.error_class == ErrorClass.NETWORK_ERROR
    runs = repository.get_recent_runs(limit=1)
    assert runs[0]["retry_count"] == 1
    assert runs[0]["error_counts_by_class"] == {"network_error": 2}


def test_sync_runs_metrics_persistence_and_sql_report(
    temp_db_path, capsys, sample_issue_raw, sample_pr_raw, sample_malformed_issue
):
    from connector.db.repository import DatabaseRepository

    repo = DatabaseRepository(temp_db_path)
    repo.create_tables()

    # Run 1: healthy sync
    def ok_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[sample_issue_raw])

    orch_ok = SyncOrchestrator(
        GitHubIssuesAdapter(
            HttpClient(client=httpx.Client(transport=httpx.MockTransport(ok_handler))),
            "psf",
            "requests",
        ),
        repo,
    )
    s1 = orch_ok.run_sync(run_type="backfill")
    assert s1.metrics.records_succeeded == 1
    assert s1.metrics.throughput_rps > 0
    assert s1.metrics.avg_latency_ms >= 0
    assert s1.metrics.p95_latency_ms >= 0
    assert s1.metrics.sync_delay_sec is not None and s1.metrics.sync_delay_sec >= 0

    # Run 2: retried 429 + 503, then partial payload validation failure
    attempts = 0

    def mixed_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "1"}, text="limit")
        if attempts == 2:
            return httpx.Response(503, text="unavailable")
        return httpx.Response(200, json=[sample_pr_raw, sample_malformed_issue])

    orch_mixed = SyncOrchestrator(
        GitHubIssuesAdapter(
            HttpClient(
                client=httpx.Client(transport=httpx.MockTransport(mixed_handler)),
                retry_policy=RetryPolicy(max_retries=3, jitter=False),
                sleep_fn=lambda _: None,
            ),
            "psf",
            "requests",
        ),
        repo,
    )
    s2 = orch_mixed.run_sync(run_type="incremental")
    assert s2.status == "success"
    assert s2.metrics.records_succeeded == 1
    assert s2.metrics.records_failed == 1
    assert s2.metrics.retry_count == 2
    assert s2.metrics.error_counts_by_class == {
        "rate_limit": 1,
        "server_error": 1,
        "payload_validation": 1,
    }

    # Run 3: auth failure
    def auth_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text="Unauthorized")

    orch_auth = SyncOrchestrator(
        GitHubIssuesAdapter(
            HttpClient(client=httpx.Client(transport=httpx.MockTransport(auth_handler))),
            "psf",
            "requests",
        ),
        repo,
    )
    with pytest.raises(AuthError):
        orch_auth.run_sync(run_type="incremental")

    # Verify persisted SQL report output via python -m connector.report and CLI
    from unittest.mock import patch

    with patch.dict("os.environ", {"DATABASE_URL": temp_db_path}):
        capsys.readouterr()
        assert report_main(["--limit", "10"]) == 0
        out = capsys.readouterr().out
        assert "Recent Runs:" in out
        assert "Latency Summary" in out
        assert "Errors by Class:" in out
        assert "payload_validation" in out
        assert "auth_error" in out
        assert "====" not in out

        assert cli_main(["report", "--json", "--limit", "10"]) == 0
        json_out = json.loads(capsys.readouterr().out)
        assert len(json_out["recent_runs"]) == 3
        breakdown = {row["error_class"]: row["error_count"] for row in json_out["error_breakdown"]}
        assert breakdown["payload_validation"] == 1
        assert breakdown["auth_error"] == 1
