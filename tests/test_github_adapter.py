"""Tests for GitHub Issues adapter."""

from datetime import datetime, timezone

import httpx
import pytest

from connector.adapters.github import GitHubIssuesAdapter
from connector.client.http import HttpClient


def test_parse_next_link_rfc5988():
    header = (
        '<https://api.github.com/repositories/1/issues?page=2>; rel="next", '
        '<https://api.github.com/repositories/1/issues?page=5>; rel="last"'
    )
    next_url = GitHubIssuesAdapter.parse_next_link(header)
    assert next_url == "https://api.github.com/repositories/1/issues?page=2"

    assert GitHubIssuesAdapter.parse_next_link(None) is None
    assert GitHubIssuesAdapter.parse_next_link('<https://api.github.com/...>; rel="prev"') is None


def test_adapter_fetch_page_with_watermark_and_cursor(sample_issue_raw):
    captured_requests = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append(request)
        headers = {
            "Link": '<https://api.github.com/repos/psf/requests/issues?page=2>; rel="next"',
            "X-RateLimit-Remaining": "59",
        }
        return httpx.Response(200, json=[sample_issue_raw], headers=headers)

    mock_client = httpx.Client(transport=httpx.MockTransport(mock_handler))
    http_client = HttpClient(client=mock_client)
    adapter = GitHubIssuesAdapter(http_client, owner="psf", repo="requests")

    watermark = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    result = adapter.fetch_page(cursor="1", watermark=watermark, page_size=10)

    assert len(result.records) == 1
    assert result.has_more is True
    assert result.next_cursor == "https://api.github.com/repos/psf/requests/issues?page=2"
    assert result.rate_limit_info.remaining == 59

    # Verify query params passed to GitHub
    assert len(captured_requests) == 1
    url_str = str(captured_requests[0].url)
    assert "state=all" in url_str
    assert "sort=updated" in url_str
    assert "direction=asc" in url_str
    assert "since=2026-01-01T00%3A00%3A00Z" in url_str
    assert "per_page=10" in url_str


def test_adapter_validate_and_normalize_mixed_and_malformed(
    sample_issue_raw, sample_pr_raw, sample_malformed_issue
):
    mock_client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200)))
    http_client = HttpClient(client=mock_client)
    adapter = GitHubIssuesAdapter(http_client, owner="psf", repo="requests")

    raw_items = [sample_issue_raw, sample_malformed_issue, sample_pr_raw]
    valid_records, validation_errors = adapter.validate_and_normalize(raw_items, store_raw=True)

    assert len(valid_records) == 2
    assert len(validation_errors) == 1

    # Verify first valid record (issue)
    assert valid_records[0].external_id == "1001"
    assert valid_records[0].payload["is_pull_request"] is False

    # Verify second valid record (PR)
    assert valid_records[1].external_id == "1002"
    assert valid_records[1].payload["is_pull_request"] is True

    # Verify malformed record diagnostic
    assert validation_errors[0].record_identifier == "1003"
    assert "validation" in validation_errors[0].error_message.lower()
