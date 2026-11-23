"""Tests for Pydantic schema validation and normalization."""

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from connector.models import (
    GitHubIssueRaw,
    GitHubUser,
    NormalizedRecord,
    RunSummary,
    SyncMetrics,
)


def test_github_issue_raw_validation_and_normalization(sample_issue_raw):
    raw_issue = GitHubIssueRaw.model_validate(sample_issue_raw)
    assert raw_issue.id == 1001
    assert raw_issue.number == 42
    assert raw_issue.is_pull_request is False
    assert raw_issue.user.login == "octocat"
    assert len(raw_issue.labels) == 2
    assert raw_issue.created_at.tzinfo == timezone.utc

    normalized = raw_issue.to_normalized_record("psf/requests")
    assert normalized.source == "github"
    assert normalized.resource == "issues"
    assert normalized.external_id == "1001"
    assert normalized.natural_key == "psf/requests#42"
    assert normalized.payload["title"] == "Fix connection pool leak"
    assert normalized.payload["is_pull_request"] is False
    assert normalized.payload["labels"] == ["bug", "backend"]
    assert normalized.raw_payload is None


def test_github_pr_raw_validation_and_normalization(sample_pr_raw):
    raw_pr = GitHubIssueRaw.model_validate(sample_pr_raw)
    assert raw_pr.id == 1002
    assert raw_pr.number == 43
    assert raw_pr.is_pull_request is True
    assert raw_pr.closed_at is not None

    normalized = raw_pr.to_normalized_record("psf/requests", store_raw=True, raw_dict=sample_pr_raw)
    assert normalized.payload["is_pull_request"] is True
    assert normalized.raw_payload == sample_pr_raw


def test_github_issue_missing_required_fields():
    incomplete = {
        "id": 55,
        "title": "Missing fields",
    }
    with pytest.raises(ValidationError):
        GitHubIssueRaw.model_validate(incomplete)


def test_sync_metrics_initialization():
    m = SyncMetrics(records_fetched=10, records_inserted=8, records_updated=2)
    assert m.records_fetched == 10
    assert m.records_inserted == 8
    assert m.records_updated == 2
    assert m.records_skipped == 0
    assert m.records_failed == 0


def test_run_summary_serialization():
    summary = RunSummary(
        source="github",
        resource="issues",
        run_type="incremental",
        status="success",
        started_at=datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
        ended_at=datetime(2026, 1, 1, 12, 0, 5, tzinfo=timezone.utc),
        metrics=SyncMetrics(records_fetched=50, records_inserted=50),
    )
    dumped = summary.model_dump()
    assert dumped["status"] == "success"
    assert dumped["metrics"]["records_fetched"] == 50
