"""Tests for SyncOrchestrator: pagination, incremental sync, idempotency, restart/resume, and fault tolerance."""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

import pytest

from connector.adapters.base import BaseSourceAdapter, PageResult, ValidationErrorInfo
from connector.db.repository import DatabaseRepository
from connector.models import NormalizedRecord
from connector.orchestrator.engine import SyncOrchestrator


class MockAdapter(BaseSourceAdapter):
    """Deterministic mock adapter providing controllable pages and validation behavior."""

    def __init__(self, pages: List[List[Dict[str, Any]]], fail_on_page: Optional[int] = None) -> None:
        self.pages = pages
        self.fail_on_page = fail_on_page
        self.fetch_calls: List[Dict[str, Any]] = []

    @property
    def source_name(self) -> str:
        return "github"

    @property
    def resource_name(self) -> str:
        return "issues"

    def fetch_page(
        self,
        cursor: Optional[str] = None,
        watermark: Optional[datetime] = None,
        page_size: int = 50,
    ) -> PageResult:
        page_idx = int(cursor) if (cursor and cursor.isdigit()) else 0
        self.fetch_calls.append(
            {"cursor": cursor, "watermark": watermark, "page_size": page_size, "page_idx": page_idx}
        )

        if self.fail_on_page is not None and page_idx == self.fail_on_page:
            raise RuntimeError(f"Simulated crash on page {page_idx}")

        if page_idx >= len(self.pages):
            return PageResult(records=[], next_cursor=None, has_more=False)

        records = self.pages[page_idx]
        has_more = (page_idx + 1) < len(self.pages)
        next_cursor = str(page_idx + 1) if has_more else None

        return PageResult(records=records, next_cursor=next_cursor, has_more=has_more)

    def validate_and_normalize(
        self,
        raw_items: List[Dict[str, Any]],
        store_raw: bool = False,
    ):
        valid = []
        errors = []
        for item in raw_items:
            if item.get("is_corrupt"):
                errors.append(
                    ValidationErrorInfo(
                        record_identifier=str(item.get("id")),
                        error_message="Corrupted record missing essential keys",
                        raw_item=item,
                    )
                )
                continue

            updated_dt = item["updated_at"]
            if isinstance(updated_dt, str):
                updated_dt = datetime.fromisoformat(updated_dt.replace("Z", "+00:00"))

            valid.append(
                NormalizedRecord(
                    source="github",
                    resource="issues",
                    external_id=str(item["id"]),
                    natural_key=f"mock/repo#{item['number']}",
                    payload={"title": item["title"], "comments": item.get("comments", 0)},
                    source_created_at=updated_dt,
                    source_updated_at=updated_dt,
                    raw_payload=item if store_raw else None,
                )
            )
        return valid, errors


def test_orchestrator_multi_page_pagination(repository):
    # 3 pages of records
    page1 = [
        {"id": 1, "number": 1, "title": "Issue 1", "updated_at": "2026-01-01T10:00:00Z"},
        {"id": 2, "number": 2, "title": "Issue 2", "updated_at": "2026-01-01T11:00:00Z"},
    ]
    page2 = [
        {"id": 3, "number": 3, "title": "Issue 3", "updated_at": "2026-01-01T12:00:00Z"},
        {"id": 4, "number": 4, "title": "Issue 4", "updated_at": "2026-01-01T13:00:00Z"},
    ]
    page3 = [
        {"id": 5, "number": 5, "title": "Issue 5", "updated_at": "2026-01-01T14:00:00Z"},
    ]

    adapter = MockAdapter(pages=[page1, page2, page3])
    orchestrator = SyncOrchestrator(adapter, repository, page_size=2)

    summary = orchestrator.run_sync(run_type="backfill")

    assert summary.status == "success"
    assert summary.metrics.records_fetched == 5
    assert summary.metrics.records_inserted == 5
    assert summary.metrics.records_updated == 0
    assert summary.metrics.records_skipped == 0
    assert repository.get_total_records("github", "issues") == 5

    # Check watermark was advanced to the maximum timestamp (page 3 issue 5)
    expected_wm = datetime(2026, 1, 1, 14, 0, 0, tzinfo=timezone.utc)
    assert repository.get_watermark("github", "issues") == expected_wm


def test_orchestrator_incremental_sync_and_overlap_window(repository):
    t1 = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Pre-populate watermark at t2
    repository.upsert_records_and_checkpoint([], "github", "issues", watermark=t2)

    # New records available since watermark
    t3 = datetime(2026, 1, 1, 15, 0, 0, tzinfo=timezone.utc)
    new_page = [
        {"id": 10, "number": 10, "title": "New Issue", "updated_at": t3.isoformat()}
    ]

    adapter = MockAdapter(pages=[new_page])
    # Overlap window of 60 seconds
    orchestrator = SyncOrchestrator(adapter, repository, overlap_seconds=60)

    summary = orchestrator.run_sync(run_type="incremental")
    assert summary.status == "success"
    assert summary.metrics.records_inserted == 1

    # Verify adapter was called with rewound watermark: t2 - 60s
    assert len(adapter.fetch_calls) == 1
    expected_query_wm = t2 - timedelta(seconds=60)
    assert adapter.fetch_calls[0]["watermark"] == expected_query_wm

    # Verify final stored watermark advanced to t3
    assert repository.get_watermark("github", "issues") == t3


def test_orchestrator_duplicate_prevention_idempotency(repository):
    records = [
        {"id": 101, "number": 1, "title": "First", "updated_at": "2026-01-01T10:00:00Z"},
        {"id": 102, "number": 2, "title": "Second", "updated_at": "2026-01-01T11:00:00Z"},
    ]

    adapter = MockAdapter(pages=[records])
    orchestrator = SyncOrchestrator(adapter, repository)

    # Initial Run
    summary1 = orchestrator.run_sync(run_type="backfill")
    assert summary1.metrics.records_inserted == 2
    assert summary1.metrics.records_updated == 0
    assert repository.get_total_records("github", "issues") == 2

    # Repeat Run with identical data
    summary2 = orchestrator.run_sync(run_type="backfill")
    assert summary2.metrics.records_inserted == 0
    assert summary2.metrics.records_updated == 2
    # Verify zero duplicate rows created!
    assert repository.get_total_records("github", "issues") == 2


def test_orchestrator_validation_error_skipping_and_logging(repository):
    page_with_bad_record = [
        {"id": 201, "number": 1, "title": "Good Issue", "updated_at": "2026-01-01T10:00:00Z"},
        {"id": 202, "is_corrupt": True},  # Malformed item
        {"id": 203, "number": 2, "title": "Another Good Issue", "updated_at": "2026-01-01T11:00:00Z"},
    ]

    adapter = MockAdapter(pages=[page_with_bad_record])
    orchestrator = SyncOrchestrator(adapter, repository)

    summary = orchestrator.run_sync()

    # The 2 valid records must be inserted, the 1 bad record must be skipped
    assert summary.status == "success"
    assert summary.metrics.records_fetched == 3
    assert summary.metrics.records_inserted == 2
    assert summary.metrics.records_skipped == 1
    assert summary.metrics.records_failed == 1
    assert repository.get_total_records("github", "issues") == 2

    # Verify diagnostic entry was logged into sync_errors
    assert repository.get_error_count(summary.run_id) == 1


def test_orchestrator_crash_and_restart_recovery(repository):
    page0 = [{"id": 301, "number": 1, "title": "P0 Item", "updated_at": "2026-01-01T10:00:00Z"}]
    page1 = [{"id": 302, "number": 2, "title": "P1 Item", "updated_at": "2026-01-01T11:00:00Z"}]
    page2 = [{"id": 303, "number": 3, "title": "P2 Item", "updated_at": "2026-01-01T12:00:00Z"}]

    # Adapter crashes on page 1
    crashed_adapter = MockAdapter(pages=[page0, page1, page2], fail_on_page=1)
    orchestrator_crashed = SyncOrchestrator(crashed_adapter, repository)

    with pytest.raises(RuntimeError):
        orchestrator_crashed.run_sync(run_type="backfill")

    # Verify page 0 records and watermark were safely committed before the crash!
    assert repository.get_total_records("github", "issues") == 1
    state = repository.get_sync_state("github", "issues")
    assert state["watermark"] == datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    # Cursor points to page 1
    assert state["cursor"] == "1"

    # Now recover / resume process
    healthy_adapter = MockAdapter(pages=[page0, page1, page2])
    orchestrator_resumed = SyncOrchestrator(healthy_adapter, repository)

    resume_summary = orchestrator_resumed.run_sync(run_type="incremental", resume_cursor=True)
    assert resume_summary.status == "success"

    # Verify all records now stored without duplication
    assert repository.get_total_records("github", "issues") == 3
