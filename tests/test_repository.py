"""Tests for database persistence, upsert mechanics, idempotency, and run tracking."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest

from connector.models import NormalizedRecord, RunSummary, SyncMetrics


def make_record(ext_id: str, title: str, updated_at: datetime) -> NormalizedRecord:
    return NormalizedRecord(
        source="github",
        resource="issues",
        external_id=ext_id,
        natural_key=f"psf/requests#{ext_id}",
        payload={"title": title, "comments_count": 0},
        source_created_at=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        source_updated_at=updated_at,
    )


def test_upsert_first_insert_and_idempotent_duplicate_prevention(repository):
    t1 = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 1, 1, 11, 0, 0, tzinfo=timezone.utc)
    batch = [
        make_record("101", "Issue One", t1),
        make_record("102", "Issue Two", t2),
    ]

    # First run: both should be inserted
    inserted, updated = repository.upsert_records_and_checkpoint(
        batch,
        source="github",
        resource="issues",
        watermark=t2,
    )
    assert inserted == 2
    assert updated == 0
    assert repository.get_total_records("github", "issues") == 2

    # Verify watermark was committed
    assert repository.get_watermark("github", "issues") == t2

    # Second run: identical batch re-ingested
    # Idempotency requirement: must NOT duplicate records!
    ins2, upd2 = repository.upsert_records_and_checkpoint(
        batch,
        source="github",
        resource="issues",
        watermark=t2,
    )
    assert ins2 == 0
    assert upd2 == 2
    # Total count in database must strictly remain 2!
    assert repository.get_total_records("github", "issues") == 2


def test_upsert_mutated_record_updates_in_place(repository):
    t1 = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    initial_batch = [make_record("201", "Original Title", t1)]

    repository.upsert_records_and_checkpoint(
        initial_batch,
        source="github",
        resource="issues",
        watermark=t1,
    )
    assert repository.get_total_records("github", "issues") == 1

    # Mutated version: same external_id, newer updated_at, updated title
    t2 = datetime(2026, 1, 2, 14, 0, 0, tzinfo=timezone.utc)
    updated_batch = [make_record("201", "Mutated Title (Closed)", t2)]

    ins, upd = repository.upsert_records_and_checkpoint(
        updated_batch,
        source="github",
        resource="issues",
        watermark=t2,
    )
    assert ins == 0
    assert upd == 1
    assert repository.get_total_records("github", "issues") == 1

    # Query row to verify in-place update
    state = repository.get_sync_state("github", "issues")
    assert state["watermark"] == t2


def test_watermark_reset(repository):
    t = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    repository.upsert_records_and_checkpoint(
        [],
        source="github",
        resource="issues",
        watermark=t,
    )
    assert repository.get_watermark("github", "issues") is not None

    repository.reset_watermark("github", "issues")
    assert repository.get_watermark("github", "issues") is None


def test_run_audit_lifecycle_and_error_logging(repository):
    run_id = uuid4()
    started = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    summary = RunSummary(
        run_id=run_id,
        source="github",
        resource="issues",
        run_type="incremental",
        status="running",
        started_at=started,
    )

    repository.record_run_start(summary)
    runs = repository.get_recent_runs(limit=1)
    assert len(runs) == 1
    assert runs[0]["run_id"] == str(run_id)
    assert runs[0]["status"] == "running"

    # Log an error
    repository.record_error(
        run_id=run_id,
        stage="validate",
        error_type="MissingFieldError",
        message="Record 999 is missing field 'title'",
        record_identifier="999",
    )
    assert repository.get_error_count(run_id) == 1

    # Finalize run
    metrics = SyncMetrics(records_fetched=10, records_inserted=9, records_failed=1)
    repository.record_run_end(run_id, status="success", metrics=metrics)

    updated_runs = repository.get_recent_runs(limit=1)
    assert updated_runs[0]["status"] == "success"
    assert updated_runs[0]["records_inserted"] == 9
    assert updated_runs[0]["records_failed"] == 1
