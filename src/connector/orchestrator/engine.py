"""Sync orchestrator coordinating extraction, validation, transaction boundaries, and state."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Optional
from uuid import uuid4

from connector.adapters.base import BaseSourceAdapter
from connector.db.repository import DatabaseRepository
from connector.models import RunSummary, SyncMetrics

logger = logging.getLogger(__name__)


class SyncOrchestrator:
    """Orchestrates ingestion runs, manages watermark bounds, and guarantees transactional upserts."""

    def __init__(
        self,
        adapter: BaseSourceAdapter,
        repository: DatabaseRepository,
        overlap_seconds: int = 30,
        page_size: int = 50,
        max_pages: int = 0,
        store_raw_payload: bool = False,
    ) -> None:
        self.adapter = adapter
        self.repository = repository
        self.overlap_seconds = overlap_seconds
        self.page_size = page_size
        self.max_pages = max_pages
        self.store_raw_payload = store_raw_payload

    def run_sync(
        self,
        run_type: str = "incremental",
        max_pages_override: Optional[int] = None,
        since_override: Optional[datetime] = None,
        resume_cursor: bool = False,
    ) -> RunSummary:
        """Execute a synchronization run.

        Parameters:
            run_type: 'incremental' or 'backfill'
            max_pages_override: Limit number of pages (useful for bounded ingestion/testing)
            since_override: Explicit start timestamp override
            resume_cursor: If True and an in-progress cursor exists, resume from it
        """
        run_id = uuid4()
        started_at = datetime.now(timezone.utc)
        metrics = SyncMetrics()

        query_watermark: Optional[datetime] = None
        cursor: Optional[str] = None

        if since_override is not None:
            query_watermark = since_override
        elif run_type == "incremental":
            stored_state = self.repository.get_sync_state(
                self.adapter.source_name, self.adapter.resource_name
            )
            if stored_state and stored_state.get("watermark"):
                stored_wm = stored_state["watermark"]
                if stored_wm.tzinfo is None:
                    stored_wm = stored_wm.replace(tzinfo=timezone.utc)
                # Rewind watermark by overlap_seconds to handle clock-skew & late-arriving records
                query_watermark = stored_wm - timedelta(seconds=self.overlap_seconds)
                logger.info(
                    "Incremental sync using watermark: %s (rewound from %s with %ds overlap)",
                    query_watermark.isoformat(),
                    stored_wm.isoformat(),
                    self.overlap_seconds,
                )
            if resume_cursor and stored_state and stored_state.get("cursor"):
                cursor = stored_state["cursor"]
                logger.info("Resuming sync from saved cursor: %s", cursor)

        summary = RunSummary(
            run_id=run_id,
            source=self.adapter.source_name,
            resource=self.adapter.resource_name,
            run_type=run_type,
            status="running",
            started_at=started_at,
            metrics=metrics,
        )
        self.repository.record_run_start(summary)

        page_count = 0
        effective_max_pages = (
            max_pages_override if max_pages_override is not None else self.max_pages
        )

        try:
            while True:
                logger.info(
                    "Fetching page %d for %s/%s (cursor=%s, watermark=%s)",
                    page_count + 1,
                    self.adapter.source_name,
                    self.adapter.resource_name,
                    cursor,
                    query_watermark.isoformat() if query_watermark else "None",
                )
                page_result = self.adapter.fetch_page(
                    cursor=cursor,
                    watermark=query_watermark,
                    page_size=self.page_size,
                )

                if not page_result.records:
                    logger.info("No records returned on page %d. Ending sync.", page_count + 1)
                    break

                metrics.records_fetched += len(page_result.records)

                # Validate and normalize
                valid_records, validation_errors = self.adapter.validate_and_normalize(
                    page_result.records,
                    store_raw=self.store_raw_payload,
                )

                # Record individual validation errors
                for v_err in validation_errors:
                    metrics.records_skipped += 1
                    metrics.records_failed += 1
                    self.repository.record_error(
                        run_id=run_id,
                        stage="validate",
                        error_type="ValidationError",
                        message=v_err.error_message,
                        record_identifier=v_err.record_identifier,
                    )

                # Determine highest source_updated_at in the valid batch to advance watermark
                page_max_watermark: Optional[datetime] = None
                if valid_records:
                    page_max_watermark = max(r.source_updated_at for r in valid_records)

                # Advance watermark to highest seen timestamp, or preserve existing
                checkpoint_watermark = page_max_watermark or query_watermark

                # Atomic persistence of records and watermark checkpoint
                inserted, updated = self.repository.upsert_records_and_checkpoint(
                    records=valid_records,
                    source=self.adapter.source_name,
                    resource=self.adapter.resource_name,
                    watermark=checkpoint_watermark,
                    cursor=page_result.next_cursor,
                )
                metrics.records_inserted += inserted
                metrics.records_updated += updated

                page_count += 1

                # Check stopping conditions
                if effective_max_pages > 0 and page_count >= effective_max_pages:
                    logger.info("Reached configured max pages limit (%d). Stopping.", effective_max_pages)
                    break

                if not page_result.has_more or not page_result.next_cursor:
                    logger.info("Reached end of available pages.")
                    break

                cursor = page_result.next_cursor

            # Successful completion
            summary.status = "success"
            summary.ended_at = datetime.now(timezone.utc)
            summary.metrics = metrics
            self.repository.record_run_end(
                run_id=run_id,
                status="success",
                metrics=metrics,
            )
            logger.info(
                "Sync completed successfully. Fetched: %d, Inserted: %d, Updated: %d, Skipped: %d, Failed: %d",
                metrics.records_fetched,
                metrics.records_inserted,
                metrics.records_updated,
                metrics.records_skipped,
                metrics.records_failed,
            )
            return summary

        except Exception as exc:
            logger.exception("Fatal error during sync execution: %s", exc)
            summary.status = "failed"
            summary.ended_at = datetime.now(timezone.utc)
            summary.metrics = metrics
            summary.error_message = str(exc)
            self.repository.record_error(
                run_id=run_id,
                stage="orchestrate",
                error_type=type(exc).__name__,
                message=str(exc),
            )
            self.repository.record_run_end(
                run_id=run_id,
                status="failed",
                metrics=metrics,
                error_message=str(exc),
            )
            raise
