from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Optional
from uuid import uuid4

from connector.adapters.base import BaseSourceAdapter
from connector.db.repository import DatabaseRepository
from connector.exceptions import AdapterError, ErrorClass
from connector.logging import (
    RunTelemetry,
    page_var,
    run_id_var,
    telemetry_var,
)
from connector.models import RunSummary, SyncMetrics

logger = logging.getLogger(__name__)


class SyncOrchestrator:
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

    def _finalize_metrics(
        self,
        metrics: SyncMetrics,
        telemetry: RunTelemetry,
        run_t0: float,
        ended_at: datetime,
        latest_watermark: Optional[datetime],
    ) -> None:
        metrics.records_succeeded = metrics.records_inserted + metrics.records_updated
        metrics.retry_count = telemetry.retry_count
        metrics.error_counts_by_class = dict(telemetry.error_counts_by_class)
        metrics.avg_latency_ms = telemetry.avg_latency_ms()
        metrics.p95_latency_ms = telemetry.p95_latency_ms()

        duration_sec = max(time.perf_counter() - run_t0, 0.0001)
        metrics.throughput_rps = round(metrics.records_succeeded / duration_sec, 2)

        if latest_watermark is not None:
            wm = latest_watermark
            if wm.tzinfo is None:
                wm = wm.replace(tzinfo=timezone.utc)
            metrics.sync_delay_sec = round(max(0.0, (ended_at - wm).total_seconds()), 2)

    def run_sync(
        self,
        run_type: str = "incremental",
        max_pages_override: Optional[int] = None,
        since_override: Optional[datetime] = None,
        resume_cursor: bool = False,
    ) -> RunSummary:
        run_id = uuid4()
        started_at = datetime.now(timezone.utc)
        run_t0 = time.perf_counter()
        metrics = SyncMetrics()
        telemetry = RunTelemetry()

        run_token = run_id_var.set(str(run_id))
        telemetry_token = telemetry_var.set(telemetry)

        query_watermark: Optional[datetime] = None
        latest_watermark: Optional[datetime] = None
        cursor: Optional[str] = None

        try:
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
                    latest_watermark = stored_wm
                    # Rewind by overlap_seconds so late-committed provider records are not skipped
                    query_watermark = stored_wm - timedelta(seconds=self.overlap_seconds)
                    logger.info(
                        "Incremental sync watermark %s (rewound %ds from %s)",
                        query_watermark.isoformat(),
                        self.overlap_seconds,
                        stored_wm.isoformat(),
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
                    current_page = page_count + 1
                    page_token = page_var.set(current_page)
                    try:
                        logger.info(
                            "Fetching page %d for %s/%s",
                            current_page,
                            self.adapter.source_name,
                            self.adapter.resource_name,
                            extra={"page": current_page},
                        )
                        attempts_before = len(telemetry.latencies_ms)
                        page_t0 = time.perf_counter()
                        try:
                            page_result = self.adapter.fetch_page(
                                cursor=cursor,
                                watermark=query_watermark,
                                page_size=self.page_size,
                            )
                        finally:
                            if len(telemetry.latencies_ms) == attempts_before:
                                telemetry.record_attempt((time.perf_counter() - page_t0) * 1000.0)

                        if not page_result.records:
                            logger.info(
                                "No records returned on page %d; ending sync",
                                current_page,
                                extra={"page": current_page},
                            )
                            break

                        metrics.records_fetched += len(page_result.records)

                        valid_records, validation_errors = self.adapter.validate_and_normalize(
                            page_result.records,
                            store_raw=self.store_raw_payload,
                        )

                        for v_err in validation_errors:
                            metrics.records_skipped += 1
                            metrics.records_failed += 1
                            val_cls = ErrorClass.PAYLOAD_VALIDATION.value
                            telemetry.record_error(val_cls)
                            self.repository.record_error(
                                run_id=run_id,
                                stage="validate",
                                error_type="ValidationError",
                                error_class=val_cls,
                                message=v_err.error_message,
                                record_identifier=v_err.record_identifier,
                            )

                        page_max_watermark: Optional[datetime] = None
                        if valid_records:
                            page_max_watermark = max(r.source_updated_at for r in valid_records)

                        checkpoint_watermark = page_max_watermark or query_watermark
                        if checkpoint_watermark is not None:
                            if latest_watermark is None or checkpoint_watermark > latest_watermark:
                                latest_watermark = checkpoint_watermark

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

                        if effective_max_pages > 0 and page_count >= effective_max_pages:
                            logger.info(
                                "Reached configured max pages limit (%d); stopping",
                                effective_max_pages,
                                extra={"page": current_page},
                            )
                            break

                        if not page_result.has_more or not page_result.next_cursor:
                            logger.info(
                                "Reached end of available pages",
                                extra={"page": current_page},
                            )
                            break

                        cursor = page_result.next_cursor
                    finally:
                        page_var.reset(page_token)

                ended_at = datetime.now(timezone.utc)
                self._finalize_metrics(metrics, telemetry, run_t0, ended_at, latest_watermark)

                summary.status = "success"
                summary.ended_at = ended_at
                summary.finished_at = ended_at
                summary.metrics = metrics
                self.repository.record_run_end(
                    run_id=run_id,
                    status="success",
                    metrics=metrics,
                    finished_at=ended_at,
                )
                logger.info(
                    "Sync completed: fetched=%d succeeded=%d failed=%d retries=%d avg_ms=%.2f p95_ms=%.2f rps=%.2f",
                    metrics.records_fetched,
                    metrics.records_succeeded,
                    metrics.records_failed,
                    metrics.retry_count,
                    metrics.avg_latency_ms,
                    metrics.p95_latency_ms,
                    metrics.throughput_rps,
                )
                return summary

            except Exception as exc:
                raw_err_cls = getattr(exc, "error_class", ErrorClass.UNEXPECTED_ERROR)
                err_cls_str = (
                    raw_err_cls.value if isinstance(raw_err_cls, ErrorClass) else str(raw_err_cls)
                )
                if not isinstance(exc, AdapterError):
                    telemetry.record_error(err_cls_str)

                ended_at = datetime.now(timezone.utc)
                self._finalize_metrics(metrics, telemetry, run_t0, ended_at, latest_watermark)

                logger.error(
                    "Fatal error during sync execution: %s",
                    exc,
                    extra={"error_class": err_cls_str},
                )
                summary.status = "failed"
                summary.ended_at = ended_at
                summary.finished_at = ended_at
                summary.metrics = metrics
                summary.error_message = str(exc)
                self.repository.record_error(
                    run_id=run_id,
                    stage="orchestrate",
                    error_type=type(exc).__name__,
                    error_class=err_cls_str,
                    message=str(exc),
                )
                self.repository.record_run_end(
                    run_id=run_id,
                    status="failed",
                    metrics=metrics,
                    error_message=str(exc),
                    finished_at=ended_at,
                )
                raise
        finally:
            telemetry_var.reset(telemetry_token)
            run_id_var.reset(run_token)
