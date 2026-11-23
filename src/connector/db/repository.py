"""Database repository handling schema lifecycle, atomic upserts, and sync state."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple, Union
from uuid import UUID

from sqlalchemy import (
    Engine,
    and_,
    create_engine,
    desc,
    func,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from connector.db.schema import (
    metadata,
    source_records,
    sync_errors,
    sync_runs,
    sync_state,
)
from connector.models import NormalizedRecord, RunSummary, SyncMetrics

logger = logging.getLogger(__name__)


class DatabaseRepository:
    """Repository managing relational persistence for records, watermark checkpoints, and run metrics."""

    def __init__(self, engine_or_url: Union[str, Engine]) -> None:
        if isinstance(engine_or_url, str):
            self.engine = create_engine(engine_or_url)
        else:
            self.engine = engine_or_url
        self.dialect_name = self.engine.dialect.name

    def create_tables(self) -> None:
        """Create all tables and indexes if they do not exist."""
        metadata.create_all(self.engine)

    def drop_tables(self) -> None:
        """Drop all tables (used primarily in test fixture teardown)."""
        metadata.drop_all(self.engine)

    def get_watermark(self, source: str, resource: str) -> Optional[datetime]:
        """Fetch the latest committed watermark for the source/resource."""
        stmt = select(sync_state.c.watermark).where(
            and_(
                sync_state.c.source == source,
                sync_state.c.resource == resource,
            )
        )
        with self.engine.connect() as conn:
            result = conn.execute(stmt).scalar_one_or_none()
            if result is not None and result.tzinfo is None:
                return result.replace(tzinfo=timezone.utc)
            return result

    def get_sync_state(self, source: str, resource: str) -> Optional[Dict[str, Any]]:
        """Fetch the full sync state row."""
        stmt = select(sync_state).where(
            and_(
                sync_state.c.source == source,
                sync_state.c.resource == resource,
            )
        )
        with self.engine.connect() as conn:
            row = conn.execute(stmt).mappings().one_or_none()
            if not row:
                return None
            d = dict(row)
            if d.get("watermark") is not None and d["watermark"].tzinfo is None:
                d["watermark"] = d["watermark"].replace(tzinfo=timezone.utc)
            if d.get("updated_at") is not None and d["updated_at"].tzinfo is None:
                d["updated_at"] = d["updated_at"].replace(tzinfo=timezone.utc)
            return d

    def reset_watermark(self, source: str, resource: str) -> None:
        """Clear the sync watermark and cursor to allow a clean restart."""
        with self.engine.begin() as conn:
            conn.execute(
                sync_state.delete().where(
                    and_(
                        sync_state.c.source == source,
                        sync_state.c.resource == resource,
                    )
                )
            )

    def record_run_start(self, run: RunSummary) -> None:
        """Persist a new running sync execution record."""
        stmt = sync_runs.insert().values(
            run_id=str(run.run_id),
            source=run.source,
            resource=run.resource,
            run_type=run.run_type,
            status=run.status,
            started_at=run.started_at,
            records_fetched=run.metrics.records_fetched,
            records_inserted=run.metrics.records_inserted,
            records_updated=run.metrics.records_updated,
            records_skipped=run.metrics.records_skipped,
            records_failed=run.metrics.records_failed,
        )
        with self.engine.begin() as conn:
            conn.execute(stmt)

    def record_run_end(
        self,
        run_id: Union[UUID, str],
        status: str,
        metrics: SyncMetrics,
        error_message: Optional[str] = None,
    ) -> None:
        """Update run summary upon completion or fatal termination."""
        stmt = (
            sync_runs.update()
            .where(sync_runs.c.run_id == str(run_id))
            .values(
                status=status,
                ended_at=datetime.now(timezone.utc),
                records_fetched=metrics.records_fetched,
                records_inserted=metrics.records_inserted,
                records_updated=metrics.records_updated,
                records_skipped=metrics.records_skipped,
                records_failed=metrics.records_failed,
                error_message=error_message,
            )
        )
        with self.engine.begin() as conn:
            conn.execute(stmt)

    def record_error(
        self,
        run_id: Union[UUID, str],
        stage: str,
        error_type: str,
        message: str,
        record_identifier: Optional[str] = None,
    ) -> None:
        """Log a failure event into sync_errors."""
        stmt = sync_errors.insert().values(
            run_id=str(run_id),
            record_identifier=record_identifier,
            stage=stage,
            error_type=error_type,
            message=message,
            created_at=datetime.now(timezone.utc),
        )
        with self.engine.begin() as conn:
            conn.execute(stmt)

    def upsert_records_and_checkpoint(
        self,
        records: List[NormalizedRecord],
        source: str,
        resource: str,
        watermark: Optional[datetime] = None,
        cursor: Optional[str] = None,
    ) -> Tuple[int, int]:
        """Atomically upsert a batch of normalized records and advance the sync checkpoint.

        Returns (inserted_count, updated_count).
        Executed within a single database transaction so that a failure during record
        insertion will rollback the checkpoint update.
        """
        if not records:
            # Advance checkpoint even if page was empty
            if watermark or cursor:
                self._update_checkpoint(source, resource, watermark, cursor)
            return 0, 0

        with self.engine.begin() as conn:
            # Find which external_ids already exist to accurately count inserts vs updates
            external_ids = [r.external_id for r in records]
            existing_ids_query = select(source_records.c.external_id).where(
                and_(
                    source_records.c.source == source,
                    source_records.c.resource == resource,
                    source_records.c.external_id.in_(external_ids),
                )
            )
            existing_ids = set(conn.execute(existing_ids_query).scalars().all())

            inserted_count = 0
            updated_count = 0

            for rec in records:
                if rec.external_id in existing_ids:
                    updated_count += 1
                else:
                    inserted_count += 1

                val_dict = {
                    "source": rec.source,
                    "resource": rec.resource,
                    "external_id": rec.external_id,
                    "natural_key": rec.natural_key,
                    "payload": rec.payload,
                    "source_created_at": rec.source_created_at,
                    "source_updated_at": rec.source_updated_at,
                    "synced_at": datetime.now(timezone.utc),
                    "raw_payload": rec.raw_payload,
                }

                if self.dialect_name == "postgresql":
                    stmt = pg_insert(source_records).values(**val_dict)
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["source", "resource", "external_id"],
                        set_={
                            "natural_key": stmt.excluded.natural_key,
                            "payload": stmt.excluded.payload,
                            "source_created_at": stmt.excluded.source_created_at,
                            "source_updated_at": stmt.excluded.source_updated_at,
                            "synced_at": func.now(),
                            "raw_payload": stmt.excluded.raw_payload,
                        },
                    )
                else:
                    # SQLite dialect
                    stmt = sqlite_insert(source_records).values(**val_dict)
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["source", "resource", "external_id"],
                        set_={
                            "natural_key": stmt.excluded.natural_key,
                            "payload": stmt.excluded.payload,
                            "source_created_at": stmt.excluded.source_created_at,
                            "source_updated_at": stmt.excluded.source_updated_at,
                            "synced_at": func.now(),
                            "raw_payload": stmt.excluded.raw_payload,
                        },
                    )
                conn.execute(stmt)

            # Atomically update checkpoint inside the same transaction
            if watermark or cursor:
                state_dict = {
                    "source": source,
                    "resource": resource,
                    "watermark": watermark,
                    "cursor": cursor,
                    "updated_at": datetime.now(timezone.utc),
                }
                if self.dialect_name == "postgresql":
                    c_stmt = pg_insert(sync_state).values(**state_dict)
                    c_stmt = c_stmt.on_conflict_do_update(
                        index_elements=["source", "resource"],
                        set_={
                            "watermark": c_stmt.excluded.watermark,
                            "cursor": c_stmt.excluded.cursor,
                            "updated_at": func.now(),
                        },
                    )
                else:
                    c_stmt = sqlite_insert(sync_state).values(**state_dict)
                    c_stmt = c_stmt.on_conflict_do_update(
                        index_elements=["source", "resource"],
                        set_={
                            "watermark": c_stmt.excluded.watermark,
                            "cursor": c_stmt.excluded.cursor,
                            "updated_at": func.now(),
                        },
                    )
                conn.execute(c_stmt)

        return inserted_count, updated_count

    def _update_checkpoint(
        self,
        source: str,
        resource: str,
        watermark: Optional[datetime],
        cursor: Optional[str],
    ) -> None:
        state_dict = {
            "source": source,
            "resource": resource,
            "watermark": watermark,
            "cursor": cursor,
            "updated_at": datetime.now(timezone.utc),
        }
        with self.engine.begin() as conn:
            if self.dialect_name == "postgresql":
                stmt = pg_insert(sync_state).values(**state_dict)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["source", "resource"],
                    set_={
                        "watermark": stmt.excluded.watermark,
                        "cursor": stmt.excluded.cursor,
                        "updated_at": func.now(),
                    },
                )
            else:
                stmt = sqlite_insert(sync_state).values(**state_dict)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["source", "resource"],
                    set_={
                        "watermark": stmt.excluded.watermark,
                        "cursor": stmt.excluded.cursor,
                        "updated_at": func.now(),
                    },
                )
            conn.execute(stmt)

    def get_total_records(self, source: str, resource: str) -> int:
        """Count total persisted records for the given source and resource."""
        stmt = (
            select(func.count())
            .select_from(source_records)
            .where(
                and_(
                    source_records.c.source == source,
                    source_records.c.resource == resource,
                )
            )
        )
        with self.engine.connect() as conn:
            return conn.execute(stmt).scalar() or 0

    def get_recent_runs(self, limit: int = 5) -> List[Dict[str, Any]]:
        """Fetch the most recent sync executions."""
        stmt = (
            select(sync_runs)
            .order_by(desc(sync_runs.c.started_at))
            .limit(limit)
        )
        with self.engine.connect() as conn:
            return [dict(r) for r in conn.execute(stmt).mappings().all()]

    def get_error_count(self, run_id: Optional[Union[UUID, str]] = None) -> int:
        """Count recorded errors, optionally filtered by run ID."""
        stmt = select(func.count()).select_from(sync_errors)
        if run_id:
            stmt = stmt.where(sync_errors.c.run_id == str(run_id))
        with self.engine.connect() as conn:
            return conn.execute(stmt).scalar() or 0
