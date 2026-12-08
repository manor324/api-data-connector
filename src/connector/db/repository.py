from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple, Union
from uuid import UUID

from sqlalchemy import (
    Engine,
    and_,
    create_engine,
    desc,
    func,
    inspect,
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
from connector.exceptions import ErrorClass
from connector.logging import correlation_id_var
from connector.models import NormalizedRecord, RunSummary, SyncMetrics


class DatabaseRepository:
    def __init__(self, engine_or_url: Union[str, Engine]) -> None:
        if isinstance(engine_or_url, str):
            self.engine = create_engine(engine_or_url)
        else:
            self.engine = engine_or_url
        self.dialect_name = self.engine.dialect.name

    def _insert_dialect(self, table: Any) -> Any:
        return pg_insert(table) if self.dialect_name == "postgresql" else sqlite_insert(table)

    def create_tables(self) -> None:
        metadata.create_all(self.engine)
        self._ensure_schema_columns()

    def _ensure_schema_columns(self) -> None:
        inspector = inspect(self.engine)
        is_pg = self.dialect_name == "postgresql"

        sync_runs_migrations = {
            "finished_at": "TIMESTAMP WITH TIME ZONE" if is_pg else "DATETIME",
            "records_succeeded": "INTEGER NOT NULL DEFAULT 0",
            "retry_count": "INTEGER NOT NULL DEFAULT 0",
            "error_counts_by_class": (
                "JSON NOT NULL DEFAULT '{}'::json" if is_pg else "JSON NOT NULL DEFAULT '{}'"
            ),
            "avg_latency_ms": "DOUBLE PRECISION DEFAULT 0.0" if is_pg else "FLOAT DEFAULT 0.0",
            "p95_latency_ms": "DOUBLE PRECISION DEFAULT 0.0" if is_pg else "FLOAT DEFAULT 0.0",
            "throughput_rps": "DOUBLE PRECISION DEFAULT 0.0" if is_pg else "FLOAT DEFAULT 0.0",
            "sync_delay_sec": "DOUBLE PRECISION" if is_pg else "FLOAT",
        }

        sync_errors_migrations = {
            "correlation_id": "VARCHAR(64)",
            "error_class": "VARCHAR(64) NOT NULL DEFAULT 'unexpected_error'",
        }

        table_migrations = (
            ("sync_runs", sync_runs_migrations),
            ("sync_errors", sync_errors_migrations),
        )

        with self.engine.begin() as conn:
            for table_name, columns in table_migrations:
                if not inspector.has_table(table_name):
                    continue
                existing = {col["name"] for col in inspector.get_columns(table_name)}
                for col_name, col_ddl in columns.items():
                    if col_name not in existing:
                        conn.execute(
                            text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_ddl}")
                        )
            if inspector.has_table("sync_runs"):
                conn.execute(
                    text(
                        "UPDATE sync_runs SET records_succeeded = records_inserted + records_updated "
                        "WHERE records_succeeded = 0 AND (records_inserted + records_updated) > 0"
                    )
                )

    def drop_tables(self) -> None:
        metadata.drop_all(self.engine)

    def get_watermark(self, source: str, resource: str) -> Optional[datetime]:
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
        succeeded = run.metrics.records_succeeded or (
            run.metrics.records_inserted + run.metrics.records_updated
        )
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
            records_succeeded=succeeded,
            records_skipped=run.metrics.records_skipped,
            records_failed=run.metrics.records_failed,
            retry_count=run.metrics.retry_count,
            error_counts_by_class=run.metrics.error_counts_by_class,
            avg_latency_ms=run.metrics.avg_latency_ms,
            p95_latency_ms=run.metrics.p95_latency_ms,
            throughput_rps=run.metrics.throughput_rps,
            sync_delay_sec=run.metrics.sync_delay_sec,
        )
        with self.engine.begin() as conn:
            conn.execute(stmt)

    def record_run_end(
        self,
        run_id: Union[UUID, str],
        status: str,
        metrics: SyncMetrics,
        error_message: Optional[str] = None,
        finished_at: Optional[datetime] = None,
    ) -> None:
        end_ts = finished_at or datetime.now(timezone.utc)
        succeeded = metrics.records_succeeded or (
            metrics.records_inserted + metrics.records_updated
        )
        stmt = (
            sync_runs.update()
            .where(sync_runs.c.run_id == str(run_id))
            .values(
                status=status,
                ended_at=end_ts,
                finished_at=end_ts,
                records_fetched=metrics.records_fetched,
                records_inserted=metrics.records_inserted,
                records_updated=metrics.records_updated,
                records_succeeded=succeeded,
                records_skipped=metrics.records_skipped,
                records_failed=metrics.records_failed,
                retry_count=metrics.retry_count,
                error_counts_by_class=metrics.error_counts_by_class,
                avg_latency_ms=metrics.avg_latency_ms,
                p95_latency_ms=metrics.p95_latency_ms,
                throughput_rps=metrics.throughput_rps,
                sync_delay_sec=metrics.sync_delay_sec,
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
        error_class: Optional[str] = None,
        correlation_id: Optional[str] = None,
    ) -> None:
        resolved_class = error_class
        if not resolved_class:
            resolved_class = (
                ErrorClass.PAYLOAD_VALIDATION.value
                if stage == "validate"
                else ErrorClass.UNEXPECTED_ERROR.value
            )
        resolved_corr_id = correlation_id or correlation_id_var.get()

        stmt = sync_errors.insert().values(
            run_id=str(run_id),
            correlation_id=resolved_corr_id,
            record_identifier=record_identifier,
            stage=stage,
            error_class=resolved_class,
            error_type=error_type,
            message=message,
            created_at=datetime.now(timezone.utc),
        )
        with self.engine.begin() as conn:
            conn.execute(stmt)

    def _build_checkpoint_upsert(
        self,
        source: str,
        resource: str,
        watermark: Optional[datetime],
        cursor: Optional[str],
    ) -> Any:
        stmt = self._insert_dialect(sync_state).values(
            source=source,
            resource=resource,
            watermark=watermark,
            cursor=cursor,
            updated_at=datetime.now(timezone.utc),
        )
        return stmt.on_conflict_do_update(
            index_elements=["source", "resource"],
            set_={
                "watermark": stmt.excluded.watermark,
                "cursor": stmt.excluded.cursor,
                "updated_at": func.now(),
            },
        )

    def upsert_records_and_checkpoint(
        self,
        records: List[NormalizedRecord],
        source: str,
        resource: str,
        watermark: Optional[datetime] = None,
        cursor: Optional[str] = None,
    ) -> Tuple[int, int]:
        """Upsert a batch of records and update the sync watermark in a single transaction."""
        if not records:
            if watermark or cursor:
                with self.engine.begin() as conn:
                    conn.execute(
                        self._build_checkpoint_upsert(source, resource, watermark, cursor)
                    )
            return 0, 0

        with self.engine.begin() as conn:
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

                # ON CONFLICT assumes uq_source_resource_ext_id unique index exists
                stmt = self._insert_dialect(source_records).values(**val_dict)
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

            if watermark or cursor:
                conn.execute(
                    self._build_checkpoint_upsert(source, resource, watermark, cursor)
                )

        return inserted_count, updated_count

    def get_total_records(self, source: str, resource: str) -> int:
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
        stmt = (
            select(sync_runs)
            .order_by(desc(sync_runs.c.started_at))
            .limit(limit)
        )
        with self.engine.connect() as conn:
            return [dict(r) for r in conn.execute(stmt).mappings().all()]

    def get_error_count(self, run_id: Optional[Union[UUID, str]] = None) -> int:
        stmt = select(func.count()).select_from(sync_errors)
        if run_id:
            stmt = stmt.where(sync_errors.c.run_id == str(run_id))
        with self.engine.connect() as conn:
            return conn.execute(stmt).scalar() or 0

    def get_error_breakdown(self) -> List[Dict[str, Any]]:
        stmt = (
            select(
                sync_errors.c.error_class,
                func.count().label("error_count"),
            )
            .group_by(sync_errors.c.error_class)
            .order_by(desc(func.count()))
        )
        with self.engine.connect() as conn:
            return [dict(r) for r in conn.execute(stmt).mappings().all()]

    def get_latency_summary(self) -> Dict[str, Any]:
        stmt = select(
            func.count(sync_runs.c.run_id).label("total_runs"),
            func.avg(sync_runs.c.avg_latency_ms).label("avg_latency_ms"),
            func.avg(sync_runs.c.p95_latency_ms).label("avg_p95_latency_ms"),
            func.max(sync_runs.c.p95_latency_ms).label("max_p95_latency_ms"),
        )
        with self.engine.connect() as conn:
            row = conn.execute(stmt).mappings().one()
            return {
                "total_runs": row["total_runs"] or 0,
                "avg_latency_ms": round(float(row["avg_latency_ms"] or 0.0), 2),
                "avg_p95_latency_ms": round(float(row["avg_p95_latency_ms"] or 0.0), 2),
                "max_p95_latency_ms": round(float(row["max_p95_latency_ms"] or 0.0), 2),
            }
