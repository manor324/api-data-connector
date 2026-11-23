"""Relational database schema definitions using SQLAlchemy Core."""

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.types import JSON

metadata = MetaData()

# Table: source_records
# Stores validated, normalized records with stable source keys and upsert capabilities.
source_records = Table(
    "source_records",
    metadata,
    Column("id", BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
    Column("source", String(64), nullable=False),
    Column("resource", String(64), nullable=False),
    Column("external_id", String(128), nullable=False),
    Column("natural_key", String(255), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("source_created_at", DateTime(timezone=True), nullable=True),
    Column("source_updated_at", DateTime(timezone=True), nullable=False),
    Column("synced_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("raw_payload", JSON, nullable=True),
    UniqueConstraint("source", "resource", "external_id", name="uq_source_resource_ext_id"),
    Index("ix_source_resource_updated", "source", "resource", "source_updated_at"),
    Index("ix_source_resource_ext_id", "source", "resource", "external_id"),
)

# Table: sync_state
# Persists the high-watermark timestamp and pagination cursor per source/resource.
sync_state = Table(
    "sync_state",
    metadata,
    Column("source", String(64), primary_key=True),
    Column("resource", String(64), primary_key=True),
    Column("watermark", DateTime(timezone=True), nullable=True),
    Column("cursor", String(255), nullable=True),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()),
)

# Table: sync_runs
# Records execution history, run status, and exact record counters.
sync_runs = Table(
    "sync_runs",
    metadata,
    Column("run_id", String(36), primary_key=True),
    Column("source", String(64), nullable=False),
    Column("resource", String(64), nullable=False),
    Column("run_type", String(32), nullable=False),  # 'backfill' or 'incremental'
    Column("status", String(32), nullable=False),    # 'running', 'success', 'failed', 'interrupted'
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("ended_at", DateTime(timezone=True), nullable=True),
    Column("records_fetched", Integer, nullable=False, default=0),
    Column("records_inserted", Integer, nullable=False, default=0),
    Column("records_updated", Integer, nullable=False, default=0),
    Column("records_skipped", Integer, nullable=False, default=0),
    Column("records_failed", Integer, nullable=False, default=0),
    Column("error_message", Text, nullable=True),
)

# Table: sync_errors
# Stores individual record failures or stage errors for diagnostics without corrupting the pipeline.
sync_errors = Table(
    "sync_errors",
    metadata,
    Column("id", BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
    Column("run_id", String(36), ForeignKey("sync_runs.run_id", ondelete="CASCADE"), nullable=False),
    Column("record_identifier", String(255), nullable=True),
    Column("stage", String(32), nullable=False),     # 'fetch', 'validate', 'persist'
    Column("error_type", String(64), nullable=False),
    Column("message", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
