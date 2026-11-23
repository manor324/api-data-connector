"""Integration tests running against the live local PostgreSQL container."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text

from connector.db.repository import DatabaseRepository
from connector.models import NormalizedRecord

PG_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/connector_db"


@pytest.fixture(scope="module")
def pg_repo():
    try:
        engine = create_engine(PG_URL)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        pytest.skip(f"Live PostgreSQL container not reachable: {exc}")

    repo = DatabaseRepository(engine)
    repo.create_tables()
    yield repo


def test_postgresql_dialect_upsert_and_idempotency(pg_repo):
    t1 = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Use a unique external_id per test invocation to guarantee test isolation
    unique_ext_id = f"pg-{uuid4().hex[:8]}"

    rec1 = NormalizedRecord(
        source="github",
        resource="issues",
        external_id=unique_ext_id,
        natural_key=f"test/repo#{unique_ext_id}",
        payload={"title": "PG Integration Initial", "state": "open"},
        source_created_at=t1,
        source_updated_at=t1,
    )

    # Initial Insert
    ins, upd = pg_repo.upsert_records_and_checkpoint([rec1], "github", "issues", watermark=t1)
    assert ins == 1
    assert upd == 0

    # Repeat Insert (Idempotency)
    ins2, upd2 = pg_repo.upsert_records_and_checkpoint([rec1], "github", "issues", watermark=t1)
    assert ins2 == 0
    assert upd2 == 1

    # Mutated Update
    rec1_updated = NormalizedRecord(
        source="github",
        resource="issues",
        external_id=unique_ext_id,
        natural_key=f"test/repo#{unique_ext_id}",
        payload={"title": "PG Integration Updated In Place", "state": "closed"},
        source_created_at=t1,
        source_updated_at=t2,
    )
    ins3, upd3 = pg_repo.upsert_records_and_checkpoint([rec1_updated], "github", "issues", watermark=t2)
    assert ins3 == 0
    assert upd3 == 1

    # Verify state in PostgreSQL
    state = pg_repo.get_sync_state("github", "issues")
    assert state["watermark"] == t2
