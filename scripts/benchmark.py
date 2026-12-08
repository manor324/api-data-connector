from __future__ import annotations

import argparse
import os
import tempfile
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from connector.adapters.base import BaseSourceAdapter, PageResult
from connector.db.repository import DatabaseRepository
from connector.models import NormalizedRecord
from connector.orchestrator.engine import SyncOrchestrator


class SyntheticAdapter(BaseSourceAdapter):
    def __init__(self, total_records: int, page_size: int) -> None:
        self.pages: List[List[Dict[str, Any]]] = []
        ts = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        for start in range(0, total_records, page_size):
            end = min(total_records, start + page_size)
            self.pages.append(
                [
                    {
                        "id": f"bench-{i}",
                        "number": i,
                        "title": f"Benchmark issue {i}",
                        "updated_at": ts,
                    }
                    for i in range(start, end)
                ]
            )

    @property
    def source_name(self) -> str:
        return "benchmark"

    @property
    def resource_name(self) -> str:
        return "issues"

    def fetch_page(
        self,
        cursor: Optional[str] = None,
        watermark: Optional[datetime] = None,
        page_size: int = 50,
    ) -> PageResult:
        idx = int(cursor) if cursor else 0
        if idx >= len(self.pages):
            return PageResult(records=[], has_more=False)
        has_more = (idx + 1) < len(self.pages)
        return PageResult(
            records=self.pages[idx],
            next_cursor=str(idx + 1) if has_more else None,
            has_more=has_more,
        )

    def validate_and_normalize(self, raw_items: List[Dict[str, Any]], store_raw: bool = False):
        records = [
            NormalizedRecord(
                source=self.source_name,
                resource=self.resource_name,
                external_id=str(item["id"]),
                natural_key=f"bench/repo#{item['number']}",
                payload={"title": item["title"], "state": "open"},
                source_created_at=item["updated_at"],
                source_updated_at=item["updated_at"],
            )
            for item in raw_items
        ]
        return records, []


def run_benchmark(database_url: str, total_records: int, page_size: int) -> None:
    repo = DatabaseRepository(database_url)
    repo.create_tables()

    adapter = SyntheticAdapter(total_records=total_records, page_size=page_size)
    orchestrator = SyncOrchestrator(adapter, repo, page_size=page_size)

    t0 = time.perf_counter()
    summary1 = orchestrator.run_sync(run_type="backfill")
    d1 = time.perf_counter() - t0

    t1 = time.perf_counter()
    summary2 = orchestrator.run_sync(run_type="backfill")
    d2 = time.perf_counter() - t1

    print(f"database={repo.dialect_name} records={total_records} page_size={page_size}")
    print(
        f"initial_backfill: duration_s={d1:.3f} rps={total_records / d1:.1f} "
        f"inserted={summary1.metrics.records_inserted} updated={summary1.metrics.records_updated}"
    )
    print(
        f"repeat_idempotent: duration_s={d2:.3f} rps={total_records / d2:.1f} "
        f"inserted={summary2.metrics.records_inserted} updated={summary2.metrics.records_updated}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Measure synthetic ingestion and upsert throughput.")
    parser.add_argument("--records", type=int, default=1000, help="Number of synthetic records")
    parser.add_argument("--page-size", type=int, default=50, help="Records per page batch")
    parser.add_argument(
        "--database-url",
        type=str,
        default=None,
        help="Target SQLAlchemy URL (defaults to temporary local SQLite DB)",
    )
    args = parser.parse_args()

    if args.database_url:
        run_benchmark(args.database_url, args.records, args.page_size)
    elif os.getenv("DATABASE_URL"):
        run_benchmark(os.environ["DATABASE_URL"], args.records, args.page_size)
    else:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_benchmark(f"sqlite:///{tmpdir}/bench.db", args.records, args.page_size)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
