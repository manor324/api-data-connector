# API Data Connector

An incremental ELT connector in Python that extracts paginated records from REST APIs, validates payloads with Pydantic v2, persists records into PostgreSQL via `ON CONFLICT DO UPDATE` upserts, and tracks run telemetry, request correlation IDs, and classified errors in relational tables.

## Architecture

```text
External REST API
       |
       v
HttpClient (httpx, correlation_id, Retry-After / jittered backoff)
       |
       v
GitHubIssuesAdapter (RFC 5988 Link pagination + Pydantic v2 validation)
       |
       +--> valid records ---> SyncOrchestrator ---> PostgreSQL / SQLite
       |                       (30s watermark        - source_records (ON CONFLICT upsert)
       |                        rewind + atomic      - sync_state (watermark + cursor)
       |                        checkpointing)       - sync_runs (latency, rps, error counts)
       |
       +--> invalid records ---------------------> sync_errors (error_class + run_id FK)
```

Key behaviors:
- **Idempotent upserts**: Records are keyed on `(source, resource, external_id)` using `ON CONFLICT DO UPDATE` so re-syncing overlapping windows updates existing rows without duplicates.
- **Watermark overlap window**: Incremental runs rewind the saved `watermark` by `CONNECTOR_OVERLAP_SECONDS` (default `30s`) to catch late-committed provider writes.
- **Transactional checkpointing**: Each page's record upserts and `sync_state` checkpoint commit in the same database transaction.
- **Structured JSON logging and error taxonomy**: Emits single-line JSON logs carrying `run_id`, `correlation_id`, `endpoint`, `page`, `status_code`, `attempt`, `latency_ms`, and `error_class` (`auth_error`, `rate_limit`, `server_error`, `network_error`, `payload_validation`).

## Tech Stack

- Python 3.11+ (tested on 3.14.4)
- HTTPX (`httpx.Client` + `httpx.MockTransport` for offline tests)
- Pydantic v2
- SQLAlchemy 2.0 Core + Psycopg 3
- PostgreSQL 16 (Docker) and SQLite (offline tests / local fallback)
- Pytest

## Local Setup

1. Create a virtual environment and install dependencies:
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

2. Configure environment variables:
```bash
cp .env.example .env
```
By default `.env.example` targets PostgreSQL at `postgresql+psycopg://postgres:postgres@localhost:5432/connector_db`. Set `DATABASE_URL=sqlite:///connector.db` if running without Docker.

3. Start PostgreSQL and initialize the schema:
```bash
./scripts/db.sh up
connector init-db
```

## Commands

Run an incremental sync (capped to 2 pages):
```bash
connector sync --max-pages 2
```

Run a historical backfill from a specific timestamp:
```bash
connector backfill --since 2026-01-01T00:00:00Z --pages 5
```

Inspect SQL-backed operational metrics (recent runs, `avg_latency_ms`, `p95_latency_ms`, `throughput_rps`, `sync_delay_sec`, and errors grouped by `error_class`):
```bash
python -m connector.report --limit 10
# or via the main CLI:
connector report --limit 10
connector report --json
```

Reset stored watermark and page cursor:
```bash
connector reset-state
```

## Testing

The test suite uses `httpx.MockTransport` for HTTP interactions and temporary SQLite databases for unit/orchestrator tests, plus an integration test against the local PostgreSQL container when reachable.

```bash
pytest
```

## Throughput Benchmark

`scripts/benchmark.py` measures end-to-end validation, batch upsert, and checkpoint throughput using synthetic in-memory pages (no external network I/O):

```bash
python scripts/benchmark.py --records 1000 --page-size 50
# Against local PostgreSQL:
python scripts/benchmark.py --records 1000 --page-size 50 --database-url postgresql+psycopg://postgres:postgres@localhost:5432/connector_db
```

Measured local results (`1,000` synthetic records, `page_size=50`, 20 pages, excluding upstream HTTP latency):
- **PostgreSQL 16 (Docker, localhost)**: `0.931s` (`1074.0 rec/s`) on initial backfill (`1000` inserted); `0.913s` (`1094.9 rec/s`) on repeat idempotent run (`0` inserted, `1000` updated).
- **SQLite (local temp file)**: `0.269s` (`3712.0 rec/s`) on initial backfill; `0.292s` (`3427.3 rec/s`) on repeat run.

## Incident Reports (Controlled Simulations)

Root-cause analyses documenting simulated failure scenarios reproduced in the offline test suite:
- [01-api-rate-limiting.md](docs/incident-reports/01-api-rate-limiting.md) — Simulated HTTP 429 burst, `Retry-After` handling, and correlation ID tracing.
- [02-malformed-payload-isolation.md](docs/incident-reports/02-malformed-payload-isolation.md) — Simulated mid-batch schema corruption isolated to `sync_errors` under `payload_validation`.

Additional reference docs: [docs/architecture.md](docs/architecture.md), [docs/schema.md](docs/schema.md), [docs/decisions.md](docs/decisions.md).

## Known Limitations

- **Single-process sequential sync**: Pages are fetched and committed sequentially in one process; no distributed worker queue or parallel page fetching is implemented.
- **Hard deletes**: GitHub's issues REST endpoint does not emit deletion tombstones, so permanently deleted upstream records are not removed locally without a full reconciliation pass.
- **Offline test scope**: Automated tests exercise `httpx.MockTransport` and simulated failure fixtures rather than a live upstream API.
- **Unauthenticated GitHub quota**: Requests without `GITHUB_TOKEN` are limited by GitHub to 60 requests/hour.
