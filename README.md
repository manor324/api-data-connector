# API Data Connector

A Python data connector that extracts records from paginated REST APIs, validates schemas, and incrementally synchronises them into PostgreSQL.

Built to handle real-world ingestion challenges: timestamp-based incremental watermarks, late-arriving updates, idempotent relational upserts, and rate limit backoff.

---

## Architecture

```mermaid
flowchart TD
    API["External API (GitHub REST)"] <-->|Retries & Jittered Backoff| HTTPClient["HttpClient"]
    HTTPClient --> Adapter["GitHubIssuesAdapter"]
    Adapter -->|Raw Dicts| Validator["Pydantic Validation"]
    Validator -->|Normalized Records| Orchestrator["SyncOrchestrator"]
    Validator -.->|Invalid Items| SyncErrors[("sync_errors")]
    
    Orchestrator <-->|Watermark / Cursor| SyncState[("sync_state")]
    Orchestrator -->|Atomic Upsert Transaction| SourceRecords[("source_records")]
    Orchestrator -->|Run Audit| SyncRuns[("sync_runs")]
```

### Key Design Choices

- **Source Decoupling**: API-specific pagination (RFC 5988 `Link` headers, query parameters, auth) is isolated in adapter classes behind `BaseSourceAdapter`. Downstream storage does not know about the upstream HTTP structure.
- **Idempotent Upserts**: Records are stored using composite natural keys `(source, resource, external_id)` with PostgreSQL `ON CONFLICT DO UPDATE`. Re-syncing the same data updates modified fields in place without generating duplicate rows.
- **Watermark Overlap Buffer**: Pure equality watermarks (`since = last_watermark`) miss records committed during provider clock skew or transaction commit lag. The orchestrator rewinds the query watermark by a configurable buffer (default 30 seconds), relying on upserts to handle re-evaluated records safely.
- **Transactional Checkpointing**: Records and the watermark state are committed in the same database transaction per page. If a run is interrupted, it rolls back cleanly and resumes from the last completed page cursor or watermark.
- **Bounded Jittered Backoff**: Network timeouts and HTTP 429/5xx errors use exponential backoff with full jitter to avoid synchronization spikes, and respect `Retry-After` headers.

---

## Database Schema

- **`source_records`**: Stores normalized payloads, provider timestamps, and natural keys with `UNIQUE(source, resource, external_id)`.
- **`sync_state`**: Stores the high-watermark timestamp and resume cursor per source and resource.
- **`sync_runs`**: Records run metadata, status (`running`, `success`, `failed`), timestamps, and exact counters (`fetched`, `inserted`, `updated`, `skipped`, `failed`).
- **`sync_errors`**: Dead-letter store for invalid payloads or stage errors, allowing valid records to proceed.

---

## Getting Started

### Prerequisites
- Python 3.11+
- Docker (for local PostgreSQL)

### 1. Setup Virtual Environment
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### 2. Configure Environment
```bash
cp .env.example .env
```
Default configuration connects to local PostgreSQL:
```ini
DATABASE_URL=postgresql+psycopg://postgres:postgres@localhost:5432/connector_db
GITHUB_OWNER=psf
GITHUB_REPO=requests
CONNECTOR_PAGE_SIZE=50
CONNECTOR_MAX_PAGES=0
CONNECTOR_MAX_RETRIES=4
CONNECTOR_BACKOFF_FACTOR=1.5
CONNECTOR_OVERLAP_SECONDS=30
CONNECTOR_STORE_RAW_PAYLOAD=false
```
*(You can also set `DATABASE_URL=sqlite:///connector.db` for zero-Docker testing).*

### 3. Start PostgreSQL & Initialize Tables
```bash
./scripts/db.sh up
connector init-db
```

---

## CLI Usage

### Incremental Sync
Sync records updated since the last committed watermark:
```bash
connector sync --max-pages 2
```
Example output:
```text
Starting incremental sync for psf/requests...
2026-11-23 23:56:03 [INFO] connector.orchestrator.engine: Fetching page 1 for github/issues (cursor=None, watermark=2026-01-01T11:59:30+00:00)
2026-11-23 23:56:04 [INFO] httpx: HTTP Request: GET https://api.github.com/repos/psf/requests/issues?state=all&sort=updated&direction=asc&per_page=10&page=1 "HTTP/1.1 200 OK"
2026-11-23 23:56:04 [INFO] connector.orchestrator.engine: Sync completed successfully. Fetched: 10, Inserted: 10, Updated: 0, Skipped: 0, Failed: 0

=== Sync Run Summary ===
Run ID:           aafa2f44-24ab-4e19-b8ef-ea8b89ea7ae8
Status:           SUCCESS
Started:          2026-11-23T18:26:03.876863+00:00
Ended:            2026-11-23T18:26:04.862673+00:00
Records Fetched:  10
Records Inserted: 10
Records Updated:  0
Records Skipped:  0
Records Failed:   0
```

### Check Idempotency
Re-running the sync demonstrates that previously ingested records are updated rather than duplicated:
```bash
connector sync --max-pages 1
```
```text
=== Sync Run Summary ===
Status:           SUCCESS
Records Fetched:  10
Records Inserted: 8
Records Updated:  2
Records Skipped:  0
Records Failed:   0
```

### Check Status & History
```bash
connector status
```
```text
========================================
      API DATA CONNECTOR STATUS         
========================================
Target Repository: psf/requests
Database URL:      postgresql+psycopg://postgres:postgres@localhost:5432/connector_db
Total Stored:      19 records
Logged Errors:     0
Last Watermark:    2026-01-11 20:13:33+00:00
Last Page Cursor:  https://api.github.com/repositories/1362490/issues?...
State Updated:     2026-11-23 18:26:11.876772+00:00

--- Recent Sync Runs ---
[2026-11-23 18:26:11] Run 38ffd8c0 | INCREMENTAL | Status: success | Fetched: 10 | +8 ins, ~2 upd, !0 fail
[2026-11-23 18:26:03] Run aafa2f44 | INCREMENTAL | Status: success | Fetched: 10 | +10 ins, ~0 upd, !0 fail
```

### Reset State
Clears the watermark and cursor to rerun an initial backfill:
```bash
connector reset-state
```

---

## Testing

The test suite runs offline using `httpx.MockTransport` and deterministic fixtures, plus PostgreSQL integration checks when the local container is up.

```bash
pytest
```

Tests cover:
- Multi-page pagination traversal
- Malformed payload skipping and error ledger recording
- Rate limiting (HTTP 429) and `Retry-After` header parsing
- Jittered retry backoff and retry exhaustion
- Atomic upserts and duplicate prevention
- Checkpoint persistence and crash recovery
- CLI execution and JSON serialization

---

## Limitations

- **Hard Deletes**: The GitHub REST API does not provide deletion tombstones for permanently removed issues. Reflecting hard deletes requires periodic full reconciliation.
- **Provider Lag**: The default overlap buffer is 30 seconds. If an API provider has commit delays exceeding that window, `CONNECTOR_OVERLAP_SECONDS` should be scaled accordingly.
- **Unauthenticated Rate Limits**: GitHub limits unauthenticated requests to 60 req/hr. Set `GITHUB_TOKEN` in `.env` for 5,000 req/hr.
