# Architecture

## Overview

The connector is structured into decoupled layers: extraction, validation, orchestration, and persistence.

```mermaid
flowchart TD
    API["External REST API"] <-->|Retries & Jittered Backoff| HTTP["HttpClient"]
    HTTP --> Adapter["GitHubIssuesAdapter"]
    Adapter -->|Raw Payloads| Validator["Validation (Pydantic)"]
    Validator -->|Normalized Records| Orchestrator["SyncOrchestrator"]
    Validator -.->|Invalid Items| SyncErrors[("sync_errors")]
    
    Orchestrator <-->|Watermark / Cursor| SyncState[("sync_state")]
    Orchestrator -->|Atomic Upsert Transaction| SourceRecords[("source_records")]
    Orchestrator -->|Run Audit| SyncRuns[("sync_runs")]
```

---

## Components

### 1. Adapter (`BaseSourceAdapter`)
Handles endpoint-specific HTTP interaction, query parameters, auth, and pagination. Does not know about database schemas or transactions.

### 2. Client & Retries (`HttpClient`, `RetryPolicy`)
Wraps `httpx` with bounded exponential backoff and full jitter. Respects `Retry-After` headers and inspects rate limit responses (`x-ratelimit-*`).

### 3. Validation (`Pydantic Models`)
Validates incoming JSON against schemas, normalizes timestamps to UTC, and produces standard `NormalizedRecord` instances. Invalid items are logged to `sync_errors` without failing the entire batch.

### 4. Storage (`DatabaseRepository`)
Handles relational persistence via SQLAlchemy Core. Implements `ON CONFLICT DO UPDATE` for PostgreSQL (and SQLite in offline tests). Ensures that batch upserts and checkpoint updates occur within the same database transaction.

### 5. Orchestration (`SyncOrchestrator`)
Coordinates backfill and incremental runs, applies the watermark overlap window, and records execution status and counts in `sync_runs`.
