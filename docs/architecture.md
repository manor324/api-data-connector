# Architecture & System Design

## 1. System Overview

The API Data Connector Platform is designed as a production-grade ELT (Extract, Load, Transform) connector built with Python, PostgreSQL, and SQLAlchemy. It addresses the practical challenges of data ingestion: **pagination**, **rate limits**, **incremental watermark synchronization**, **idempotent upserts**, and **restart recovery**.

```mermaid
flowchart TD
    subgraph ExternalProvider["External Service (GitHub REST API)"]
        API["REST API Endpoint: /repos/{owner}/{repo}/issues"]
    end

    subgraph ConnectorCore["API Data Connector Core"]
        CLI["CLI Interface (argparse)"] --> Orchestrator["Sync Orchestrator"]
        
        Orchestrator --> StateMgr["Sync State Checkpoint"]
        Orchestrator --> Adapter["GitHub Issues Adapter"]
        
        Adapter --> HTTP["Reliable HTTP Client"]
        HTTP --> RetryHandler["Retry Policy (Jitter Backoff + Rate Limiter)"]
        RetryHandler <--> API
        
        Adapter --> Validator["Data Validation & Normalization (Pydantic v2)"]
        Validator --> NormalRecord["Normalized Record Batch"]
        
        NormalRecord --> Repository["Database Repository"]
        Repository --> AtomicTx["Atomic DB Transaction (Batch Upsert + Watermark Commit)"]
    end

    subgraph StorageDestination["PostgreSQL / Relational Destination"]
        AtomicTx --> SourceRecords[("source_records\n(ON CONFLICT DO UPDATE)")]
        AtomicTx --> SyncState[("sync_state\n(Watermark & Cursor)")]
        Orchestrator --> SyncRuns[("sync_runs\n(Audit Ledger)")]
        Validator -.-> SyncErrors[("sync_errors\n(Validation DLQ)")]
    end
```

---

## 2. Key Design Decisions

### A. Separation of Concerns
- **Source Adapter (`BaseSourceAdapter`)**: Implements endpoint-specific HTTP interaction, URL construction, and response unpacking. It does not know about PostgreSQL, transactions, or domain entities.
- **Reliability Layer (`HttpClient` & `RetryPolicy`)**: Isolates retry logic, full-jitter exponential backoff, and header parsing (`Retry-After`, `x-ratelimit-*`).
- **Data Validation (`Pydantic Models`)**: Decouples external API schema shifts from internal relational schemas.
- **Persistence Layer (`DatabaseRepository`)**: Handles SQL dialects (PostgreSQL vs. SQLite), atomic `ON CONFLICT` statements, and transaction boundaries.
- **Orchestration (`SyncOrchestrator`)**: Glues all components, enforces watermark progression, and commits checkpoints only after records are safely written.

### B. Incremental Watermark & The "Late Arrival" Problem
In any distributed API, records updated at timestamp `T` may not immediately appear in the API query for `since=T` due to database replica lag or concurrent write transactions on the provider side.
- **The Solution**: The orchestrator applies a configurable **safety overlap window** (default 30 seconds):
  $$\text{Query Watermark} = \text{Stored Watermark} - \text{Overlap Seconds}$$
- Because updates are written via **atomic upserts** (`ON CONFLICT (source, resource, external_id) DO UPDATE SET ...`), re-evaluating boundary records from the overlap window safely updates mutable fields (such as state or comment counts) with zero row duplication.

### C. Atomic Transaction Boundaries
If an application crashes midway through processing page 10 of a 50-page backfill:
- If the watermark were updated *before* records, unwritten records would be permanently skipped on restart.
- If the watermark were updated *separately*, an abrupt failure could leave records written but watermark stale, causing redundant re-fetching.
- **The Solution**: Record batch upserts and the watermark/cursor update are executed within **a single database transaction** per page. Resuming a crashed job seamlessly continues from the last successfully committed page cursor or watermark.

### D. Multi-Dialect Architecture (PostgreSQL & SQLite)
The repository supports both PostgreSQL (primary production target) and SQLite (zero-dependency offline test target) using SQLAlchemy 2.0 dialects:
- PostgreSQL uses `postgresql.insert().on_conflict_do_update()`.
- SQLite uses `sqlite.insert().on_conflict_do_update()`.
- This ensures 100% of the connector's behavior can be tested offline in sub-second test runs without spinning up containers, while running integration tests against live PostgreSQL.
