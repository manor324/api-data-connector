# Database Schema Documentation

The API Data Connector Platform uses a relational persistence model designed for **idempotency**, **incremental state tracking**, and **auditability**.

---

## Entity Relationship Overview

```text
┌────────────────┐          1:N           ┌────────────────┐
│   sync_runs    ├───────────────────────►│  sync_errors   │
└────────────────┘                        └────────────────┘

┌────────────────┐                        ┌────────────────┐
│ source_records │                        │   sync_state   │
└────────────────┘                        └────────────────┘
```

---

## Tables

### 1. `source_records`
Stores validated, normalized entity payloads alongside origin timestamps and stable natural keys.

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `id` | `BIGSERIAL` / `INTEGER` | No | Internal auto-increment primary key. |
| `source` | `VARCHAR(64)` | No | Source platform name (e.g. `'github'`). |
| `resource` | `VARCHAR(64)` | No | Resource entity type (e.g. `'issues'`). |
| `external_id` | `VARCHAR(128)` | No | Unique ID from provider (e.g. GitHub issue ID `'1347091'`). |
| `natural_key` | `VARCHAR(255)` | No | Human-readable composite identifier (`'psf/requests#42'`). |
| `payload` | `JSON` / `JSONB` | No | Validated and normalized entity attributes. |
| `source_created_at` | `TIMESTAMPTZ` | Yes | Creation timestamp as reported by provider. |
| `source_updated_at` | `TIMESTAMPTZ` | No | Last modification timestamp reported by provider. |
| `synced_at` | `TIMESTAMPTZ` | No | Local timestamp when this record was ingested. |
| `raw_payload` | `JSON` / `JSONB` | Yes | Complete raw provider payload (optional retention). |

**Constraints & Indexes**:
- `UNIQUE (source, resource, external_id)`: Enables PostgreSQL `ON CONFLICT DO UPDATE` upserts.
- Index on `(source, resource, source_updated_at)`: Optimizes incremental watermark queries.
- Index on `(source, resource, external_id)`: Optimizes fast batch conflict resolution.

---

### 2. `sync_state`
Persists the high-watermark timestamp and pagination cursor per data pipeline.

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `source` | `VARCHAR(64)` | No | Pipeline source (`'github'`). Part of PK. |
| `resource` | `VARCHAR(64)` | No | Pipeline resource (`'issues'`). Part of PK. |
| `watermark` | `TIMESTAMPTZ` | Yes | Highest `source_updated_at` committed to storage. |
| `cursor` | `VARCHAR(255)` | Yes | Next-page link or token for resume operations. |
| `updated_at` | `TIMESTAMPTZ` | No | Timestamp of the most recent state checkpoint. |

**Constraints**:
- `PRIMARY KEY (source, resource)`

---

### 3. `sync_runs`
Maintains a verifiable ledger of every synchronization execution.

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `run_id` | `VARCHAR(36)` | No | UUID v4 primary key. |
| `source` | `VARCHAR(64)` | No | Pipeline source. |
| `resource` | `VARCHAR(64)` | No | Pipeline resource. |
| `run_type` | `VARCHAR(32)` | No | Ingestion mode: `'incremental'` or `'backfill'`. |
| `status` | `VARCHAR(32)` | No | Lifecycle status: `'running'`, `'success'`, `'failed'`. |
| `started_at` | `TIMESTAMPTZ` | No | Ingestion start time. |
| `ended_at` | `TIMESTAMPTZ` | Yes | Ingestion termination time. |
| `records_fetched` | `INTEGER` | No | Total raw records received from API. |
| `records_inserted` | `INTEGER` | No | Net new rows inserted into `source_records`. |
| `records_updated` | `INTEGER` | No | Existing rows updated via `ON CONFLICT`. |
| `records_skipped` | `INTEGER` | No | Invalid rows rejected during validation. |
| `records_failed` | `INTEGER` | No | Processing errors encountered during run. |
| `error_message` | `TEXT` | Yes | Diagnostic message if run failed. |

---

### 4. `sync_errors`
Diagnostic error store capturing invalid or corrupt payloads without halting the pipeline.

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `id` | `BIGSERIAL` / `INTEGER` | No | Auto-increment primary key. |
| `run_id` | `VARCHAR(36)` | No | Foreign Key references `sync_runs.run_id`. |
| `record_identifier`| `VARCHAR(255)` | Yes | Source record ID that triggered the error. |
| `stage` | `VARCHAR(32)` | No | Pipeline stage: `'fetch'`, `'validate'`, `'persist'`. |
| `error_type` | `VARCHAR(64)` | No | Exception class or taxonomy category. |
| `message` | `TEXT` | No | Full diagnostic error description. |
| `created_at` | `TIMESTAMPTZ` | No | Timestamp when the error occurred. |
