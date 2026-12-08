# Database Schema

The connector stores ingested records, incremental watermarks, run metrics, and per-record errors across four tables.

## Tables

### 1. `source_records`

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `id` | `BIGSERIAL` / `INTEGER` | No | Auto-increment primary key. |
| `source` | `VARCHAR(64)` | No | Source platform name (e.g. `github`). |
| `resource` | `VARCHAR(64)` | No | Resource entity type (e.g. `issues`). |
| `external_id` | `VARCHAR(128)` | No | Provider record ID. |
| `natural_key` | `VARCHAR(255)` | No | Composite identifier (`owner/repo#number`). |
| `payload` | `JSON` / `JSONB` | No | Validated entity fields. |
| `source_created_at` | `TIMESTAMPTZ` | Yes | Creation timestamp from provider. |
| `source_updated_at` | `TIMESTAMPTZ` | No | Last modification timestamp from provider. |
| `synced_at` | `TIMESTAMPTZ` | No | Local ingestion timestamp. |
| `raw_payload` | `JSON` / `JSONB` | Yes | Optional raw provider payload. |

Constraints and indexes:
- `UNIQUE (source, resource, external_id)` for `ON CONFLICT DO UPDATE` upserts.
- `ix_source_resource_updated` on `(source, resource, source_updated_at)`.
- `ix_source_resource_ext_id` on `(source, resource, external_id)`.

### 2. `sync_state`

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `source` | `VARCHAR(64)` | No | Pipeline source (PK). |
| `resource` | `VARCHAR(64)` | No | Pipeline resource (PK). |
| `watermark` | `TIMESTAMPTZ` | Yes | Highest committed `source_updated_at`. |
| `cursor` | `VARCHAR(255)` | Yes | Next-page link or page number for resume. |
| `updated_at` | `TIMESTAMPTZ` | No | Last checkpoint update timestamp. |

### 3. `sync_runs`

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `run_id` | `VARCHAR(36)` | No | UUID primary key. |
| `source` | `VARCHAR(64)` | No | Pipeline source. |
| `resource` | `VARCHAR(64)` | No | Pipeline resource. |
| `run_type` | `VARCHAR(32)` | No | `incremental` or `backfill`. |
| `status` | `VARCHAR(32)` | No | `running`, `success`, or `failed`. |
| `started_at` | `TIMESTAMPTZ` | No | Run start timestamp. |
| `ended_at` | `TIMESTAMPTZ` | Yes | Run end timestamp. |
| `finished_at` | `TIMESTAMPTZ` | Yes | Run finish timestamp. |
| `records_fetched` | `INTEGER` | No | Raw records returned by API. |
| `records_inserted` | `INTEGER` | No | Net new rows inserted. |
| `records_updated` | `INTEGER` | No | Existing rows updated via upsert. |
| `records_succeeded` | `INTEGER` | No | Total records inserted or updated. |
| `records_skipped` | `INTEGER` | No | Records skipped during validation. |
| `records_failed` | `INTEGER` | No | Failed records. |
| `retry_count` | `INTEGER` | No | HTTP retries performed during run. |
| `error_counts_by_class` | `JSON` | No | Map of `error_class` to occurrence count. |
| `avg_latency_ms` | `FLOAT` | Yes | Mean outbound request latency (ms). |
| `p95_latency_ms` | `FLOAT` | Yes | 95th percentile outbound latency (ms). |
| `throughput_rps` | `FLOAT` | Yes | Succeeded records per second. |
| `sync_delay_sec` | `FLOAT` | Yes | Seconds between `finished_at` and latest watermark. |
| `error_message` | `TEXT` | Yes | Fatal run error message, if any. |

### 4. `sync_errors`

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `id` | `BIGSERIAL` / `INTEGER` | No | Auto-increment primary key. |
| `run_id` | `VARCHAR(36)` | No | Foreign key to `sync_runs.run_id`. |
| `correlation_id` | `VARCHAR(64)` | Yes | Outbound request correlation ID, when applicable. |
| `record_identifier` | `VARCHAR(255)` | Yes | Source record ID that failed. |
| `stage` | `VARCHAR(32)` | No | `fetch`, `validate`, or `orchestrate`. |
| `error_class` | `VARCHAR(64)` | No | Failure taxonomy (`auth_error`, `rate_limit`, `server_error`, `network_error`, `payload_validation`, `client_error`, `unexpected_error`). |
| `error_type` | `VARCHAR(64)` | No | Exception class name. |
| `message` | `TEXT` | No | Diagnostic error details. |
| `created_at` | `TIMESTAMPTZ` | No | Error timestamp. |
