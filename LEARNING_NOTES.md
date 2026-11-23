# API Data Connector — Technical Learning Notes & Interview Preparation Guide

These notes document the backend and data engineering principles implemented in this platform. Use them for technical discussions and interview preparation for data integration and backend engineering roles.

---

## 1. Incremental Synchronization & The Watermark Model

### What is a Watermark?
A **watermark** is a durable cursor representing the highest timestamp (e.g. `updated_at`) of records successfully extracted, validated, and persisted.
- **Backfill**: Ingests all historical records up to the present.
- **Incremental Sync**: Only requests records updated *since* the last watermark:
  $$\text{Query Filter: } \text{updated\_at} \ge \text{Watermark}$$

### The Watermark Boundary ("Late Arrival") Problem
**The Issue**: Suppose a record is updated on the provider's database at `12:00:00 UTC`, but the database transaction does not commit until `12:00:02 UTC`. If your connector runs at `12:00:01 UTC` and saves a watermark of `12:00:01 UTC`, the subsequent run querying $\ge \text{12:00:01}$ will **never observe** that record.
**The Solution**: A **safety overlap window** (rewind buffer):
$$\text{Query Watermark} = \text{Stored Watermark} - \Delta t_{\text{overlap}}$$
For example, rewinding by 30 seconds ensures all records around the boundary are re-evaluated.

---

## 2. Idempotency & Relational Upserts

### Mathematical Definition of Idempotency
An operation $f$ is idempotent if applying it multiple times yields the exact same result as applying it once:
$$f(f(x)) = f(x)$$

### How the Connector Enforces Idempotency
When re-evaluating records within the overlap window, duplicate inserts must not occur.
- Natural Composite Key: `(source, resource, external_id)`
- PostgreSQL Dialect:
  ```sql
  INSERT INTO source_records (source, resource, external_id, payload, source_updated_at, ...)
  VALUES ('github', 'issues', '1001', '{"title": "..."}', '2026-01-01T12:00:00Z', ...)
  ON CONFLICT (source, resource, external_id)
  DO UPDATE SET
      payload = EXCLUDED.payload,
      source_updated_at = EXCLUDED.source_updated_at,
      synced_at = NOW();
  ```
- **Result**: Re-syncing an existing record updates modified fields in place and increments `records_updated` while keeping `records_inserted = 0` and total rows constant.

---

## 3. Resilience: Rate Limiting & Full-Jitter Backoff

### The "Thundering Herd" Problem
When multiple workers or retrying clients hit a rate-limited or recovering service at regular exponential intervals ($2^0, 2^1, 2^2$), they synchronize their retry waves, creating periodic traffic spikes that crash the service again.

### Full-Jitter Exponential Backoff Formula
To decorrelate retry waves across clients, **Full Jitter** selects a random uniform sleep time between zero and the calculated exponential ceiling:
$$\text{Ceiling} = \min\left(\text{MaxBackoff}, \text{Factor} \times 2^{\text{attempt}}\right)$$
$$\text{Sleep Time} = \text{Uniform}\left(0.1, \text{Ceiling}\right)$$

### Respecting `Retry-After` Headers
When an API responds with HTTP 429 or 403, it often includes a `Retry-After` header:
- **Integer Seconds**: e.g., `Retry-After: 30` -> sleep 30 seconds.
- **HTTP-Date (RFC 7231)**: e.g., `Retry-After: Wed, 21 Oct 2026 07:28:00 GMT` -> parse datetime and calculate $\Delta t = \text{Date} - \text{Now}$.

---

## 4. Transactional Consistency & Crash Recovery

### The Checkpoint Atomicity Rule
Never commit a state watermark independently of the records it tracks.
- **Anti-pattern**: Update watermark in Table A, then insert records into Table B. A crash between the two results in permanent data loss.
- **Pattern**:
  ```python
  with db.begin() as transaction:
      db.upsert_records(records)
      db.update_checkpoint(watermark, cursor)
  ```
If the process is killed midway through a page, the entire transaction rolls back cleanly. Resuming the process begins from the last committed page cursor.

---

## 5. Graceful Degradation vs. Hard Pipeline Failure

- **Hard Failures (Permanent vs Transient)**:
  - `401 Unauthorized`, `404 Not Found`: Permanent configuration errors. Abort immediately without retrying.
  - `500 Internal Server Error`, `503 Service Unavailable`, `Timeout`: Transient errors. Retry with backoff.
- **Data Malformation (Validation DLQ)**:
  - If a 100-item page contains 1 malformed record (e.g. missing `id` or corrupt date), rejecting the entire page blocks ingestion of 99 good records.
  - **Solution**: The adapter logs the corrupted record to `sync_errors` and continues processing the remaining 99 valid records.

---

## 6. Testing Strategy: Offline Determinism

In enterprise data connectors, test suites must **never** make live network requests to third-party APIs:
1. Live APIs have rate limits that break CI/CD pipelines.
2. Network latency causes slow tests.
3. Third-party outages cause false-positive test failures.
4. Non-deterministic data makes verifying edge cases (e.g. 429 rate limit backoff) unreliable.

**Implementation**:
- Used `httpx.MockTransport` to inject mocked HTTP responses deterministically.
- Simulated network timeouts, HTTP 503 recovery, 429 rate limit adherence, and RFC 5988 Link header pagination.
- Measured test suite execution: **32 tests run in <0.3 seconds**.
