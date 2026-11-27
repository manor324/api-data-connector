# Notes & Tradeoffs

These are working notes on key decisions, gotchas, and tradeoffs made while building this connector.

---

### 1. Watermarks and the Boundary Problem

A watermark tracks the latest `updated_at` timestamp processed so far. The simplest way to run an incremental sync is:
```text
query_watermark = last_saved_watermark
```

**The Gotcha:**
If a record is updated on the provider's database at `12:00:00`, but its write transaction doesn't commit until `12:00:03`, a query running at `12:00:01` will miss it. If we save `12:00:01` as our watermark, the next run querying `>= 12:00:01` will never see that record.

**The Fix:**
Rewind the query watermark by an overlap buffer:
```python
query_watermark = stored_watermark - timedelta(seconds=overlap_seconds)
```
Defaulting to 30 seconds covers typical transaction commit latency and minor clock drift. Because writes use `ON CONFLICT DO UPDATE`, re-evaluating boundary records from the overlap window updates fields in place without duplicating rows.

---

### 2. Idempotent Upserts

Repeated sync runs must not duplicate records. We store records under a unique natural key:
```sql
UNIQUE (source, resource, external_id)
```

In PostgreSQL, we use `ON CONFLICT DO UPDATE`:
```sql
INSERT INTO source_records (source, resource, external_id, payload, source_updated_at, ...)
VALUES ('github', 'issues', '1001', '{"title": "..."}', '2026-01-01T12:00:00Z', ...)
ON CONFLICT (source, resource, external_id)
DO UPDATE SET
    payload = EXCLUDED.payload,
    source_updated_at = EXCLUDED.source_updated_at,
    synced_at = NOW();
```
When a run processes records already in the database, it updates them in place, increments the `updated` counter, and keeps `inserted = 0`.

---

### 3. Checkpoint Atomicity

Updating the watermark separately from record writes creates failure windows:
- If we update the watermark *before* saving records, a crash midway leaves records permanently missing.
- If we save records and crash *before* updating the watermark, the next run re-processes everything.

To ensure safety across restarts, both the record batch upsert and the `sync_state` update are executed within the same database transaction:
```python
with db.begin() as tx:
    db.upsert_records(records)
    db.update_checkpoint(watermark, cursor)
```
If anything crashes midway through a page, the whole transaction rolls back cleanly, and restart resumes from the previous valid checkpoint.

---

### 4. Retries and Rate Limits

- **Full Jitter:** Fixed exponential backoff (`2^n`) can cause retrying clients to hit an API in synchronized waves. Full jitter picks a random uniform interval up to the exponential cap to spread load.
- **Retry-After Header:** HTTP 429 and 403 responses often return `Retry-After` as either integer seconds or an RFC 7231 HTTP-date string. We parse both formats and sleep accordingly, bounded by a maximum ceiling.
- **Error Categories:** 4xx errors (except 429 and rate-limited 403) indicate client/auth bugs and are raised immediately without retrying. 5xx errors and network timeouts are transient and go through the retry loop.

---

### 5. Testing with MockTransport

Automated tests avoid live API calls:
- Live endpoints have rate limits that break CI.
- Network latency slows down test execution.
- Testing error cases like HTTP 429 with specific `Retry-After` values requires deterministic control.

Instead of monkeypatching internal methods, tests inject `httpx.MockTransport` directly into `httpx.Client`. This tests the entire HTTP client layer (headers, status code handling, retries, link parsing) in memory in under a second.
