# Architecture Decision Records (ADRs)

## ADR 01: Selection of GitHub Issues REST API as Primary Data Source
- **Status**: Accepted
- **Context**: The connector platform required an external data source that provides rich pagination, timestamp-based incremental queries, mutable entity updates, and rate-limiting headers.
- **Decision**: Select GitHub's `/repos/{owner}/{repo}/issues` endpoint.
- **Consequences**:
  - Positive: Natively supports `since` timestamp filtering, RFC 5988 `Link` headers, `updated_at` ordering, and realistic rate limit headers (`Retry-After`, `x-ratelimit-reset`).
  - Positive: Returns both issues and pull requests, providing a genuine test for payload normalization.
  - Negative: Unauthenticated rate limit is 60 requests/hr. Mitigated by supporting optional personal access tokens and 100% mocked offline tests.

---

## ADR 02: Pydantic v2 for Validation and Normalization
- **Status**: Accepted
- **Context**: Ingested JSON payloads from external APIs often contain extra fields, missing nullable attributes, and unstandardized datetime strings.
- **Decision**: Use Pydantic v2 models with `extra="ignore"` and field validators ensuring UTC timezone awareness.
- **Consequences**:
  - High validation throughput.
  - Strict separation between raw provider models (`GitHubIssueRaw`) and storage entities (`NormalizedRecord`).
  - Graceful degradation: individual malformed records are routed to `sync_errors` without aborting the batch.

---

## ADR 03: Relational Upsert (`ON CONFLICT DO UPDATE`) vs. Append-Only Log
- **Status**: Accepted
- **Context**: Entities like GitHub issues can change state (open -> closed), gain comments, or receive new labels after creation.
- **Decision**: Persist records using composite natural key `(source, resource, external_id)` with `ON CONFLICT DO UPDATE`.
- **Consequences**:
  - Strict idempotency: repeated sync runs produce 0 duplicate records.
  - Accurate mutation tracking: counters differentiate between newly inserted records and in-place updates.

---

## ADR 04: Watermark Rewind (Safety Overlap Window)
- **Status**: Accepted
- **Context**: Relying on strict equality (`since = last_watermark`) risks missing records committed during clock-skew or provider transaction commit delays.
- **Decision**: Rewind the query watermark by a configurable safety window (default: 30 seconds) on incremental runs.
- **Consequences**:
  - Prevents permanent data loss of late-arriving records.
  - Relies on idempotent upserts to handle re-queried records without creating duplicates.
