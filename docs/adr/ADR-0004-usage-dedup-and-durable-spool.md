# ADR-0004: Per-Node Sequence Deduplication and Durable Disk-Backed Usage Spool

- **Status:** Accepted (Supersedes `tenant+route+timestamp-bucket` dedup key in original Phase 7 spec)
- **Date:** 2026-12-04
- **Decision Makers:** Sentinel Engineering

## Context

The original design specified `dedup key = tenant+route+timestamp-bucket`. Across multiple Tollgate gateways serving the same tenant and route within the same second/minute bucket, independent events from Gateway-1 and Gateway-2 share the same `(tenant, route, timestamp_bucket)`, causing valid usage from one gateway to be dropped as a duplicate of another gateway!

Additionally, keeping usage events solely in an in-memory ring buffer risks silent loss of critical accounting records if Arbiter is down longer than buffer depth.

## Decision

1. **Deterministic Per-Node Event Identity**:
   - Every Tollgate usage event carries `(gateway_id, node_epoch, sequence_no)` where `sequence_no` is a monotonically increasing counter persisted alongside the local disk spool metadata.
   - Arbiter enforces `PRIMARY KEY (gateway_id, node_epoch, sequence_no)` in `usage_dedup_keys` using transactional `INSERT ... ON CONFLICT DO NOTHING`, providing at-least-once delivery with idempotent ingestion without cross-gateway collisions.
2. **Bounded Durable Disk Spool with Priority Admission**:
   - Tollgate writes usage records to a bounded disk-backed spool (`max_spool_bytes`, default 64 MB) before background batch upload via gRPC `ReportUsageBatch`.
   - Events distinguish `critical = true` (allowed/quota-consuming traffic) from `critical = false` (denied/best-effort telemetry).
   - If disk spool capacity reaches its bound: best-effort telemetry (`critical = false`) is shed first; if critical accounting cannot be buffered durably and `fail_closed_on_spool_full = true`, Tollgate rejects quota-consuming requests (`503`) rather than silently discarding critical accounting data.
3. **Quarantine & Replay**:
   - Unprocessable events arriving at Arbiter are written to `failed_events` with payload and error diagnostics and exposed via admin replay endpoints.

## Consequences

### Positive
- Eliminates cross-gateway usage undercounting.
- Preserves critical quota accounting across gateway restarts and multi-minute Arbiter/PostgreSQL outages.
- Accurately models at-least-once network delivery + idempotent PostgreSQL persistence without claiming impossible exactly-once network delivery.

### Negative / Tradeoffs
- Requires writable local volume for Tollgate's spool directory and bounded disk I/O (buffered sequential appends + periodic fsync).
