# PostgreSQL Schema & Flyway Migrations

Arbiter manages PostgreSQL 16 schema evolution via Flyway (`arbiter/application/src/main/resources/db/migration/`) with `spring.jpa.hibernate.ddl-auto: validate`.

## 1. Migrations Overview

| Version | File | Summary |
|---|---|---|
| V1 | `V1__initial_schema.sql` | Core tables, declarative range partitions (`usage_events`, `audit_logs`), check constraints, indexes |
| V2 | `V2__seed_rbac_and_partitions.sql` | Seeds default RBAC roles/permissions and defines `ensure_monthly_partitions(DATE)` helper |
| V3 | `V3__lease_renew_idempotency.sql` | Adds `lease_renew_operations` idempotency store keyed by `(lease_id, idempotency_key)` |
| V4 | `V4__release_idempotency_and_standby.sql` | Adds `standby_consumed`, `uncertain_loaned`, `release_idempotency_key`, unique index `uq_quota_leases_release_idem`, and updated `chk_quota_leases_consumed_within_held` check constraint |
| V5 | `V5__window_overlap_and_policy_boundaries.sql` | Enables `btree_gist` and enforces database-level non-overlapping window invariant `chk_quota_windows_no_overlap` (`EXCLUDE USING gist (policy_id WITH =, tstzrange(window_start, window_end, '[)') WITH &&)`) |

## 2. Tables by Domain

- **Registry & Policies**: `tenants`, `api_clients` (BCrypt primary/secondary hashes + rotation grace timestamps), `routes`, `rate_limit_policies` (optimistic locking `version`, `effective_from` activation boundary), `policy_versions` (immutable audit snapshots), `revoked_tokens`, `signing_keys`.
- **RBAC / ABAC & Audit**: `roles` (`PLATFORM_ADMIN`, `TENANT_ADMIN`, `TENANT_OPERATOR`, `TENANT_VIEWER`), `permissions`, `role_permissions`, `tenant_role_assignments`, `authorization_attributes`, partitioned `audit_logs` (with `audit_logs_default`), `outbox_events`.
- **Distributed Quota & Leasing**:
  - `gateway_nodes`: Registered Tollgate instances, highest observed `current_epoch`, addresses, and `last_applied_policy_seq`.
  - `quota_windows`: Authoritative per-policy window accounting (`quota_limit`, `authorized_budget`, `available_pool`, `active_leased`, `settled_consumed`, `uncertain_expired`) guarded against overlaps by `chk_quota_windows_no_overlap`.
  - `quota_leases`: Per-gateway leases with `fencing_token`, `allocated_amount`, `standby_allowance`, `last_reported_consumed`, `standby_consumed`, `uncertain_loaned`, `release_idempotency_key`, and status (`ACTIVE`, `RELEASED`, `EXPIRED_UNCERTAIN`, `FENCED`).
  - `lease_renew_operations`: Row-locked idempotency log preventing duplicate top-ups under retry storms.
  - `quota_transfers`: Audit log of lease/transfer accounting mutations.
- **Usage Telemetry & Quarantine**:
  - `usage_dedup_keys`: Unique key on `(gateway_id, node_epoch, sequence_no)` preventing duplicate persistence on retries.
  - `usage_events`: Declarative `RANGE (occurred_at)` partitioned raw telemetry (`usage_events_default` + monthly partitions).
  - `usage_aggregates`: Time-bucketed counts/costs/latency queried by `StatisticalForecastService` and analytics APIs.
  - `failed_events`: Quarantine queue inspected and replayed via `/api/v1/admin/failed-events`.
