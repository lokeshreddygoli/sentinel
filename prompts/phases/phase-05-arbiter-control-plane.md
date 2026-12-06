# Phase 5 — Arbiter Control Plane

Reference `.cursor/rules/sentinel.md`.

**Objective:** The actual policy/quota/forecast logic — where CQRS earns
its place, since "read a policy" and "write a policy" have very
different consistency and performance requirements.

**Key decisions:**
- CQRS split: policy writes → Policy Engine → Postgres (strongly
  consistent, versioned); policy reads for distribution → Config
  Distribution's in-memory cache hydrated by an Outbox-pattern event,
  not a second query path that can drift from the write side.
- Lease Manager: quota allocated as a time-bounded lease, not an
  unbounded grant — a silent node can't hold quota hostage.
- Forecast Service: start with moving average / exponential smoothing
  on Cassandra usage history — resist reaching for ML before the
  baseline is proven insufficient.
- RBAC for coarse admin roles, ABAC layered on top for fine-grained
  conditions (e.g. region-scoped quota edits).

**What gets built:** Policy Engine CRUD + versioning, Lease Manager
with expiry/reclamation, Forecast Service v1, shared RBAC/ABAC
evaluation library.

**Failure case:** two admins editing the same policy concurrently —
needs optimistic locking (version field) or Saga-style compensating
actions, not silent last-write-wins.

## Suggested milestone breakdown
1. Policy Engine: CRUD + versioning
2. Optimistic locking on concurrent policy edits
3. Outbox pattern: Postgres → event → cache hydration
4. Config Distribution in-memory cache
5. Lease Manager: allocation
6. Lease Manager: expiry + reclamation
7. Forecast Service v1 (moving average baseline)
8. RBAC evaluation library
9. ABAC conditions layered on RBAC
