# Phase 6 — Tollgate Data Plane

Reference `.cursor/rules/sentinel.md`.

**Objective:** The hot path itself — the highest-scrutiny phase, since
every claim in Phase 1's "no synchronous global call" promise gets
tested here.

**Key decisions:**
- Token bucket: lock-free where possible (atomic CAS loops over
  per-tenant buckets), sharded by tenant+route to avoid a single
  contended map.
- Loan protocol: a node nearing exhaustion asks gossip peers for spare
  capacity, TTL-bounded (~5s) — a loan that's never returned just
  expires, simpler failure semantics than an explicit release message.
- SWIM gossip: suspicion + confirmation phases before marking a peer
  dead (avoids false-positive eviction from one dropped UDP packet),
  configurable fanout for convergence-speed vs bandwidth.
- Overshoot bound exposed as a configurable policy parameter (strict /
  bounded-5% / bounded-20%) per tenant.

**What gets built:** token bucket core, SWIM membership + loan
protocol, gateway and sidecar binaries, config-stream client with
circuit breaker.

**Failure case to actually chaos-test:** network partition splits the
gossip mesh into two halves; each half keeps enforcing independently
using its own membership view, and reconciles (not double-counts) when
the partition heals.

## Suggested milestone breakdown
1. Token bucket core (single-tenant, in-memory)
2. Token bucket: atomic CAS, sharded by tenant+route
3. Token bucket: concurrency + benchmark tests
4. SWIM membership: suspicion/confirmation state machine
5. SWIM: configurable fanout
6. Loan protocol: request/grant, TTL expiry
7. Gateway binary (edge entrypoint)
8. Sidecar binary
9. Config-stream client with circuit breaker
10. Partition-split reconciliation logic
