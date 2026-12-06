# Phase 4 — Core Platform

Reference `.cursor/rules/sentinel.md`.

**Objective:** Cross-cutting concerns every later phase depends on —
auth, tenant identity, gateway shell, config service — built once
correctly rather than bolted on per-service later.

**Key decisions:**
- Spring Authorization Server issuing tenant-scoped OAuth2
  client-credentials tokens; Tollgate validates JWTs locally (cached
  public key, no per-request call to Arbiter).
- Tenant ID is the sharding/partitioning key everywhere downstream
  (Postgres row-level, Cassandra partition key, token bucket map key)
  — decide now, retrofitting later is expensive.
- API Gateway (Tollgate's edge role) vs Config Service (Arbiter's
  policy-push role) are different components — define the contract
  boundary precisely here so later phases don't blur it.

**What gets built:** tenant domain model + migration, OAuth2
client-credentials flow end-to-end, JWT validation library shared by
Tollgate gateway and sidecar, first version of the policy `.proto`
schema.

**Interview question:** "Why client-credentials and not per-request API
keys?" — key rotation and revocation tradeoffs; plan for short TTLs +
a denylist cache, not naive stateless-forever tokens.

## Suggested milestone breakdown
1. Tenant domain model + Postgres migration
2. Spring Authorization Server setup
3. OAuth2 client-credentials flow (Arbiter side)
4. JWT validation library (shared Java/Go)
5. Tollgate sidecar JWT validation integration
6. Policy `.proto` schema v1
7. Token revocation / denylist cache
