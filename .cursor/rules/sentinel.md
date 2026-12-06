# Sentinel Platform — Project Context

Reference this file across development and architecture reviews.

## System

Sentinel Platform is a distributed rate-limiting and quota management platform split into two planes:

- **Arbiter** (Java 21, Spring Boot) — the modular control plane (single deployable application with strict internal module boundaries). Owns tenant management, API route management, policy CRUD & versioning, transactional quota lease ledger, demand forecasting, RBAC/ABAC, OAuth2 Authorization Server, usage ingestion & aggregation, audit logging, and gRPC policy streaming. Backed solely by PostgreSQL + Flyway. Never sits on the request hot path.
- **Tollgate** (Go) — the data plane (`gateway` and `sidecar` binaries sharing the same core enforcement engine). Owns local token-bucket rate limiting, local quota lease accounting, local JWT/revocation verification, SWIM gossip membership, single-owner peer quota loan protocol, durable disk-backed usage spooling, and HTTP/HTTPS reverse proxy forwarding.

Consistency model:
- **Control Plane (Arbiter)**: CP (PostgreSQL ACID transactions, row-level locking, optimistic locking, monotonic epoch fencing).
- **Data Plane (Tollgate)**: AP within pre-authorized finite quota bounds. Strict mode (`STRICT`) guarantees total consumption across all gateways never exceeds $Q$. Bounded modes (`BOUNDED_5`, `BOUNDED_20`) never exceed $Q + \lfloor r \cdot Q \rfloor$ because all leases and standby allowances are allocated from PostgreSQL's single `authorized_budget` pool.

## Approved Technology Stack

- **Arbiter**: Java 21, Spring Boot 3, Spring MVC, Spring Security, Spring Authorization Server, Spring Validation, Spring Data JPA, JDBC (transaction-critical lease/usage paths), Flyway, Gradle (Kotlin DSL + Version Catalog), gRPC + Protobuf.
- **Tollgate**: Go 1.26, standard `net/http` & `httputil.ReverseProxy`, `sync`/`atomic` sharded token bucket + quota ledger, `hashicorp/memberlist` (SWIM membership), gRPC client & peer RPCs, durable local file spool.
- **Communication**: Protocol Buffers (`buf`), gRPC, TLS (external), mTLS (Tollgate <-> Arbiter, Tollgate <-> Tollgate), W3C `traceparent` + `X-Request-ID` propagation.
- **Storage**: PostgreSQL 16+ (sole external database; declarative range partitioning for `usage_events` and `audit_logs`, transactional outbox `outbox_events`, quarantine `failed_events`, `.jsonl.gz` cold exports).
- **Observability**: Prometheus, Grafana, structured JSON logging with secret redaction, SLI/SLO burn-rate alert rules.
- **Testing & Ops**: JUnit 5, Testcontainers (PostgreSQL), ArchUnit/module-boundary tests, `go test -race`, fuzz tests, benchmarks, k6, Docker Compose, deterministic Docker chaos scripts, GitHub Actions.

## Folder Structure

```text
proto/                   shared .proto contracts (buf-managed)
arbiter/
  common/                shared contracts, proto stubs, domain primitives
  policy-engine/         tenants, routes, policies, versioning, outbox
  lease-manager/         quota windows, atomic leases, fencing, usage ingestion
  forecast-service/      statistical forecasting & adaptive lease sizing
  rbac-abac/             OAuth2 Authorization Server, RBAC/ABAC evaluators, revocation
  application/           deployable Spring Boot app (REST, gRPC, Flyway, metrics, audit)
tollgate/
  gen/                   buf-generated Go protobuf/gRPC packages
  tokenbucket/           sharded token-bucket + finite lease credit ledger
  gossip/                SWIM membership + single-owner loan state machine
  sidecar/               shared enforcement runtime + standalone sidecar binary
  gateway/               HTTP/HTTPS reverse proxy binary
  testserver/            demo upstream HTTP server for Compose & E2E tests
infra/
  docker-compose/        PostgreSQL + Arbiter + 3 Tollgates + Upstream + Prometheus + Grafana
  monitoring/            Prometheus scrape/alerts + Grafana provisioning/dashboards
  certificates/          cert generation docs & scripts (no private keys in repo)
tests/                   integration, e2e, chaos, k6 performance suites
scripts/                 cross-platform build, cert, deploy, rollback, layout verification
docs/                    ADRs, architecture, invariants, API, security, operations, reports
```

## Non-Negotiable Correctness & Security Rules

1. **Hot-Path Invariant**: Zero synchronous network calls from Tollgate's request enforcement path to Arbiter, PostgreSQL, peer gateways, or external IdPs.
2. **Quota Conservation**: No token may be double-spent across gateways, peer loans, or node restarts. Expired/fenced unconfirmed capacity transitions to `EXPIRED_UNCERTAIN` and is never re-allocated within the same window.
3. **Rate Limit != Global Quota**: Local time-based token replenishment never mints global quota credits; both rate/burst and remaining lease capacity must be satisfied atomically.
4. **Loan Ownership**: Peer loans deduct capacity from the lender atomically before granting. Expired unreturned loans are never auto-reclaimed by the lender without an explicit fenced `ReturnLoan`.
5. **Usage Idempotency**: Usage events deduplicate by `(gateway_id, node_epoch, sequence_no)` — never by `(tenant, route, timestamp_bucket)`.
6. **Fail Closed on Security**: Missing/invalid/expired/revoked JWTs, mismatched tenant claims, invalid routes, or untrusted upstreams (SSRF protection) are rejected immediately. Secrets are never hardcoded or logged.
7. **Code Quality**: Google Java Format (Spotless), `gofmt`, no placeholder/stub methods, comprehensive automated tests.
