# Repository Layout

Sentinel is a monorepo combining **Arbiter** (Java 21 / Spring Boot 3 control plane) and **Tollgate** (Go 1.26 data plane) backed by shared protobuf contracts under `proto/`, PostgreSQL 16, OpenSSL PKI, Prometheus/Grafana, and Docker Compose.

## Top-level Map

| Path | Language / Tool | Role |
|---|---|---|
| `proto/` | `buf` | Shared gRPC & schema contracts (`common`, `policy`, `lease`, `usage`, `peer`) |
| `arbiter/` | Java 21 / Gradle | Control plane (`common`, `policy-engine`, `lease-manager`, `forecast-service`, `rbac-abac`, `application`) |
| `tollgate/` | Go 1.26 / `go.work` | Data plane (`gen`, `tokenbucket`, `gossip`, `sidecar`, `gateway`, `testserver`) |
| `infra/` | Compose / OpenSSL / Prom | `docker-compose/`, `certificates/`, and `monitoring/` |
| `tests/` | Bash / PowerShell / k6 | Docker Compose chaos scenarios (`chaos/`) and k6 load suites (`performance/`) |
| `scripts/` | Bash / PowerShell | Verification (`verify-all`, `verify-layout`), PKI (`generate-certs`), staged rollout & rollback (`deploy`, `rollback`), log correlation |
| `docs/` | Markdown / Mermaid | ADRs, architecture, invariants, APIs, schema, security, operations, and test reports |
| `.github/` | GitHub Actions | CI (`ci.yml`) and tagged release (`release.yml`) workflows |
| `prompts/` | Markdown | Reference milestone prompt templates |

## Build & Layout Verification

| Script | Purpose |
|---|---|
| `scripts/verify-all.{ps1,sh}` | Runs layout/guardrail check, `buf lint`, Arbiter `spotlessCheck` + unit tests, and Tollgate `go vet` + unit tests |
| `scripts/verify-layout.{ps1,sh}` | Verifies required monorepo directories and rejects forbidden removed stacks (`infra/helm`, `infra/terraform`, etc.) |
| `scripts/verify-arbiter-build.ps1` | Runs Arbiter Gradle `build --no-daemon` |

## Dependency Boundaries

Arbiter domain subprojects (`policy-engine`, `lease-manager`, `forecast-service`, `rbac-abac`) communicate solely through `:common` contracts and ports without cross-module implementation imports (enforced by `ArchitectureBoundaryTest`). Cross-plane communication uses generated code from `proto/`.

## Module Index

### Arbiter (`arbiter/`)

| Module | Responsibility |
|---|---|
| `common` | Protobuf Java/gRPC stubs and shared domain contracts/ports |
| `policy-engine` | Tenant, route, and versioned policy CRUD + transactional outbox |
| `lease-manager` | Non-overlapping `quota_windows`, row-locked `quota_leases`, epoch fencing, usage ingestion & dedup |
| `forecast-service` | Statistical demand forecasting over PostgreSQL `usage_aggregates` |
| `rbac-abac` | Spring Authorization Server OAuth2/JWKS, client rotation, RBAC & ABAC |
| `application` | Runnable Spring Boot app, Flyway `V1`–`V5`, REST/gRPC servers, mTLS interceptor, Actuator metrics |

### Tollgate (`tollgate/`)

| Module | Responsibility |
|---|---|
| `gen` | Buf-generated Go protobuf/gRPC packages |
| `tokenbucket` | Lock-sharded token bucket (`0 B/op`), finite lease ledger, borrowed-loan tombstones, shard bounds |
| `gossip` | SWIM membership (`hashicorp/memberlist`) and mTLS-authenticated peer loan protocol |
| `sidecar` | Shared policy cache, CA-pinned JWKS RS256 verifier, retry-stable control client, durable WAL spool & sidecar binary |
| `gateway` | TLS/HTTP edge reverse proxy with SSRF protection and Prometheus `/metrics` |
| `testserver` | Demo upstream HTTP server |
