<div align="center">

# ◈ SENTINEL

### Distributed API Rate Limiting & Global Quota Management

**Local enforcement. Global consistency. Resilience under failure.**

A multi-tenant, distributed API gateway platform designed to enforce shared quotas across independent nodes without consulting a central database for every request.

[![Sentinel CI](https://github.com/lokeshreddygoli/sentinel/actions/workflows/ci.yml/badge.svg)](https://github.com/lokeshreddygoli/sentinel/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-E76F00?style=flat-square)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?style=flat-square&logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244C5A?style=flat-square)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)

**Designed and developed by [Lokesh Reddy](https://github.com/lokeshreddygoli) & [Tejaswini](https://github.com/Tejaswinikanaparthi)**

[Overview](#overview) · [Architecture](#architecture) · [Quick Start](#quick-start) · [Live Demo](#live-demo) · [Engineering Results](#engineering-results) · [Deployment & Rollback](#deployment-and-rollback) · [Documentation](#documentation)

</div>

---

## Overview

A conventional rate limiter can protect a single gateway. The harder problem begins when several gateways serve the same tenant: each instance must make a fast admission decision while respecting a **shared global quota**.

Sentinel tackles that challenge through a two-plane architecture. **Arbiter**, a Java control plane, manages policies and allocates quota transactionally. **Tollgate**, a Go data plane, enforces rate limits locally and borrows unused quota from peers when needed.

The objective is to keep database transactions outside the request hot path, prevent duplicate quota consumption, guarantee durable accounting across process crashes, and maintain predictable enforcement during retries, policy transitions, and network partitions.

| Challenge | Sentinel's approach |
| :--- | :--- |
| Independent gateways sharing one budget | Transactional quota windows (`FOR UPDATE`, non-overlapping constraints) and bounded leases |
| Low-latency request decisions | In-memory sharded token buckets, bounded JWT cache, and pre-indexed route/policy cache |
| Uneven distribution of traffic | SWIM gossip peer discovery, peer-to-peer quota loans, and adaptive forecast-bounded lease sizing |
| Duplicate messages and node restarts | Idempotency keys, replay tombstones, and monotonic node-epoch fencing |
| Control-plane unavailability | Conservative local enforcement with explicit failure semantics and standby allowances |
| Multi-tenant security | OAuth2/RS256 JWT, RBAC, ABAC, SSRF protection, and reloadable mTLS with SPIFFE/CN verification |
| Reliable usage accounting | True durable group-commit `fsync` WAL spool, RFC 8259 JSON serialization, fail-closed unhealthy storage checks, and PostgreSQL `unnest` deduplication |

> **Design principle:** Uncertain quota is never automatically treated as available capacity, critical `200` requests are never acknowledged until their usage record is durably synchronized to disk, and failed disk rollbacks mark storage unhealthy and fail closed (`503` + `/readyz` unready).

## Architecture

```mermaid
flowchart TB
    Client["API clients"] --> Gateway["Tollgate gateway cluster"]
    App["Application service"] --> Sidecar["Tollgate sidecar"]
    Gateway --> Upstream["Protected upstream API"]
    Sidecar --> Decision["Authorization decision"]
    Gateway <-->|"gRPC / mTLS: policies, leases, usage"| Arbiter["Arbiter control plane"]
    Sidecar <-->|"gRPC / mTLS"| Arbiter
    Gateway <-->|"SWIM gossip & mTLS quota loans"| Peers["Peer gateway instances"]
    Arbiter <-->|"ACID transactions"| DB[("PostgreSQL 16")]
    Gateway --> Metrics["Prometheus"]
    Sidecar --> Metrics
    Arbiter --> Metrics
    Metrics --> Dashboard["Grafana"]
    classDef plane fill:#17365d,stroke:#6495ed,color:#ffffff
    classDef data fill:#124c43,stroke:#36b5a0,color:#ffffff
    classDef storage fill:#514079,stroke:#a99ae4,color:#ffffff
    class Arbiter plane
    class Gateway,Sidecar,Peers data
    class DB storage
```

### Arbiter — Control plane (Java 21 / Spring Boot / PostgreSQL 16)

- Tenant, OAuth2 client, route, and versioned rate-limit policy management
- RS256 JWT issuance, JWKS key rotation, RBAC, and ABAC enforcement
- Transactional global quota allocation, lease renewal/release, and uncertain-lease reclamation
- Statistical demand forecasting (SMA/SES/trend) for adaptive lease sizing
- Idempotent usage ingestion (`usage_dedup_keys`), rollups (`usage_aggregates`), failed-event quarantine/replay, audit logs, and retention exports
- Durable PostgreSQL 16 storage and additive Flyway migrations (`V1`–`V5`)

### Tollgate — Data plane (Go 1.26 / Gateway & Sidecar)

- Reverse-proxy API gateway and standalone authorization sidecar (`/v1/authorize`)
- Sharded `0 B/op` token-bucket rate limiting and local quota accounting
- Peer discovery via SWIM gossip and controlled peer-to-peer quota borrowing (`PeerLoanService`)
- Bounded JWKS token cache, pre-indexed route/policy cache, replay tombstones, and epoch fencing
- True durable group-commit usage WAL (`fsync` before critical `200` ack, decoupled non-critical `429` buffering and `ioMu`-free checkpointing, fail-closed `503` + `/readyz` unready on persistence or rollback errors)

## Request Lifecycle & Quota Consistency

```mermaid
sequenceDiagram
    participant A as API Client
    participant T as Tollgate
    participant S as Durable WAL Spool
    participant C as Arbiter
    participant P as Peer Gateway
    participant U as Upstream API
    Note over T,C: Policies and quota leases synchronize via gRPC / mTLS
    A->>T: Authenticated API request
    T->>T: Verify JWT, revocation, tenant, route, policy, rate, storage health, and lease
    alt Local capacity available
        T->>S: Append critical usage record (group-commit write + fsync)
        S-->>T: Durable sync confirmed
        T->>U: Forward request
        U-->>T: Upstream response
        T-->>A: HTTP 200 + X-RateLimit-* headers
    else Local quota exhausted
        T-->>A: HTTP 429 (non-critical event buffered asynchronously)
        T->>P: Request peer loan asynchronously over mTLS
        P-->>T: Reserved loan or rejection
        T->>T: Validate and attach loan once (replay-protected)
    end
    T-->>C: Drain usage batches asynchronously & deduplicate in Postgres
```

### Enforcement modes & ledger invariant

| Mode | Semantics |
| :--- | :--- |
| `STRICT` | Enforces the configured global quota without intentional overspend ($B = Q$). |
| `BOUNDED_5` | Permits a documented global allowance of up to 5% beyond the base quota. |
| `BOUNDED_20` | Permits a documented global allowance of up to 20% beyond the base quota. |

The ledger's quota conservation invariant is:

```text
available_pool + active_leased + settled_consumed + uncertain_expired
                         = authorized_budget
```

Read the [quota correctness invariants](docs/architecture/QUOTA_CORRECTNESS_INVARIANTS.md), [loan lifecycle](docs/architecture/QUOTA_LIFECYCLE_AND_LOANS.md), and [authentication and threat model](docs/security/AUTHENTICATION_AND_THREAT_MODEL.md) for formal accounting rules, zero-trust controls, and failure boundaries.

## Technology

| Layer | Stack |
| :--- | :--- |
| Control plane | Java 21 · Spring Boot · Gradle · ArchUnit |
| Data plane | Go 1.26 · Go modules · sharded token bucket · SWIM gossip |
| Persistence | PostgreSQL 16 · Flyway (`V1`–`V5`) |
| Internal communication | gRPC · Protocol Buffers (`buf`) |
| Security | OAuth2 · RS256 JWT · RBAC/ABAC · mTLS (SPIFFE/CN) · OpenSSL |
| Observability | Prometheus · Grafana · W3C `traceparent` |
| Verification | JUnit 5 · Testcontainers · Go `-race` & fuzzing · k6 · Docker chaos |
| Delivery | Docker Compose (SHA-pinned base/infra images) · GitHub Actions · Gitleaks · Trivy · SPDX SBOM |

PostgreSQL is the authoritative quota ledger. No external message broker, distributed cache, or orchestration platform is required.

## Quick Start

### Prerequisites

- Git, Bash, Docker Engine, and Docker Compose
- `curl` and Python 3 for automated verification
- Java 21, Go 1.26, Buf, and `k6` for local source verification and load benchmarks
- OpenSSL for hardened mTLS deployment (`docker-compose.mtls.yml`)
- Linux or WSL2 (on a native Linux filesystem for POSIX `0400`/`0440` mTLS key permissions) is recommended for full verification and `-race`.

### 1. Clone and start

```bash
git clone https://github.com/lokeshreddygoli/sentinel.git
cd sentinel

docker info

# Deploy staged local dev cluster with unique immutable tag
SENTINEL_IMAGE_TAG=demo-$(date -u +%Y%m%d%H%M%S) \
ENABLE_SIDECAR=true bash scripts/deploy.sh
```

> The default Compose configuration uses development credentials for local testing only. For hardened mTLS deployment (`docker-compose.mtls.yml`), generate isolated node certificates (`scripts/generate-certs.sh`), provide non-default secrets, and specify an explicit immutable `SENTINEL_IMAGE_TAG` or digest reference; see [deployment and rollback](docs/operations/DEPLOYMENT_AND_ROLLBACK.md).

### 2. Service endpoints

| Service | Development endpoint |
| :--- | :--- |
| Arbiter API | [http://localhost:8080](http://localhost:8080) |
| Gateway 1 | [http://localhost:8081](http://localhost:8081) |
| Gateway 2 | [http://localhost:8082](http://localhost:8082) |
| Gateway 3 | [http://localhost:8083](http://localhost:8083) |
| Sidecar | [http://localhost:8092/readyz](http://localhost:8092/readyz) |
| Prometheus | [http://localhost:9095/targets](http://localhost:9095/targets) |
| Grafana | [http://localhost:3000](http://localhost:3000) |

## Live Demo

**Demonstrate a global quota of 3 across three independent gateways in one command:**

```bash
bash scripts/verify-vertical-slice.sh
```

The script provisions an isolated tenant, route, strict policy (`quotaLimit=3`), and OAuth2 client; mints a JWT; waits for lease allocation; sends requests across `tollgate-1`, `tollgate-2`, and `tollgate-3`; and asserts PostgreSQL `quota_windows` conservation (`0+3+0+0 == 3`).

| Request | Destination | Expected response |
| :--- | :--- | :--- |
| 1 | Gateway 1 | HTTP `200` |
| 2 | Gateway 2 | HTTP `200` |
| 3 | Gateway 3 | HTTP `200` |
| 4 | Gateway 1 | HTTP `429` — global quota exhausted |

### Operational walkthrough

1. Start the stack (`SENTINEL_IMAGE_TAG=demo-01 ENABLE_SIDECAR=true bash scripts/deploy.sh`).
2. Run `bash scripts/verify-vertical-slice.sh` to show live cross-gateway strict quota enforcement (`200/200/200/429`) and PostgreSQL conservation verification.
3. Open Prometheus ([http://localhost:9095/targets](http://localhost:9095/targets)) and Grafana ([http://localhost:3000](http://localhost:3000), **Sentinel Platform Overview**) to inspect live metrics.
4. On a disposable stack, run `bash tests/chaos/run-chaos-suite.sh` to demonstrate `SIGKILL` gateway crash recovery, Arbiter outage survival, PostgreSQL restart recovery, network partition healing, and delayed RPC resilience with zero quota over-allocation.
5. Tear down cleanly: `docker compose -f infra/docker-compose/docker-compose.yml --profile sidecar down -v`.

## Engineering Results

### Correctness, Durability & Chaos Evidence

| Verification milestone | Observed verified result |
| :--- | :--- |
| Static & contract checks | `scripts/verify-all.sh` passed (`verify-layout.sh` 21/21, `buf lint`, `spotlessCheck`, `go vet`, Compose dev & `--no-interpolate` mTLS config) |
| Java tests & PostgreSQL 16 integration | `./gradlew spotlessCheck test :application:integrationTest --rerun-tasks --no-daemon` passed against pinned `postgres:16-alpine@sha256:...` (`BUILD SUCCESSFUL`, `0` skipped) |
| Go tests, `-race` & fuzzing | All 10 tested Go packages passed `gofmt`, `go vet`, `go test -race -count=1` (`0` data races), plus `FuzzAppendEventJSON` (`21,572` execs in 5s, `0` failures) |
| Usage spool durability & fail-closed guarantees | Deterministic barrier group-commit test, `SIGKILL` `32`-record (`>8`) recovery test, RFC 8259 JSON round-trip suite, and failed rollback/truncation unhealthy fail-closed tests (`Enforcer` `503` + `/readyz` `503`) all passed under `-race` |
| Strict multi-gateway k6 test | `200` allowed / `400` denied against global limit `200` across `tollgate-1..3` (`0` errors) |
| PostgreSQL `quota_windows` conservation | Verified `available_pool + active_leased + settled_consumed + uncertain_expired == authorized_budget` across `verify-vertical-slice.sh` and all `10/10` database window rows |
| Container chaos suite | **5/5 experiments passed** (`SIGKILL tollgate-2` `22/30`, Arbiter outage `37/60`, Postgres restart `3/5`, `tollgate-3` partition `20/20`, Arbiter pause/unpause) |
| Immutable container & deploy/rollback guards | Dockerfiles and Compose infra images pinned by `@sha256:` digests; `deploy.sh` rejected mutable tags (`latest`, `main`), deployed `rel-20261206-01`, and verified running SHA-256 image identities |

### Verified Performance Metrics (With True Durable Group Commit)

In-memory Go `tokenbucket` microbenchmarks execute at **143.5–507.0 ns/op** with **0 B/op and 0 allocs/op**. With synchronous durable group-commit `fsync` enabled, `BenchmarkProxyAllow200WithSpool-12` runs at **824.5 µs/op** (`824,499 ns/op`, 4.3x faster than the pre-optimization baseline) and `BenchmarkProxyDeny429WithSpool-12` at **3.29 µs/op** (`3,290 ns/op`).

End-to-end k6 benchmarks (WSL2 12-thread laptop, CPU isolation `0-3`/`4-5`/`6-11`, direct container bridge IPs, real `fsync` on WSL2 `ext4.vhdx` volumes):

| Scenario | Threshold Result | Total Req/s | Allowed `200` Req/s | Denied `429` Req/s | Combined `p50` / `p95` / `p99` | Errors |
|---|---|---:|---:|---:|---|---:|
| `sustained.js` (`200/s`, `60s`, `BOUNDED_5`) | **PASSED** (`exit 0`, `p95<25ms`, `p99<75ms`) | 188.60 | 188.52 (`12,001`) | 0 (`0`) | `10.42` / `22.00` / `38.75` ms | 0 |
| `burst.js` (`50->500->50 VUs`, `45s`, `STRICT`) | **PASSED** (`exit 0`, `p99<120ms`, `429>0`) | 7,818.05 | 93.57 (`4,549` across 2 windows) | 7,724.38 (`375,539`) | `11.31` / `59.43` / `119.29` ms | 0 |
| `ramp.js` (`50->300 VUs`, `90s`, `BOUNDED_20`) | **PASSED** (`exit 0`, `p95<40ms`, `p99<100ms`) | 7,476.30 | 1,535.53 (`144,775`) | 5,940.71 (`560,109`) | `8.64` / `33.39` / `58.88` ms | 0 |
| `multi-gateway-hot-tenant.js` (`STRICT Q=200`) | **PASSED** (`exit 0`, `200<=200`, `429>=400`) | 204.97 | 67.76 (`200`) | 135.52 (`400`) | `4.78` / `49.35` / `116.34` ms | 0 |

[Full benchmark report](docs/testing/PERFORMANCE_BENCHMARK_REPORT.md) · [Testing and chaos report](docs/testing/TESTING_AND_CHAOS_REPORT.md)

## Deployment and Rollback

```bash
# Staged immutable deployment (candidate build -> digest check -> rolling restart -> health/digest verify)
SENTINEL_IMAGE_TAG=rel-20261206-01 ENABLE_SIDECAR=true bash scripts/deploy.sh

# Hardened mTLS deployment (on Linux ext4 after generating isolated certs)
sudo --preserve-env=SENTINEL_METRICS_PASSWORD bash scripts/generate-certs.sh infra/certificates/generated all
SENTINEL_IMAGE_TAG=rel-20261206-01 OVERRIDE_FILE=infra/docker-compose/docker-compose.mtls.yml ENABLE_SIDECAR=true bash scripts/deploy.sh

# Rollback to previous verified immutable release (or explicit ROLLBACK_TAG=...)
bash scripts/rollback.sh
```

- `deploy.sh` and `rollback.sh` (plus PowerShell counterparts) refuse mutable tags (`latest`, `dev`, `dev-local`, `main`, `master`, `edge`, `nightly`, `stable`, `canary`, `*-dev`, `*-local`), require version-based or SHA-based image references, reject overwriting an existing immutable tag with a different image digest, store secret-free (`--no-interpolate`) Compose snapshots with `0600`/`0700` permissions, and trigger automatic rollback if any rolling stage fails.
- `.github/workflows/release.yml` builds all 4 images, runs Trivy `CRITICAL,HIGH` scans before push, prevents immutable tag overwrites, verifies remote manifest digests vs `sha-<commit>`, generates SPDX SBOMs + `SHA256SUMS.txt`, and publishes the GitHub Release when a `v*.*.*` tag is pushed.

## Verification Commands

```bash
# Layout, Buf lint, Java unit tests, Go vet and Go tests
bash scripts/verify-all.sh

# Live PostgreSQL 16 Testcontainers integration
(cd arbiter && bash gradlew spotlessCheck test :application:integrationTest --rerun-tasks --no-daemon)

# Go concurrency, durability & fuzz verification
(cd tollgate && go test -race -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/... && go test -run='^$' -fuzz=FuzzAppendEventJSON -fuzztime=5s ./sidecar/usage)

# Microbenchmarks
(cd tollgate && go test -run='^$' -bench=. -benchmem ./tokenbucket/... ./gateway/proxy/...)

# Performance suite against a running local Compose stack
EVIDENCE_DIR=docs/testing/evidence bash tests/performance/run-perf-suite.sh
```

## Documentation

| Topic | Reference |
| :--- | :--- |
| Architecture & diagrams | [System architecture](docs/architecture/ARCHITECTURE.md) · [Component & sequence diagrams](docs/architecture/COMPONENT_AND_SEQUENCE_DIAGRAMS.md) |
| Quota correctness | [Quota invariants](docs/architecture/QUOTA_CORRECTNESS_INVARIANTS.md) · [Quota lifecycle & peer loans](docs/architecture/QUOTA_LIFECYCLE_AND_LOANS.md) |
| API contracts & schema | [REST API](docs/api/REST_API.md) · [gRPC & Protobuf API](docs/api/GRPC_PROTO_API.md) · [PostgreSQL schema](docs/database/DATABASE_SCHEMA.md) |
| Security & operations | [Authentication & threat model](docs/security/AUTHENTICATION_AND_THREAT_MODEL.md) · [Deployment & rollback](docs/operations/DEPLOYMENT_AND_ROLLBACK.md) · [Failure handling](docs/operations/FAILURE_HANDLING.md) · [Observability & SLOs](docs/operations/OBSERVABILITY_SLOS.md) |
| Build & layout | [Repository layout](docs/REPOSITORY_LAYOUT.md) · [Arbiter build guide](docs/ARBITER_BUILD.md) · [Local dev & troubleshooting](docs/operations/LOCAL_DEV_AND_TROUBLESHOOTING.md) |
| Verification & decisions | [Testing & chaos report](docs/testing/TESTING_AND_CHAOS_REPORT.md) · [Performance benchmark report](docs/testing/PERFORMANCE_BENCHMARK_REPORT.md) · [Architecture decision records](docs/adr/) |

[Complete documentation index →](docs/README.md)

## Release Status

All correctness, durability, security, chaos, and k6 performance verification gates pass locally on the current codebase; `v1.0.0` release automation (`.github/workflows/release.yml`, `scripts/deploy.{sh,ps1}`, `scripts/rollback.{sh,ps1}`) is hardened and ready. Release tag `v1.0.0` is prepared without publishing until explicitly authorized following a green `ci.yml` run on the final commit.

---

<div align="center">

### Built by Lokesh Reddy & Tejaswini

[GitHub @lokeshreddygoli](https://github.com/lokeshreddygoli) · [lokeshreddygoli2005@gmail.com](mailto:lokeshreddygoli2005@gmail.com)

[GitHub @kanaparthitejaswini](https://github.com/Tejaswinikanaparthi) · [kanaparthitejaswini02@gmail.com](mailto:kanaparthitejaswini02@gmail.com)


**Sentinel — Enforce locally. Account globally.**

</div>
