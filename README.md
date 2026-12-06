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

[Overview](#overview) · [Architecture](#architecture) · [Quick Start](#quick-start) · [Live Demo](#live-demo) · [Engineering Results](#engineering-results) · [Documentation](#documentation)

</div>

---

## Overview

A conventional rate limiter can protect a single gateway. The harder problem begins when several gateways serve the same tenant: each instance must make a fast admission decision while respecting a **shared global quota**.

Sentinel tackles that challenge through a two-plane architecture. **Arbiter**, a Java control plane, manages policies and allocates quota transactionally. **Tollgate**, a Go data plane, enforces rate limits locally and borrows unused quota from peers when needed.

The objective is to keep database transactions outside the request hot path, prevent duplicate quota consumption, and maintain predictable enforcement during retries, crashes, policy changes, and network partitions.

| Challenge | Sentinel's approach |
| :--- | :--- |
| Independent gateways sharing one budget | Transactional quota windows and bounded leases |
| Low-latency request decisions | In-memory token buckets and cached policies |
| Uneven distribution of traffic | Peer-to-peer quota loans and adaptive lease sizing |
| Duplicate messages and node restarts | Idempotency, replay tombstones and node-epoch fencing |
| Control-plane unavailability | Conservative local enforcement with explicit failure semantics |
| Multi-tenant security | JWT, RBAC, ABAC and mutually authenticated service communication |
| Reliable accounting | Durable usage spool, retries and PostgreSQL deduplication |

> **Design principle:** Uncertain quota is never automatically treated as available capacity. Correctness takes priority over recovering credits whose consumption cannot be established safely.

## Architecture

```mermaid
flowchart TB
    Client["API clients"] --> Gateway["Tollgate gateway cluster"]
    App["Application service"] --> Sidecar["Tollgate sidecar"]
    Gateway --> Upstream["Protected upstream API"]
    Sidecar --> Decision["Authorization decision"]
    Gateway <-->|"gRPC / mTLS: policies, leases, usage"| Arbiter["Arbiter control plane"]
    Sidecar <-->|"gRPC / mTLS"| Arbiter
    Gateway <-->|"Gossip and quota loans"| Peers["Peer gateway instances"]
    Arbiter <-->|"ACID transactions"| DB[("PostgreSQL")]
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

### Arbiter — Control plane

- Tenant, client, route and policy management
- OAuth2 client credentials, JWT issuance and authorization
- Transactional global quota allocation, lease lifecycle and versioned policies
- Demand forecasting, adaptive lease sizing, usage analytics and audit logs
- Durable PostgreSQL storage and Flyway migrations

### Tollgate — Data plane

- API gateway and sidecar enforcement modes
- Sharded token-bucket rate limiting and local quota accounting
- Peer discovery through gossip and controlled quota borrowing
- Policy caching, synchronization, replay protection and epoch fencing
- Durable usage reporting, proxying, secure transport and metrics

## How distributed quota enforcement works

```mermaid
sequenceDiagram
    participant A as API Client
    participant T as Tollgate
    participant C as Arbiter
    participant P as Peer Gateway
    participant U as Upstream API
    Note over T,C: Policies and quota leases synchronize via gRPC
    A->>T: Authenticated API request
    T->>T: Validate token, policy, rate and remaining quota
    alt Local capacity available
        T->>U: Forward request
        U-->>T: Response
        T-->>A: Upstream response
    else Local quota exhausted
        T-->>A: HTTP 429 if request cannot be admitted
        T->>P: Request additional quota asynchronously
        P-->>T: Reserved loan or rejection
        T->>T: Validate and attach eligible loan once
    end
    T-->>C: Report usage asynchronously
```

### Enforcement modes

| Mode | Semantics |
| :--- | :--- |
| `STRICT` | Enforces the configured global quota without intentional overspend. |
| `BOUNDED_5` | Permits a documented global allowance of up to 5% beyond the base quota. |
| `BOUNDED_20` | Permits a documented global allowance of up to 20% beyond the base quota. |

The ledger's quota conservation invariant is:

```text
available_pool + active_leased + settled_consumed + uncertain_expired
                         = authorized_budget
```

Read the [quota correctness invariants](docs/architecture/QUOTA_CORRECTNESS_INVARIANTS.md) and [loan lifecycle](docs/architecture/QUOTA_LIFECYCLE_AND_LOANS.md) for accounting rules, policy transitions and failure boundaries.

## Technology

| Layer | Stack |
| :--- | :--- |
| Control plane | Java 21 · Spring Boot · Gradle |
| Data plane | Go 1.26 · Go modules · token bucket · gossip |
| Persistence | PostgreSQL 16 · Flyway |
| Internal communication | gRPC · Protocol Buffers |
| Security | OAuth2 · JWT · RBAC/ABAC · mTLS · OpenSSL |
| Observability | Prometheus · Grafana |
| Verification | JUnit · Testcontainers · Go race detector · k6 |
| Delivery | Docker Compose · GitHub Actions · Gitleaks · Trivy |

PostgreSQL is the authoritative quota ledger. No additional message broker, distributed cache or orchestration platform is required for the reference deployment.

## Quick Start

### Prerequisites

- Git, Bash, Docker Engine and Docker Compose
- curl and Python 3 for the automated API demonstration
- Java 21, Go 1.26 and Buf for local source verification
- OpenSSL for the hardened mTLS deployment
- A Linux or WSL2 environment is recommended for full verification and the Go race detector.

### 1. Clone and start

```bash
git clone https://github.com/lokeshreddygoli/sentinel.git
cd sentinel

docker info

# Use a unique release tag for each new build.
SENTINEL_IMAGE_TAG=demo-$(date -u +%Y%m%d%H%M%S) \
ENABLE_SIDECAR=true bash scripts/deploy.sh
```

The staged deployment starts PostgreSQL, Arbiter, three Tollgate gateways, an optional sidecar, a test upstream API, Prometheus and Grafana.

> The default Compose configuration is for local development. Do not expose its development credentials or unencrypted endpoints publicly. Configure the hardened profile using the [security](docs/security/AUTHENTICATION_AND_THREAT_MODEL.md) and [deployment](docs/operations/DEPLOYMENT_AND_ROLLBACK.md) guides.

### 2. Open the service endpoints

| Service | Development endpoint |
| :--- | :--- |
| Arbiter API | [http://localhost:8080](http://localhost:8080) |
| Gateway 1 | [http://localhost:8081](http://localhost:8081) |
| Gateway 2 | [http://localhost:8082](http://localhost:8082) |
| Gateway 3 | [http://localhost:8083](http://localhost:8083) |
| Sidecar | [http://localhost:8092/readyz](http://localhost:8092/readyz) |
| Prometheus | [http://localhost:9095/targets](http://localhost:9095/targets) |
| Grafana | [http://localhost:3000](http://localhost:3000) |

Grafana provisions the **Sentinel Platform Overview** dashboard. Local credentials and configuration are defined in the [Compose configuration](infra/docker-compose/docker-compose.yml); change development credentials before any non-local use.

## Live Demo

**Demonstrate a global quota across three independent gateways in one command:**

```bash
bash scripts/verify-vertical-slice.sh
```

The demonstration creates an isolated tenant, route, policy and API client; obtains a token; waits for lease allocation; distributes the permitted requests across the three gateways; and validates PostgreSQL accounting.

| Request | Destination | Expected response |
| :--- | :--- | :--- |
| 1 | Gateway 1 | HTTP 200 |
| 2 | Gateway 2 | HTTP 200 |
| 3 | Gateway 3 | HTTP 200 |
| 4 | Gateway 1 | HTTP 429 — global quota exhausted |

The script also verifies the usage aggregates and quota conservation against PostgreSQL. This is a real functional test, not a simulated dashboard.

**For interview demonstrations:** show the four request outcomes, the Grafana dashboard, the Prometheus targets and the passing CI workflow. On a disposable development stack, run `bash tests/chaos/run-chaos-suite.sh` to demonstrate failure and recovery; it deliberately disrupts containers and requires curl and jq.

To stop the local development stack without deleting persisted volumes:

```bash
docker compose -f infra/docker-compose/docker-compose.yml --profile sidecar down
```

## Engineering Results

| Verification milestone | Recorded result |
| :--- | :--- |
| Java tests | 25/25, including two live PostgreSQL integration tests |
| Go tests | 43 reported passing test cases/suites; race detector passed |
| Strict multi-gateway test | 192 allowed requests against a global limit of 200 |
| Quota ledger check | 19 inspected quota windows; zero accounting mismatches |
| Resilience | Five container chaos experiments completed successfully |
| Monitoring | 5/5 Prometheus targets healthy in development and mTLS |
| Remote CI | [5/5 jobs passed](https://github.com/lokeshreddygoli/sentinel/actions/runs/47599344668) at commit `e7edb4b` |

Results are recorded from the project's WSL2 runtime acceptance and CI reports. They describe the tested scenarios, not a universal availability or correctness guarantee.

### Performance measurements

The in-memory Go token-bucket benchmarks reported **142.8–405.6 ns/op** with **0 B/op and 0 allocs/op**. These are internal microbenchmarks, not HTTP throughput.

| k6 workload | HTTP requests/s | P95 | P99 | Threshold result |
| :--- | ---: | ---: | ---: | :--- |
| Sustained | 188.56 | 61.76 ms | 111.32 ms | Latency failed |
| Burst | 2,179.02 | 418.82 ms | 650.95 ms | Latency failed |
| Ramp | 194.38 | 1,250 ms | — | Latency failed |
| Multi-gateway hot tenant | 151.63 | 418.79 ms | — | Configured checks passed |

Burst throughput includes HTTP 429 responses: 2,350 requests were allowed and 104,136 were rate-limited in the reported burst run. The load tests shared a WSL2 laptop with the container stack; the latency findings warrant controlled profiling rather than attributing them solely to the environment.

[Full benchmark report](docs/testing/PERFORMANCE_BENCHMARK_REPORT.md) · [Testing and chaos report](docs/testing/TESTING_AND_CHAOS_REPORT.md)

## Build, test and inspect

```bash
# Layout, Buf lint, Java unit tests, Go vet and Go tests
bash scripts/verify-all.sh

# Live PostgreSQL integration (Docker required)
(cd arbiter && bash gradlew :application:integrationTest --no-daemon)

# Go concurrency verification (CGO-compatible Linux toolchain)
(cd tollgate && go test -race -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...)

# Token-bucket microbenchmarks
(cd tollgate && go test -run='^$' -bench=. -benchmem ./tokenbucket/...)

# Load testing against a running local development stack
k6 run tests/performance/multi-gateway-hot-tenant.js
```

For Windows PowerShell, use `.\scripts\verify-all.ps1`. See [local development and troubleshooting](docs/operations/LOCAL_DEV_AND_TROUBLESHOOTING.md) for the complete setup.

## Repository structure

```text
sentinel/
├── arbiter/       Java control plane and persistence modules
├── tollgate/      Go gateways, sidecar, token bucket, gossip and test server
├── proto/         Shared gRPC / Protobuf contracts
├── infra/         Compose, certificate infrastructure and monitoring
├── tests/         Load and container chaos scenarios
├── scripts/       Verification, deployment, rollback and diagnostics
├── docs/          Architecture, APIs, invariants and test evidence
└── .github/      CI and release workflows
```

## Documentation

| Topic | Reference |
| :--- | :--- |
| System design | [Architecture](docs/architecture/ARCHITECTURE.md) |
| API contracts | [REST API](docs/api/REST_API.md) · [gRPC API](docs/api/GRPC_PROTO_API.md) |
| Database and quota ledger | [Schema](docs/database/DATABASE_SCHEMA.md) · [Correctness invariants](docs/architecture/QUOTA_CORRECTNESS_INVARIANTS.md) |
| Quota borrowing | [Loan lifecycle](docs/architecture/QUOTA_LIFECYCLE_AND_LOANS.md) |
| Security | [Authentication and threat model](docs/security/AUTHENTICATION_AND_THREAT_MODEL.md) |
| Operations | [Deployment and rollback](docs/operations/DEPLOYMENT_AND_ROLLBACK.md) · [Failure handling](docs/operations/FAILURE_HANDLING.md) |
| Metrics | [Observability and SLOs](docs/operations/OBSERVABILITY_SLOS.md) |
| Feature coverage | [43-capability traceability matrix](docs/FEATURE_TRACEABILITY_MATRIX.md) |
| Decision history | [Architecture decision records](docs/adr/) |

[Complete documentation index →](docs/README.md)

## Release status

Sentinel is a functional **release candidate**, with reported live development and hardened mTLS acceptance, PostgreSQL integration, and successful remote CI. Published-image release verification and the three outstanding HTTP latency thresholds remain open. The project does not claim production certification or an unrestricted throughput guarantee.

---

<div align="center">

### Built by Lokesh Reddy & Tejaswini

Computer Science undergraduate · VIT-AP

Distributed systems · Backend engineering · System design

[GitHub @lokeshreddygoli](https://github.com/lokeshreddygoli) · [lokeshreddygoli2005@gmail.com](mailto:lokeshreddygoli2005@gmail.com)

[GitHub @kanaparthitejaswini](https://github.com/Tejaswinikanaparthi) · [kanaparthitejaswini02@gmail.com](mailto:kanaparthitejaswini02@gmail.com)


**Sentinel — Enforce locally. Account globally.**

</div>
