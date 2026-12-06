# ADR-0001: Monorepo and Dual-Plane Architecture (Arbiter & Tollgate)

- **Status:** Accepted
- **Date:** 2026-12-04
- **Decision Makers:** Sentinel Engineering

## Context

Sentinel spans two distinct runtime domains: a strongly consistent control plane in Java 21 (Arbiter) and an ultra-low-latency enforcement data plane in Go (Tollgate). Keeping them in separate repositories with out-of-band contract releases risks schema drift between gRPC producers and consumers. Furthermore, deploying every internal Arbiter capability (policy engine, lease manager, forecasting, RBAC/ABAC) as separate microservices adds network latency, failure modes, and operational complexity without genuine scaling necessity.

## Decision

1. **Monorepo**: Keep `proto/`, `arbiter/`, `tollgate/`, `infra/`, `tests/`, and `docs/` in a single repository with unified CI and `buf` breaking-change validation.
2. **Dual-Plane Split**:
   - **Arbiter**: Single deployable modular Spring Boot 3 application composed of strictly bounded Gradle submodules (`common`, `policy-engine`, `lease-manager`, `forecast-service`, `rbac-abac`, `application`). Module isolation is enforced by Gradle dependencies and automated architecture boundary tests.
   - **Tollgate**: Go workspace (`gateway` and `sidecar` binaries sharing `tokenbucket`, `gossip`, and enforcement runtime packages).
3. **Hot-Path Isolation Invariant**: No incoming API request to Tollgate ever performs a synchronous network call to Arbiter, PostgreSQL, peer Tollgates, or an external identity provider.

## Consequences

### Positive
- Atomic cross-plane protobuf changes in single PRs with automated `buf` compatibility checks.
- Clean Java domain boundaries without microservice RPC serialization overhead or distributed transactions across control-plane modules.
- Sub-millisecond local enforcement latency in Tollgate independent of control-plane availability.

### Negative / Tradeoffs
- CI must run both JVM/Gradle and Go toolchains.
- Developers must respect Gradle module dependency boundaries (verified automatically in `application` tests).
