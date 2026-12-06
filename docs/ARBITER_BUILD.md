# Arbiter Build & Module Guide

Java 21 Gradle multi-module project for the Sentinel control plane (`Spring Boot 3.4.3`, PostgreSQL 16, Flyway `V1`–`V5`, gRPC/Protobuf, Spotless, ArchUnit, Testcontainers).

## Modules

| Gradle Project | Package Root | Purpose |
|---|---|---|
| `:common` | `com.sentinel.arbiter.common` | Buf-synced protobuf/gRPC Java stubs (`:common:generateProto`), shared domain enums/exceptions, internal ports |
| `:policy-engine` | `com.sentinel.arbiter.policyengine` | Tenant, route, and policy CRUD, versioning, SSRF checks, transactional outbox |
| `:lease-manager` | `com.sentinel.arbiter.leasemanager` | Non-overlapping quota windows, row-locked idempotent leasing, epoch fencing, usage deduplication & rollup |
| `:forecast-service` | `com.sentinel.arbiter.forecastservice` | Statistical demand forecasting & bounded adaptive lease sizing |
| `:rbac-abac` | `com.sentinel.arbiter.rbacabac` | OAuth2 RS256 JWK keys, API client credentials & rotation, RBAC/ABAC |
| `:application` | `com.sentinel.arbiter.app` | Executable Spring Boot service (`bootJar`), REST/gRPC servers, mTLS identity binding, Flyway, Actuator metrics, ArchUnit & integration tests |

## Prerequisites

- **JDK 21+**
- **Docker Engine** (only required for `:application:integrationTest`, which starts PostgreSQL 16 via Testcontainers)

## Commands

From `arbiter/`:

```powershell
.\gradlew.bat spotlessCheck test --no-daemon
.\gradlew.bat :application:bootJar --no-daemon
.\gradlew.bat :application:integrationTest --no-daemon
```

```bash
./gradlew spotlessCheck test --no-daemon
./gradlew :application:bootJar --no-daemon
./gradlew :application:integrationTest --no-daemon
```

Run a single module test suite:

```powershell
.\gradlew.bat :lease-manager:test --no-daemon
```

## Conventions

- **Java 21** toolchain enforced via Gradle toolchains (`build.gradle.kts`) and dependency catalog (`gradle/libs.versions.toml`).
- **Google Java Format** enforced via Spotless (`spotlessCheck` / `spotlessApply`).
- **Module isolation** enforced by `ArchitectureBoundaryTest` (ArchUnit): domain subprojects communicate exclusively through `:common` contracts and ports without cyclic or cross-service implementation imports.
- Keep `org.gradle.configuration-cache=false` in `gradle.properties` for Spotless compatibility.
