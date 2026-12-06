# arbiter/

Java 21 / Spring Boot 3 control plane. Strongly consistent (CP), PostgreSQL-backed (Flyway `V1`–`V5`), gRPC + REST/OAuth2. Never on Tollgate's request hot path.

| Module | Purpose |
|--------|---------|
| `common/` | Generated protobuf/gRPC contracts (`:common:generateProto`), domain models, shared exceptions, and internal port interfaces |
| `policy-engine/` | Tenant, route, and versioned rate-limit policy CRUD, evaluation matcher, SSRF protection, and transactional outbox |
| `lease-manager/` | Non-overlapping `quota_windows` (`V5`), row-locked idempotent `quota_leases`, epoch fencing, usage deduplication (`usage_dedup_keys`), quarantine (`failed_events`), and aggregation |
| `forecast-service/` | Statistical demand forecasting (SMA, SES, bounded trend) over `usage_aggregates` for bounded adaptive lease sizing |
| `rbac-abac/` | Spring Authorization Server RS256 OAuth2/JWKS, API client secret rotation, token revocation, RBAC & ABAC |
| `application/` | Runnable Spring Boot binary (`:application:bootJar`), Flyway migrations (`V1`–`V5`), mTLS `GatewayAuthServerInterceptor`, REST controllers, Actuator/Prometheus metrics, ArchUnit & PostgreSQL Testcontainers integration suite |

## Build & Verify

Requires JDK 21+. From `arbiter/`:

```powershell
.\gradlew.bat spotlessCheck test --no-daemon
.\gradlew.bat :application:bootJar --no-daemon
.\gradlew.bat :application:integrationTest --no-daemon   # Requires Docker Engine for Testcontainers PostgreSQL 16
```

```bash
./gradlew spotlessCheck test --no-daemon
./gradlew :application:bootJar --no-daemon
./gradlew :application:integrationTest --no-daemon       # Requires Docker Engine for Testcontainers PostgreSQL 16
```

See [docs/ARBITER_BUILD.md](../docs/ARBITER_BUILD.md) for module conventions and boundary rules.
