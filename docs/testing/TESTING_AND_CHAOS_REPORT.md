# Testing & Chaos Engineering Report

Updated `2026-12-06` for Sentinel `1.0.0` release closure.

---

## 1. GitHub Actions CI & Local Automated Test Summary

### GitHub Actions Baseline (`ci.yml`)
- **Run ID `47599344668`** at commit `e7edb4b5f165db94519d3735b981e6baab2e7110`: **5 / 5 jobs `success`** (`layout-and-proto`, `security-scans`, `arbiter`, `tollgate`, `compose-e2e`).

### Arbiter (Java 21 / Gradle) — Unit, ArchUnit & MockMvc Tests (`PASSED`: `23 / 23`)
> **Verification Boundary:** These `23` tests run in JVM with Mockito doubles, `MockMvc`, and in-process gRPC (`InProcessServerBuilder`).

| Suite | Class | Count | Verified Behavior |
|---|---|---:|---|
| `:policy-engine` | `PolicyEngineServiceTest` | 4 | Tenant/route/policy CRUD, optimistic locking, transactional outbox emissions |
| `:policy-engine` | `RoutePolicyMatcherTest` | 1 | Route matching precedence, SSRF upstream validation |
| `:lease-manager` | `LeaseManagerServiceTest` | 7 | Strict/bounded window math, renew idempotency, reclamation, `effectiveFrom` guard, shrunk-duration window reuse |
| `:forecast-service` | `StatisticalForecastServiceTest` | 3 | SMA/SES/trend forecast accuracy, cold-start fallback, pool-bounded lease sizing |
| `:rbac-abac` | `RbacAbacServiceTest` | 3 | Role permissions, cross-tenant denial, ABAC quota ceiling/region constraints |
| `:application` | `ArchitectureBoundaryTest` | 1 | ArchUnit module dependency boundaries |
| `:application` | `ControlPlaneWebSecurityTest` | 1 | Controller Jakarta validation, trace correlation filter, RBAC denial (`MockMvc`) |
| `:application` | `ArbiterDefectRegressionTest` | 2 | `SecurityStartupValidator` & `GatewayAuthServerInterceptor` RPC identity binding |
| `:application` | `AdminOperationsAndIsolationTest` | 1 | Quarantine replay, retention archive + gzip streaming, JWK rotation, RBAC/ABAC, forecasting, cross-tenant 403 |

### Arbiter PostgreSQL 16 Integration (`:application:integrationTest`) — `PASSED` (`2 / 2`, post-edit)
- `VerticalSlicePostgresIntegrationTest` (`@Tag("integration")`, Testcontainers `postgres:16-alpine`):
  - Executed after the batched `UsageIngestionService` optimization (`./gradlew spotlessCheck test integrationTest --no-daemon`, `BUILD SUCCESSFUL`).
  - Verified Flyway `V1`–`V5`, concurrent `RenewLease` `FOR UPDATE` idempotency, `chk_quota_windows_no_overlap`, policy transitions, uncertain-loan settlement, epoch fencing, `usage_dedup_keys` + `usage_aggregates`, tenant isolation (`403`), audit logs, forecasting, and admin recovery.

### Tollgate (`Go 1.26.1` Linux + `-race`) — Executed Across All 6 Modules (`PASSED`, post-edit)
- `gofmt -w`, `go vet`, and `go test -race -count=1` across `tokenbucket`, `sidecar`, `gateway`, `gossip`, `testserver`, `gen` (`exit 0`, zero data races).
- `scripts/verify-all.sh`: `verify-layout.sh` (`23` required paths, `0` forbidden paths), `buf lint`, Arbiter `spotlessCheck` + `test`, Tollgate `go vet` + `go test`: **`PASSED` (`exit 0`)**.

---

## 2. Live Docker Compose, Chaos & PKI Verification (`PASSED`)

- **Live Dev Vertical Slice (`scripts/verify-vertical-slice.sh`, post-optimization `perf-bench-04`)**:
  - `3x200` across `tollgate-1..3`, `1x429`, Arbiter usage rollup (`allowed=3, denied>=1, cost=3`), and PostgreSQL `quota_windows` conservation (`0+3+0+0 == 3`): **`PASSED` (`exit 0`)**.
- **Live Chaos Suite (`tests/chaos/run-chaos-suite.sh`, post-optimization `perf-bench-04`, `exit 0`)**:
  1. Kill `tollgate-2` (`SIGKILL`) + Strict conservation: `Exp1 STRICT allowed=25 (limit=30)` — **`PASSED`**.
  2. Stop `arbiter` outage + `BOUNDED_20` conservation: `Exp2 BOUNDED_20 allowed=60 (budget=60)` — **`PASSED`**.
  3. Restart `postgres` + recovery: `Exp3 allowed=3 denied=5 (expected <= 5)` — **`PASSED`**.
  4. Network partition of `tollgate-3` + heal: `Exp4 partitioned STRICT allowed=20 (limit=20)` — **`PASSED`**.
  5. Pause/unpause `arbiter` (delayed RPCs): **`PASSED`**.
- **OpenSSL PKI & Compose Validation (post-edit on WSL2 Linux ext4 `/tmp/sentinel-mtls-certs`)**:
  - `docker compose config` (dev + `--no-interpolate` mTLS) valid; `generate-certs.sh` generated `ca-private/ca.key` (`0600` root-only), `tollgate-1` `tls.key` (`0440`, `10001:10001`), and `prometheus` `tls.key` + `metrics.password` (`0440`, `65534:65534`).
  - Note on WSL2 DrvFS (`/mnt/d`): DrvFS without Linux metadata mount cannot persist POSIX `0400`/`0440` modes on Windows-hosted paths, so live `docker-compose.mtls.yml` execution runs on native Linux ext4 (verified previously on `ci-mtls-v3` and in GitHub Actions `compose-e2e`).
- **Live Performance Suite (`tests/performance/run-perf-suite.sh`)**: All 4 k6 scenarios (`sustained.js`, `burst.js`, `ramp.js`, `multi-gateway-hot-tenant.js`) **`PASSED` (`exit 0`)**; see [PERFORMANCE_BENCHMARK_REPORT.md](PERFORMANCE_BENCHMARK_REPORT.md).
