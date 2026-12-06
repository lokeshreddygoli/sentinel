# Testing & Chaos Engineering Report

Updated `2026-12-06` with live WSL2 Ubuntu 24.04 + Docker Engine `29.10.1` acceptance results.

---

## 1. Automated Test Summary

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

### Arbiter PostgreSQL 16 Integration (`:application:integrationTest`) — `PASSED` (`2 / 2`)
- `VerticalSlicePostgresIntegrationTest` (`@Tag("integration")`, Testcontainers `postgres:16-alpine` / PostgreSQL `16.16`):
  - Flyway migrations `V1`–`V5` applied cleanly (`0.445s`).
  - Verified concurrent `RenewLease` `FOR UPDATE` idempotency, `chk_quota_windows_no_overlap`, policy transition (`BOUNDED_20 -> STRICT`), standby/uncertain-loan release settlement, epoch fencing, usage deduplication (`usage_dedup_keys`), tenant isolation (`403`), audit logs, forecasting, and admin recovery (`2 / 2` tests `PASSED`, `0` failures, `0` skipped).

### Tollgate (`Go 1.26.1` Linux + `-race`) — Executed Across All 6 Modules (`PASSED`: `43 / 43`, `0` data races)
- `gofmt -l` clean, `go vet` clean, `go test -race -count=1` across `tokenbucket`, `sidecar`, `gateway`, `gossip`, `testserver`, `gen` (`exit 0`, zero data races).

---

## 2. Live Docker Compose Chaos, Dev/mTLS Stack, Bootstrap & Deploy/Rollback (`PASSED`)

- **Clean ZIP / Linux Bootstrap**: `chmod 644` stripped-permission test followed by `bash scripts/verify-all.sh` (`exit 0`, restored `+x` bits), `CR_HITS=0`, `bash -n` on all `.sh` scripts, `buf lint`, and Compose config validation: **`PASSED`**.
- **Live Dev Compose (`rel-dev-01`, `ENABLE_SIDECAR=true`)**: `verify-vertical-slice.sh` (`3x200`, `1x429`, `0+3+0+0 == 3`), live `tollgate-sidecar` (`/healthz`, `/readyz`, `/v1/authorize`, `/metrics`), `STRICT`/`BOUNDED_5`/`BOUNDED_20`, live peer borrowing (`tollgate-3` initial `4 -> 10/30`), live `StreamPolicies` update (`v0 -> v1`, quota `3 -> 8`), tenant isolation (`403`), SSRF guard, RBAC+ABAC `max_quota_ceiling` (`403`), secret rotation, Prometheus `5/5` targets `UP` + `7` alert rules, Grafana datasource + dashboard, and PostgreSQL (`dedup_keys=377`, `aggregates=21`, `19` `quota_windows` rows with `0` mismatches): **`PASSED`**.
- **Live Hardened mTLS Compose (`ci-mtls-v3`, `ENABLE_SIDECAR=true`)**: OpenSSL PKI (`440`/`400`, `10001:10001` & `65534:65534`, unprivileged `test ! -r`), HTTPS/CA-pinned `verify-vertical-slice.sh`, Prometheus mTLS+BasicAuth scraping (`5/5` targets `UP`), negative unauthenticated `/actuator/prometheus` (`401`), and client-cert-less TLS rejection on `:9101` & `:8092`: **`PASSED`**.
- **Live Chaos Suite (`tests/chaos/run-chaos-suite.sh`, `exit 0`)**:
  1. Kill `tollgate-2` (`SIGKILL`) + Strict conservation: `Exp1 STRICT allowed=30 (limit=30)` — **`PASSED`**.
  2. Stop `arbiter` outage + `BOUNDED_20` conservation: `Exp2 BOUNDED_20 allowed=60 (budget=60)` — **`PASSED`**.
  3. Restart `postgres` + recovery: `Exp3 allowed=2 denied=6 (expected <= 5)` — **`PASSED`**.
  4. Network partition of `tollgate-3` + heal: `Exp4 partitioned STRICT allowed=20 (limit=20)` — **`PASSED`**.
  5. Pause/unpause `arbiter` (delayed RPCs): **`PASSED`**.
- **Staged Deploy, Sidecar Transitions, Conflict & Rollback**: `ci-v1` (off) -> `ci-v2` (sidecar on) -> `ci-v3` (sidecar off, older sidecar removed) -> `ci-conflict` (immutable tag rejected) -> `ci-fail` (partial rollout auto-rollback to `ci-v3`) -> manual rollback (`ci-v3 -> ci-v2 -> ci-v1`): **`PASSED` (`exit 0`)**.
- **GitHub Actions Runner (`.github/workflows/{ci,release}.yml`)**: `NOT EXECUTED` on a remote GitHub-hosted runner (no `.git` repo/remote in extracted archive); all local `ci.yml` steps executed in WSL2.
