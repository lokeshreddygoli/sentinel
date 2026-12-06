# Testing & Chaos Engineering Report

Updated `2026-12-06` following the final production-hardening pass (restoration of true durable group commit, post-durability verification, and release-readiness checks).

---

## 1. Automated Unit, Race, Static & Integration Suites (`PASSED`)

### Layout, Protobuf & Bootstrap (`scripts/verify-all.sh`) — `PASSED` (`exit 0`)
- `scripts/verify-layout.sh`: `23` required paths verified, `0` forbidden paths (`infra/helm`, `infra/terraform`, `infra/k8s`, `arbiter/kafka`, `arbiter/redis`).
- `buf lint`: Passed with zero lint warnings/errors.
- `gofmt -l`, `go vet`, and `go test -count=1` across all Tollgate Go modules: Passed (`exit 0`).

### Arbiter (Java 21 / Gradle) — `25 / 25 PASSED` (`0` failures, `0` errors, `0` skipped)
Executed fresh via `./gradlew spotlessCheck test :application:integrationTest --rerun-tasks --no-daemon`:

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
| `:application` | `AdminOperationsAndIsolationTest` | 1 | Quarantine replay, retention archive + gzip streaming, JWK rotation, RBAC/ABAC, forecasting, cross-tenant `403` |
| `:application` | `VerticalSlicePostgresIntegrationTest` (`@Tag("integration")`) | 2 | Live PostgreSQL 16 (`postgres:16-alpine` Testcontainers): Flyway `V1`–`V5`, concurrent `RenewLease` `FOR UPDATE`, `chk_quota_windows_no_overlap`, policy-version & window transitions, uncertain-loan settlement, epoch fencing, `usage_dedup_keys` + `usage_aggregates`, tenant isolation (`403`), audit logs, retention export, forecasting |

### Tollgate (`Go 1.26.1` Linux + `-race`) — `PASSED` (`exit 0`, zero data races)
Executed `gofmt -l`, `go vet`, and `go test -race -count=1` across all 6 Go modules (`tokenbucket`, `sidecar/{auth,cmd/sidecar,control,enforcer,policy,usage}`, `gateway/{cmd/gateway,proxy}`, `gossip`, `testserver`, `gen`):
- **Priority 0 Durability Regression Suite (`tollgate/sidecar/usage/spool_test.go`)**:
  - `TestAbruptProcessTerminationSurvivesMoreThanEightPendingAndDeduplicates`: Real subprocess killed via `Process.Kill()` (`SIGKILL`) immediately after acknowledging `32` (`> 8`) critical records without `Close()` or `FlushOnce()`, verifying all `32` survive on disk, recover on restart, deduplicate across duplicate deliveries, and resume strictly monotonic sequences (`33`).
  - `TestDurableGroupCommitBatchingAndSyncBeforeAck`: Verifies 24 concurrent workers x 8 critical appends (`192` total) coalesce into `< 192` `Sync()` calls and never return before `Sync()` completes.
  - `TestDiskWriteSyncCheckpointAndCloseErrorPropagation`: Fault-injected disk write (`ENOSPC`), concurrent batch `fsync` (`EIO` with clean file rollback and zero ghost records), checkpoint write, and `Close()` error propagation.
  - `TestDelayedNetworkDoesNotBlockDiskPersistenceAndShutdownPreservesCriticalRecords`: Verifies blocked `ReportUsageBatch` RPCs do not stall local durable writes, graceful shutdown flushes all records, and unreachable-Arbiter shutdown preserves all critical records on disk.
  - `TestCrashSafeCheckpointCorruptionAndEventIDAcks`, `TestInFlightEventsProtectedFromConcurrentEviction`, and `TestSpoolHandlesDiskErrorsCorruptCheckpointDuplicateAcksAndConcurrency`: Corrupt checkpoint/epoch rejection, torn-line quarantine, invalid-ack rejection, retryable backoff, in-flight eviction protection, compaction failure recovery.
- **Distributed Loan & mTLS Regression Suites (`tokenbucket`, `gossip`)**:
  - Verified concurrent loan borrowing, replay-protection tombstones (`TOMBSTONE_CAPACITY_EXCEEDED`, `TOMBSTONE_DUPLICATE`), peer mTLS identity binding, and zero-downtime peer mTLS certificate rotation (`TestPeerMTLSIdentityBindingImpersonationRejectionAndRotation`).

---

## 2. Live Docker Compose, Chaos, Rollback & Hardened mTLS Verification (`PASSED`)

1. **Live Dev Vertical Slice (`scripts/verify-vertical-slice.sh`)**:
   - `3x200` distributed across `tollgate-1..3`, `1x429`, Arbiter usage aggregates (`allowed=3, denied>=1, cost=3`), and PostgreSQL `quota_windows` conservation (`0+3+0+0 == 3`): **`PASSED` (`exit 0`)**.
2. **Live Container Chaos Suite (`tests/chaos/run-chaos-suite.sh`) — `5 / 5 PASSED` (`exit 0`)**:
   1. Kill `tollgate-2` (`SIGKILL`) + Strict conservation: `Exp1 STRICT allowed=30 (limit=30)` — **`PASSED`**.
   2. Stop `arbiter` outage + `BOUNDED_20` conservation: `Exp2 BOUNDED_20 allowed=60 (budget=60)` — **`PASSED`**.
   3. Restart `postgres` + recovery: `Exp3 allowed=4 denied=4 (expected <= 5)` — **`PASSED`**.
   4. Network partition of `tollgate-3` + heal: `Exp4 partitioned STRICT allowed=20 (limit=20)` — **`PASSED`**.
   5. Pause/unpause `arbiter` (delayed RPCs): **`PASSED`**.
3. **Staged Deployment, Immutable Tag Protection, Auto-Rollback & Manual Rollback E2E (`PASSED`)**:
   - Deployed `hardening-v3` (`ENABLE_SIDECAR=true`), transitioned forward to `hardening-v4` (`ENABLE_SIDECAR=false`, sidecar container removed), verified immutable-tag conflict (`hardening-conflict`) fails without mutating tag or `current.env`, verified partial rollout failure (`hardening-fail` on `tollgate-3`) triggers automatic rollback to `hardening-v4`, and verified manual rollback (`hardening-v4` -> `hardening-v3`) restores `tollgate-sidecar` and passes `verify-vertical-slice.sh` + Prometheus targets (`3/3` gateways + `arbiter` + `sidecar` UP).
4. **Hardened mTLS E2E + Live Certificate Rotation (`docker-compose.mtls.yml` on Linux ext4) — `PASSED`**:
   - Generated isolated OpenSSL PKI (`ca-private/ca.key` isolated, `spiffe://sentinel/...` SANs), validated `docker compose config --no-interpolate`, deployed `hardening-mtls-v1` with `ENABLE_SIDECAR=true`, passed HTTPS + mTLS `verify-vertical-slice.sh`, verified `5/5` Prometheus mTLS targets `up`, rotated `tollgate-1` certificate live (`serial=67AB999173DB803EDB4442D3B8A9388033B74940 -> 67AB999173DB803EDB4442D3B8A9388033B74945`) without restart, and passed post-rotation HTTPS + mTLS `verify-vertical-slice.sh`.
5. **Performance & Extended Sustained-Load Suite (`tests/performance/`)**:
   - See [PERFORMANCE_BENCHMARK_REPORT.md](PERFORMANCE_BENCHMARK_REPORT.md) for full post-durability results (`ramp.js`, `multi-gateway-hot-tenant.js`, and 180s extended sustained `PASSED`; `sustained.js` 60s `p95=34.54 ms` and `burst.js` `p99=228.17 ms` recorded honestly under single-host WSL2 VHDX `fsync` + 500-VU contention).

---

## 3. Security Scanning & CI Boundary

- Local workstation does not have `trivy` or `gitleaks` installed locally; both `gitleaks` and `trivy` (`CRITICAL,HIGH`, `exit-code: "1"`) execute in GitHub Actions `ci.yml` (`security-scans` job), and `release.yml` performs pre-publication Trivy image scans + SPDX SBOM + SHA-256 digest verification on release tags.
- Baseline CI run [`47599344668`](https://github.com/lokeshreddygoli/sentinel/actions/runs/47599344668) (`e7edb4b`) passed 5/5 jobs; the final commit must pass `ci.yml` after push, and `v1.0.0` release tagging remains gated on explicit user authorization.
