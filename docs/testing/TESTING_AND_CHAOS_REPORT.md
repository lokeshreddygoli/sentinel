# Testing & Chaos Engineering Report

Updated `2026-12-06` following the final engineering, durability, image-immutability, and latency-resolution verification pass.

---

## 1. Automated Unit, Race, Fuzz, Static & Integration Suites (`PASSED`)

### Layout, Protobuf & Bootstrap (`scripts/verify-all.sh`) — `PASSED` (`exit 0`)
- `scripts/verify-layout.sh`: `21` required paths verified, `0` forbidden paths (`infra/helm`, `infra/terraform`, `infra/k8s`, `arbiter/kafka`, `arbiter/redis`).
- `buf lint`: Passed with zero lint warnings/errors.
- `docker compose config` (dev and `--no-interpolate` mTLS): Passed.

### Arbiter (`Java 21 / Gradle`) — `PASSED` (`BUILD SUCCESSFUL`)
Executed fresh via `./gradlew spotlessCheck test :application:integrationTest --rerun-tasks --no-daemon`:
- **`:policy-engine`**: `PolicyEngineServiceTest`, `RoutePolicyMatcherTest` — tenant/route/policy CRUD, optimistic locking, transactional outbox emissions, route precedence, SSRF upstream validation.
- **`:lease-manager`**: `LeaseManagerServiceTest` — strict/bounded window math, renew idempotency, reclamation, `effectiveFrom` guard, shrunk-duration window reuse.
- **`:forecast-service`**: `StatisticalForecastServiceTest` — SMA/SES/trend forecast accuracy, cold-start fallback, pool-bounded lease sizing.
- **`:rbac-abac`**: `RbacAbacServiceTest` — role permissions, cross-tenant denial, ABAC quota ceiling/region constraints.
- **`:application`**: `ArchitectureBoundaryTest` (ArchUnit), `ControlPlaneWebSecurityTest`, `ArbiterDefectRegressionTest`, `AdminOperationsAndIsolationTest`, and `VerticalSlicePostgresIntegrationTest` (`@Tag("integration")`, pinned `postgres:16-alpine@sha256:f2f98726820d0342055351c6e9d36e705f5bfffb3dd53ff556325114b08afb6d` via Testcontainers).

### Tollgate (`Go 1.26.1` Linux + `-race` + Fuzz) — `PASSED` (`exit 0`, zero data races)
Executed `gofmt -l`, `go vet`, `go test -race -count=1`, and `go test -run=^$ -fuzz=FuzzAppendEventJSON -fuzztime=5s` across all Go modules (`tokenbucket`, `sidecar/{auth,cmd/sidecar,control,enforcer,policy,usage}`, `gateway/{cmd/gateway,proxy}`, `gossip`, `testserver`, `gen`):
- **`appendEventJSON` Serialization & Fuzzing (`tollgate/sidecar/usage/spool_test.go`)**:
  - `TestAppendEventJSONRoundTripAllSupportedInputs`: Verified RFC 8259 JSON validity, `encoding/json` output parity, and full `EventRecord` round-tripping across control characters (`\x00`, `\a`, `\b`, `\f`, `\n`, `\r`, `\t`, `\v`, `\x1b`, `\x1f`), quotes, slashes, `<>&`, Unicode line separators (`\u2028`, `\u2029`), emojis, invalid UTF-8 sequences, timezone offsets, and out-of-range year rejection.
  - `FuzzAppendEventJSON`: Executed `21,572` fuzz executions (`4,611/sec`) across 12 workers in 5s with zero failures.
- **Deterministic Group Commit & Crash Durability (`tollgate/sidecar/usage/spool_test.go`)**:
  - `TestDurableGroupCommitBatchingAndSyncBeforeAck`: Uses deterministic channel synchronization barriers (`syncEntered`, `syncRelease`, `ackedCh`) proving zero records can be acknowledged after `Write()` before `Sync()` completes, while 24 concurrent callers coalesce into a single group-commit `Write()` + `Sync()` cycle.
  - `TestAbruptProcessTerminationSurvivesMoreThanEightPendingAndDeduplicates`: Real subprocess killed via `Process.Kill()` (`SIGKILL`) after acknowledging `32` (`> 8`) critical records without `Close()` or `FlushOnce()`, verifying full disk recovery, duplicate delivery deduplication, and monotonic sequence resumption.
  - `TestFailedRollbackTruncationMarksStorageUnhealthyAndFailsClosed`: Injects concurrent `Sync()` + rollback `Truncate()` failures, proving error propagation, unhealthy storage marking (`Healthy() == false`), and fail-closed `ErrSpoolUnhealthy` enforcement across `Append`, `SyncIfDirty`, `Close`, `Enforcer.Authorize` (`503 USAGE_PERSISTENCE_FAILED`), and `/readyz` (`503 NOT_READY`).
  - `TestNonCriticalEventsDoNotBlockBehindCriticalFsync`: Verifies non-critical `429` appends complete immediately while a critical `fsync` is blocked, and flush cleanly via `SyncIfDirty`.
  - `TestDiskWriteSyncCheckpointAndCloseErrorPropagation`, `TestDelayedNetworkDoesNotBlockDiskPersistenceAndShutdownPreservesCriticalRecords`, `TestCrashSafeCheckpointCorruptionAndEventIDAcks`, `TestInFlightEventsProtectedFromConcurrentEviction`, and `TestSpoolHandlesDiskErrorsCorruptCheckpointDuplicateAcksAndConcurrency`: All passed under `-race`.
- **Distributed Loan & mTLS Regression Suites (`tokenbucket`, `gossip`)**:
  - Verified concurrent loan borrowing, replay-protection tombstones, peer mTLS identity binding, and zero-downtime certificate rotation (`TestPeerMTLSIdentityBindingImpersonationRejectionAndRotation`).

---

## 2. Live Docker Compose, Chaos & Performance Verification (`PASSED`)

1. **Immutable Release Deployment & Vertical Slice (`scripts/deploy.sh`, `scripts/verify-vertical-slice.sh`)**:
   - Verified `deploy.sh` rejects mutable tags (`latest`, `main`) and deployed `rel-20261206-01` (`ENABLE_SIDECAR=true`) with SHA-256 container image identity checks across `upstream`, `arbiter`, `tollgate-1..3`, and `tollgate-sidecar`.
   - `scripts/verify-vertical-slice.sh` passed (`3x200`, `1x429`, Arbiter usage aggregates `allowed=3, denied>=1, cost=3`, PostgreSQL `quota_windows` conservation `0+3+0+0 == 3`).
2. **Live Container Chaos Suite (`tests/chaos/run-chaos-suite.sh`) — `5 / 5 PASSED` (`exit 0`)**:
   1. Kill `tollgate-2` (`SIGKILL`) + Strict conservation: `Exp1 STRICT allowed=22 (limit=30)` — **`PASSED`**.
   2. Stop `arbiter` outage + `BOUNDED_20` conservation: `Exp2 BOUNDED_20 allowed=37 (budget=60)` — **`PASSED`**.
   3. Restart `postgres` + recovery: `Exp3 allowed=3 denied=5 (expected <= 5)` — **`PASSED`**.
   4. Network partition of `tollgate-3` + heal: `Exp4 partitioned STRICT allowed=20 (limit=20)` — **`PASSED`**.
   5. Pause/unpause `arbiter` (delayed RPCs): **`PASSED`**.
3. **k6 Performance Acceptance Suite (`tests/performance/run-perf-suite.sh`) — `4 / 4 PASSED` (`exit 0`)**:
   - All four scenarios (`sustained.js`, `burst.js`, `ramp.js`, `multi-gateway-hot-tenant.js`) passed all configured latency, error, and strict quota thresholds (`docs/testing/PERFORMANCE_BENCHMARK_REPORT.md`).
   - All `10/10` PostgreSQL `quota_windows` rows satisfied `available_pool + active_leased + settled_consumed + uncertain_expired == authorized_budget`.

---

## 3. Security Scanning & CI Gate

- `gitleaks`, `trivy` (`CRITICAL,HIGH`, `exit-code: "1"`), `buf breaking`, `spotlessCheck`, `go test -race`, staged deploy/rollback E2E, and hardened mTLS Compose + Prometheus mTLS target verification run on every push to `main` via `.github/workflows/ci.yml`.
- Tagged releases (`v*.*.*`) are handled by `.github/workflows/release.yml`, which gates publication on a green `ci.yml` run for the exact tagged commit, scans all 4 built images with Trivy before pushing to GHCR, verifies remote manifest digests vs `sha-<commit>`, generates SPDX SBOMs + `SHA256SUMS.txt`, and publishes the GitHub Release only after explicit tag authorization.
