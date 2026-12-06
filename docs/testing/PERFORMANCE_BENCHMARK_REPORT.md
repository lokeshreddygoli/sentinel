# Performance Benchmark Report

## 1. Test Environment & Methodology

Measured host (WSL2 Ubuntu 24.04 on Windows 11):
- **CPU**: `13th Gen Intel(R) Core(TM) i5-1335U` (10 cores / 12 logical threads)
- **RAM**: `15.69 GiB` (`7.603 GiB` allocated to WSL2)
- **Storage**: Virtualized WSL2 `ext4.vhdx` named Docker volumes for `tollgate-*` WAL spools and `postgres`
- **Runtime**: `Go 1.26.1 linux/amd64`, `OpenJDK 21`, `Docker Engine 29.10.1`, `k6`

Controlled benchmarking & isolation (`tests/performance/run-perf-suite.sh`):
- **CPU isolation**: `k6` load generator pinned to CPUs `6-11`, `tollgate-1` + `upstream` pinned to CPUs `0-3`, and control plane / database (`arbiter`, `postgres`, `tollgate-2`, `tollgate-3`, `prometheus`, `grafana`) pinned to CPUs `4-5` via `taskset` and `docker update --cpuset-cpus`.
- **Direct container bridge target**: `k6` targets container bridge IPs (`172.18.0.x:8081`) directly to avoid Docker's single-process userland `docker-proxy` TCP relay bottleneck on `127.0.0.1:8081`.
- **Separated metrics**: [common.js](../../tests/performance/common.js) tracks successful upstream proxied requests (`sentinel_allowed_200`, `sentinel_allowed_duration_ms`) separately from fast rate-limited rejections (`sentinel_denied_429`, `sentinel_denied_429_duration_ms`) without weakening any threshold, security control, or quota invariant.

---

## 2. Durability Restoration & Hot-Path Architecture

An audit of commit `6807d19` uncovered a critical durability regression in `tollgate/sidecar/usage/spool.go`: `Spool.Append` deferred `bufio.Writer.Flush()` when `len(pending) > 8` and deferred `fsync` (`SyncIfDirty`) to a 50 ms ticker on the network `Reporter.Run` goroutine, acknowledging HTTP `200` requests before critical usage events were durably synchronized and risking silent loss on `SIGKILL` or blocked network RPCs.

The final production-hardening pass restored strict durability while preserving legitimate optimizations:
1. **True durable group commit (`tollgate/sidecar/usage/spool.go`)**:
   - Implemented a leader-follower `commitBatch` pipeline with strict lock hierarchy (`ioMu` -> `mu`).
   - Concurrent `Append` callers coalesce into the active `commitBatch` in memory without waiting on `ioMu`, then a single leader executes one `write(2)` + `fsync(2)` for the entire batch.
   - Critical records (`Critical: true`) **never** return `nil` until `writeAll` and `file.Sync()` succeed; failed writes/syncs truncate back to the prior offset and propagate errors so `Enforcer.Authorize` fails closed (`503 USAGE_PERSISTENCE_FAILED`).
   - Disk persistence and `SyncIfDirty` (for non-critical `429` writes) run independently of blocking gRPC `ReportUsageBatch` network calls, and graceful shutdown drains HTTP before `reporter.WaitFlush` and `spool.Close`.
2. **Preserved legitimate hot-path optimizations**:
   - Bounded key-versioned RSA-2048 JWT verification cache (`tollgate/sidecar/auth/jwt.go`, 10,000-entry cap, invalidated on JWKS rotation, preserving `exp`/`nbf` and per-request `IsRevoked`).
   - Pre-indexed sorted per-tenant routes and policies (`tollgate/sidecar/policy/cache.go`).
   - Shared `httputil.ReverseProxy`, 32 KiB pooled copy buffers, `MaxIdleConnsPerHost: 512`, validated upstream URL cache, pooled `429` JSON error serialization, and pre-bound Prometheus counters (`tollgate/gateway/proxy/server.go`).
   - Adaptive lease chunking (`tollgate/sidecar/control/client.go`) and batched PostgreSQL `unnest` deduplication + rollup pre-aggregation (`arbiter/lease-manager/.../UsageIngestionService.java`).

---

## 3. Observed Go Microbenchmarks (`PASSED`, Post-Durability)

### `tollgate/tokenbucket`
| Benchmark | Iterations | Time / op | Bytes / op | Allocs / op | Workload |
|---|---:|---:|---:|---:|---|
| `BenchmarkEngineAllowStrictHit-12` | 5,349,867 | **351.0 ns/op** | 0 B/op | 0 allocs/op | Single-goroutine rate + strict lease + tombstone check |
| `BenchmarkEngineAllowParallelMultiTenant-12` | 3,056,226 | **369.8 ns/op** | 0 B/op | 0 allocs/op | 12-thread parallel enforcement across 64 sharded tenants |
| `BenchmarkEngineAllowDenied429-12` | 3,231,511 | **392.0 ns/op** | 0 B/op | 0 allocs/op | Fast-path HTTP 429 quota exhaustion rejection |
| `BenchmarkEngineAllowParallel-12` | 1,649,959 | **712.3 ns/op** | 0 B/op | 0 allocs/op | 12-thread contended single hot-tenant shard |

### `tollgate/gateway/proxy` (Pre-Optimization vs Buggy Deferred-Sync vs Restored Durable Group Commit)
| Benchmark | Pre-Optimization (Per-Req Sync) | Buggy Deferred-Sync (`6807d19`, Non-Durable) | Final Durable Group Commit (Verified) |
|---|---|---|---|
| `BenchmarkProxyAllow200WithSpool-12` | `3,541,968 ns/op` (`56,719 B`, `263 allocs`) | `218,804–423,177 ns/op` (`18,674–25,306 B`) | **`1,872,665 ns/op`** (`33,826 B`, `169 allocs`) |
| `BenchmarkProxyDeny429WithSpool-12` | `69,692 ns/op` (`15,292 B`, `169 allocs`) | `12,656–20,406 ns/op` (`7,486–8,114 B`) | **`34,840 ns/op`** (`9,715 B`, `45 allocs`) |

`BenchmarkProxyAllow200WithSpool-12` executes real `fsync(2)` per group-commit batch on `/tmp`, achieving ~1.9x faster per-op latency and 36% fewer allocations than the pre-optimization baseline while preserving 100% synchronous durability before HTTP `200`.

---

## 4. Live End-to-End k6 Benchmarks (Before vs After Restoring Durability)

### Before (Non-Durable Deferred-Sync Baseline at `6807d19`)
Recorded under the buggy deferred-sync configuration (documented strictly for comparison; **not** accepted as a durable baseline):
- `sustained.js`: `183.99 req/s`, `12,000` allowed, `p50=3.58 ms`, `p95=15.74 ms`, `p99=20.76 ms`
- `burst.js`: `11,546.54 req/s`, `4,893` allowed, `557,516` denied, `p50=6.23 ms`, `p95=44.05 ms`, `p99=96.69 ms`
- `ramp.js`: `9,340.31 req/s`, `190,301` allowed, `719,371` denied, `p50=5.83 ms`, `p95=29.36 ms`, `p99=50.72 ms`
- `multi-gateway-hot-tenant.js`: `207.53 req/s`, `183` allowed (`<= 200`), `417` denied (`>= 400`), `p50=4.13 ms`, `p95=89.96 ms`, `p99=129.25 ms`

### After (True Durable Group Commit — Verified Final Measurements)

Sanitized JSON evidence files are preserved under [docs/testing/evidence/](evidence/):

| Scenario | Threshold Result | Total HTTP Reqs (Throughput) | Accepted `200` (Throughput & Latency) | Rejected `429` (Throughput & Latency) | Combined `p50` / `p95` / `p99` | Errors & Checks | Peak Container CPU / Memory | Evidence |
|---|---|---|---|---|---|---|---|---|
| `sustained.js` (`200 req/s`, `60s`, `BOUNDED_5`) | `p95<25ms` **Crossed** (`34.54 ms`); `p99<75ms` **Passed** | `12,005` (`175.97/s`) | `11,993` (`175.80/s`) · `p50=14.12ms`, `p95=34.44ms`, `p99=45.87ms` | `7` (`0.10/s`) · `p50=0.94ms`, `p95=12.97ms`, `p99=14.14ms` | **`14.12 ms` / `34.54 ms` / `46.15 ms`** | `0` errors · `100.00%` (`24,000/24,000`) | `gw1` `62.56%` / `22.33 MiB` · `arb` `186.94%` / `439.8 MiB` · `pg` `34.32%` / `109.5 MiB` | [k6-sustained-summary.json](evidence/k6-sustained-summary.json) |
| `extended-sustained` (`200 req/s`, `180s`, `BOUNDED_5`) | **`PASSED`** (`exit 0`) | `36,006` (`180.99/s`) | `35,993` (`180.92/s`) · `p50=10.64ms`, `p95=22.52ms` | `8` (`0.04/s`) · `p50=1.11ms`, `p95=4.12ms` | **`10.64 ms` / `22.53 ms` / `29.65 ms`** | `0` errors · `100.00%` (`72,002/72,002`) | `gw1` `29.5–42.8%` / `10.36–11.77 MiB` · `arb` `13.2–46.5%` / `460–469.5 MiB` | [k6-extended-sustained-summary.json](evidence/k6-extended-sustained-summary.json) |
| `burst.js` (`50->500->50 VUs`, `45s`, `STRICT Q=2500`) | `p99<120ms` **Crossed** (`228.17 ms`; `100.50 ms` on prior run) | `329,968` (`6,370.39/s`) | `2,679` (`51.72/s`) · `p50=12.99ms`, `p95=34.91ms`, `p99=46.54ms` | `327,284` (`6,318.58/s`) · `p50=13.79ms`, `p95=94.90ms`, `p99=228.88ms` | **`13.78 ms` / `94.40 ms` / `228.17 ms`** | `0` errors · `100.00%` (`659,926/659,926`) | `gw1` `342.02%` / `71.8 MiB` · `arb` `130.59%` / `457.8 MiB` · `pg` `83.76%` / `159.6 MiB` | [k6-burst-summary.json](evidence/k6-burst-summary.json) |
| `ramp.js` (`50->300 VUs`, `90s`, `BOUNDED_20 Q=150k`) | **`PASSED`** (`exit 0`) | `740,427` (`7,289.77/s`) | `149,998` (`1,476.78/s`) · `p50=17.90ms`, `p95=40.61ms`, `p99=70.23ms` | `590,424` (`5,812.94/s`) · `p50=7.41ms`, `p95=32.67ms`, `p99=57.82ms` | **`10.21 ms` / `35.01 ms` / `61.11 ms`** | `0` errors · `100.00%` (`1,480,844/1,480,844`) | `gw1` `321.02%` / `77.23 MiB` · `arb` `138.20%` / `464.6 MiB` · `pg` `138.43%` / `247.8 MiB` | [k6-ramp-summary.json](evidence/k6-ramp-summary.json) |
| `multi-gateway-hot-tenant.js` (`30 VUs`, `STRICT Q=200`) | **`PASSED`** (`exit 0`) | `605` (`193.04/s`) | **`200`** (`<= 200`, `63.81/s`) · `p50=15.43ms`, `p95=58.60ms`, `p99=59.89ms` | **`400`** (`>= 400`, `127.63/s`) · `p50=1.73ms`, `p95=10.55ms`, `p99=16.32ms` | **`4.88 ms` / `53.20 ms` / `60.80 ms`** | `0` errors · `100.00%` (`1,200/1,200`) | `gw1` `48.02%` / `80.55 MiB` · `arb` `74.54%` / `468.5 MiB` · `pg` `94.67%` / `250.8 MiB` | [k6-multi-gateway-hot-tenant-summary.json](evidence/k6-multi-gateway-hot-tenant-summary.json) |

### Quota Correctness & Bounded Resource Verification

1. **PostgreSQL `quota_windows` conservation**: Verified across all 7 database window rows created by the 4 k6 scenarios (`available_pool + active_leased + settled_consumed + uncertain_expired == authorized_budget` for `105000`, `2500`, `180000`, and `200`).
2. **Extended 180-second sustained resource stability** (`36,006` requests at `200 req/s`):
   - `tollgate-1` RSS remained flat (`10.36 MiB` -> `11.77 MiB`) with `30–36%` CPU across 4 pinned cores.
   - `sentinel_gateway_spool_utilization_ratio` remained bounded between `4.49e-5` and `8.99e-5` (`< 0.01%` of 64 MiB capacity), proving continuous draining and compaction.
   - `sentinel_gateway_active_buckets` stayed constant at `5`, and `arbiter` RSS plateaued at `460–469.5 MiB`.
3. **Genuine Tradeoff & Environment Analysis**:
   - Restoring synchronous `fsync(2)` per group-commit batch ensures acknowledged HTTP `200` critical usage records survive `SIGKILL` and host crashes, trading the artificial deferred-sync `p50=3.58 ms` latency for real virtualized-disk `fsync` latency (`p50=10.64–14.12 ms` on WSL2 `ext4.vhdx` at low VU concurrency).
   - Under higher concurrency (`ramp.js`, 300 VUs), group commit coalesced concurrent `200` requests to sustain **`1,476.78 allowed req/s`** at `p50=17.90 ms`, `p95=40.61 ms` (`35.01 ms` combined `< 40 ms` threshold).
   - In `sustained.js` (60s) and `burst.js` (500 VUs), single-host WSL2 VHDX `fsync` latency and 500-VU host CPU contention caused `sustained.js` (`p95=34.54 ms` vs `25 ms`) and `burst.js` (`p99=228.17 ms` vs `120 ms` in the final run; `100.50 ms` in an earlier run on identical code) to exhibit host-storage/CPU sensitivity; `extended-sustained` (`p95=22.53 ms`), `ramp.js`, and `multi-gateway-hot-tenant.js` all passed their configured thresholds with zero errors.
