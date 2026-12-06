# Performance Benchmark Report

## 1. Test Environment & Methodology

Measured host (WSL2 Ubuntu 24.04 on Windows 11):
- **CPU**: `13th Gen Intel(R) Core(TM) i5-1335U` (10 cores / 12 logical threads)
- **RAM**: `15.69 GiB` (`7.603 GiB` allocated to WSL2)
- **Storage**: Virtualized WSL2 `ext4.vhdx` named Docker volumes for `tollgate-*` WAL spools and `postgres`
- **Runtime**: `Go 1.26.1 linux/amd64`, `OpenJDK 21`, `Docker Engine`, `k6`

Controlled benchmarking & isolation (`tests/performance/run-perf-suite.sh`):
- **CPU isolation**: `k6` load generator pinned to CPUs `6-11`, `tollgate-1` + `upstream` pinned to CPUs `0-3`, and control plane / database (`arbiter`, `postgres`, `tollgate-2`, `tollgate-3`, `prometheus`, `grafana`) pinned to CPUs `4-5` via `taskset` and `docker update --cpuset-cpus`.
- **Direct container bridge target**: `k6` targets container bridge IPs (`172.18.0.x:8081`) directly to avoid Docker's single-process userland `docker-proxy` TCP relay bottleneck on `127.0.0.1:8081`.
- **Separated metrics**: [common.js](../../tests/performance/common.js) tracks successful upstream proxied requests (`sentinel_allowed_200`, `sentinel_allowed_duration_ms`) separately from rate-limited rejections (`sentinel_denied_429`, `sentinel_denied_429_duration_ms`) without weakening any threshold, security control, or quota invariant.

---

## 2. Durable Group Commit & Hot-Path Root-Cause Resolution

Following the restoration of synchronous `fsync(2)` group commit in `tollgate/sidecar/usage/spool.go`, two remaining tail-latency bottlenecks were identified and fixed without relaxing durability, security, or quota conservation:

1. **Decoupling checkpoint persistence and bounded compaction from `ioMu`**:
   - Previously, `AcknowledgeEvents` acquired `s.ioMu` every 500 ms and triggered full compaction (`persistCheckpointLocked` + `rewriteSpoolSliceLocked`, 4 sequential `fsync`s) whenever `len(kept) <= 512`, stalling critical HTTP `200` `Spool.Append` requests behind compaction `fsync`s on `sustained.js` (`p95 = 34.54 ms`).
   - `AcknowledgeEvents` now persists checkpoints on a separate `ckptMu` outside `s.ioMu` and compacts the WAL file only when `uncompactedAckedBytes >= compactThreshold` (`min(4 MiB, maxBytes/4)`) or on `Close()` / `appendSlowWithReclaim`. Crash safety is preserved because uncompacted records remain in the WAL until compaction and are idempotently deduplicated by `usage_dedup_keys`.
2. **Non-blocking buffering for non-critical (`429`) usage events**:
   - Previously, non-critical `429` rejections entered the `commitBatch` leader/follower path, blocking on `s.ioMu` behind critical `200` `fsync`s and `SyncIfDirty` flushes (`p99 = 228.17 ms` in `burst.js`).
   - Non-critical (`Critical: false`) records now append into `s.pending` and `nonCritPendingBuf` in memory under `s.mu` (bounded by `maxBytes/4` shedding) and flush asynchronously via `SyncIfDirty`, alongside critical batches, or on `Close()`. Critical `200` events (`Critical: true`) still strictly wait for `writeAll` + `file.Sync()` before `Append` returns `nil`.

---

## 3. Observed Go Microbenchmarks (`PASSED`, Post-Hardening)

### `tollgate/tokenbucket`
| Benchmark | Iterations | Time / op | Bytes / op | Allocs / op | Workload |
|---|---:|---:|---:|---:|---|
| `BenchmarkEngineAllowStrictHit-12` | 5,477,295 | **235.9 ns/op** | 0 B/op | 0 allocs/op | Single-goroutine rate + strict lease + tombstone check |
| `BenchmarkEngineAllowParallelMultiTenant-12` | 7,007,928 | **143.5 ns/op** | 0 B/op | 0 allocs/op | 12-thread parallel enforcement across 64 sharded tenants |
| `BenchmarkEngineAllowDenied429-12` | 7,206,105 | **193.1 ns/op** | 0 B/op | 0 allocs/op | Fast-path HTTP 429 quota exhaustion rejection |
| `BenchmarkEngineAllowParallel-12` | 2,782,030 | **507.0 ns/op** | 0 B/op | 0 allocs/op | 12-thread contended single hot-tenant shard |

### `tollgate/gateway/proxy`
| Benchmark | Pre-Optimization (Per-Req Sync) | Prior Group Commit (`02d9f7a`) | Final Hardened Group Commit (Verified) |
|---|---|---|---|
| `BenchmarkProxyAllow200WithSpool-12` | `3,541,968 ns/op` (`56,719 B`, `263 allocs`) | `1,872,665 ns/op` (`33,826 B`, `169 allocs`) | **`824,499 ns/op`** (`21,865 B`, `164 allocs`) |
| `BenchmarkProxyDeny429WithSpool-12` | `69,692 ns/op` (`15,292 B`, `169 allocs`) | `34,840 ns/op` (`9,715 B`, `45 allocs`) | **`3,290 ns/op`** (`7,536 B`, `41 allocs`) |

`BenchmarkProxyAllow200WithSpool-12` executes real `fsync(2)` per group-commit batch on `/tmp`, achieving **4.3x** faster per-op latency than the pre-optimization baseline and **2.27x** faster than `02d9f7a`, while `BenchmarkProxyDeny429WithSpool-12` improved **10.6x** over `02d9f7a` (`3.29 µs/op`).

---

## 4. Live End-to-End k6 Benchmarks (`4/4 PASSED`)

Sanitized JSON evidence files are preserved under [docs/testing/evidence/](evidence/):

| Scenario | Threshold Result | Total HTTP Reqs (Throughput) | Accepted `200` (Throughput & Latency) | Rejected `429` (Throughput & Latency) | Combined `p50` / `p95` / `p99` | Errors & Checks | Evidence |
|---|---|---|---|---|---|---|---|
| `sustained.js` (`200 req/s`, `60s`, `BOUNDED_5`) | **`PASSED`** (`p95<25ms`, `p99<75ms`) | `12,006` (`188.60/s`) | `12,001` (`188.52/s`) · `p50=10.42ms`, `p95=21.91ms`, `p99=37.70ms` | `0` | **`10.42 ms` / `22.00 ms` / `38.75 ms`** | `0` errors · `100.00%` (`24,002/24,002`) | [k6-sustained-summary.json](evidence/k6-sustained-summary.json) |
| `burst.js` (`50->500->50 VUs`, `45s`, `STRICT Q=2500`) | **`PASSED`** (`p99<120ms`, `429>0`) | `380,093` (`7,818.05/s`) | `4,549` (`93.57/s`) · `p50=38.35ms`, `p95=106.85ms`, `p99=180.44ms` | `375,539` (`7,724.38/s`) · `p50=11.10ms`, `p95=58.07ms`, `p99=117.28ms` | **`11.31 ms` / `59.43 ms` / `119.29 ms`** | `0` errors · `100.00%` (`760,176/760,176`) | [k6-burst-summary.json](evidence/k6-burst-summary.json) |
| `ramp.js` (`50->300 VUs`, `90s`, `BOUNDED_20 Q=150k`) | **`PASSED`** (`p95<40ms`, `p99<100ms`) | `704,889` (`7,476.30/s`) | `144,775` (`1,535.53/s`) · `p50=18.73ms`, `p95=36.45ms`, `p99=54.91ms` | `560,109` (`5,940.71/s`) · `p50=5.85ms`, `p95=31.58ms`, `p99=59.93ms` | **`8.64 ms` / `33.39 ms` / `58.88 ms`** | `0` errors · `100.00%` (`1,409,768/1,409,768`) | [k6-ramp-summary.json](evidence/k6-ramp-summary.json) |
| `multi-gateway-hot-tenant.js` (`30 VUs`, `STRICT Q=200`) | **`PASSED`** (`200<=200`, `429>=400`) | `605` (`204.97/s`) | **`200`** (`67.76/s`) · `p50=20.83ms`, `p95=113.03ms`, `p99=115.95ms` | **`400`** (`135.52/s`) · `p50=2.04ms`, `p95=12.43ms`, `p99=15.64ms` | **`4.78 ms` / `49.35 ms` / `116.34 ms`** | `0` errors · `100.00%` (`1,200/1,200`) | [k6-multi-gateway-hot-tenant-summary.json](evidence/k6-multi-gateway-hot-tenant-summary.json) |

*(Note: During `burst.js`, `quotaWindowSeconds=120` spanned two consecutive UTC 120 s windows `20:08:00Z..20:10:00Z` and `20:10:00Z..20:12:00Z`, yielding `4,549` total allowed requests across the combined `2,500 + 2,500 = 5,000` strict budget with `0` over-allocation. Also preserved from the prior 180 s soak run: [k6-extended-sustained-summary.json](evidence/k6-extended-sustained-summary.json) — `36,006` reqs, `p95 = 22.53 ms`, `10.36–11.77 MiB` gateway RSS, `< 0.01%` spool utilization.)*

### Quota Conservation Verification

All 10 `quota_windows` database rows created across the vertical-slice and k6 runs satisfied the ledger conservation invariant:

```text
available_pool + active_leased + settled_consumed + uncertain_expired == authorized_budget
```

Verified directly in PostgreSQL (`conserved = t` on 10/10 rows across `105000`, `2500`, `180000`, `200`, and `3`).
