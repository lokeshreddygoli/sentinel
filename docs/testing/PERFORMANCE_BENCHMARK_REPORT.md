# Performance Benchmark Report

## 1. Test Environment & Methodology

Measured host (WSL2 Ubuntu 24.04 on Windows 11):
- **CPU**: `13th Gen Intel(R) Core(TM) i5-1335U` (10 cores / 12 logical threads)
- **RAM**: `15.69 GiB` (`7.603 GiB` allocated to WSL2)
- **Runtime**: `Go 1.26.1 linux/amd64`, `OpenJDK 21`, `Docker Engine 29.10.1`, `k6`

Controlled benchmarking & isolation (`tests/performance/run-perf-suite.sh`):
- **CPU isolation**: `k6` load generator pinned to CPUs `6-11`, `tollgate-1` + `upstream` pinned to CPUs `0-3`, and control plane / database (`arbiter`, `postgres`, `tollgate-2`, `tollgate-3`, `prometheus`, `grafana`) pinned to CPUs `4-5` via `taskset` and `docker update --cpuset-cpus`.
- **Direct container bridge target**: `k6` targets container bridge IPs (`172.18.0.x:8081`) directly to avoid Docker's single-process userland `docker-proxy` TCP relay bottleneck on `127.0.0.1:8081`.
- **Separated metrics**: [common.js](../../tests/performance/common.js) tracks successful upstream proxied requests (`sentinel_allowed_200`, `sentinel_allowed_duration_ms`) separately from fast rate-limited rejections (`sentinel_denied_429`, `sentinel_denied_429_duration_ms`) without weakening any threshold or quota invariant.

---

## 2. Profiling Diagnosis & Root-Cause Optimizations

CPU, memory allocation, and mutex contention profiling (`go test -cpuprofile -memprofile -mutexprofile ./gateway/proxy/...`) plus live `docker stats` identified five bottlenecks:

1. **Per-request `fsync` & `O(N^2)` spool rewrites (`tollgate/sidecar/usage/spool.go`)**:
   - *Before*: `Spool.Append` opened/closed the JSONL file and called `f.Sync()` under `s.mu.Lock()` on every critical `200` request (`3.54 ms/op`), while `AcknowledgeEvents` and `shedNonCriticalLocked` rewrote the entire pending spool on every ack/shed (`4.09–15.3 GB` block I/O during `burst`/`ramp` floods).
   - *After*: Persistent append handle wrapped in 64 KiB `bufio.Writer`, zero-reflection JSON encoding (`appendEventJSON`), atomic `pendingCount` (eliminating duplicate lock acquisition in `Reporter.Record`), periodic 50 ms group-commit `SyncIfDirty`, amortized compaction (above 512 records, compact once per 4 MiB acked), and batch non-critical shedding (`maxBytes / 8`).
2. **Per-request RSA-2048 verification (`tollgate/sidecar/auth/jwt.go`)**:
   - *Before*: `36.88%` of CPU spent in `crypto/rsa.VerifyPKCS1v15` on every request.
   - *After*: Bounded key-versioned verified-token cache (10,000-entry cap, invalidated on JWKS rotation/refresh, preserving `exp`/`nbf` validation and per-request `IsRevoked` checks).
3. **Per-request route/policy sorting (`tollgate/sidecar/policy/cache.go`) & proxy allocations (`tollgate/gateway/proxy/server.go`)**:
   - Pre-indexed sorted per-tenant routes and policies on snapshot/delta apply; shared `httputil.ReverseProxy` with pooled 32 KiB copy buffers; raised `MaxIdleConnsPerHost` (`64 -> 512`); cached validated upstream `*url.URL`; pooled zero-alloc `429` JSON error serialization; pre-bound Prometheus counters; suppressed per-request `INFO` stdout log spam on `429` shedding.
4. **Adaptive lease chunking (`tollgate/sidecar/control/client.go`)**:
   - Scaled `desiredChunk` (`quotaLimit / 50`, clamped to `[DefaultChunkSize, 2000]`) so small-quota tests (`Q <= 2500`) keep exact `DefaultChunkSize` behavior while high-quota workloads (`Q = 100k–150k`) avoid lease-renewal stalls.
5. **Arbiter batch SQL ingestion (`arbiter/.../UsageIngestionService.java`)**:
   - Replaced per-event SQL roundtrips (`~2,500` queries per 500-event batch) with single-query PostgreSQL `unnest(...) ON CONFLICT DO NOTHING RETURNING` deduplication, `jdbc.batchUpdate` for `usage_events`, and in-memory rollup pre-aggregation before `usage_aggregates` batch upsert.

---

## 3. Observed Go Microbenchmarks (`PASSED`)

### `tollgate/tokenbucket`
| Benchmark | Iterations | Time / op | Bytes / op | Allocs / op | Workload |
|---|---:|---:|---:|---:|---|
| `BenchmarkEngineAllowStrictHit-12` | 2,798,522 | **371.9 ns/op** | 0 B/op | 0 allocs/op | Single-goroutine rate + strict lease + tombstone check |
| `BenchmarkEngineAllowParallelMultiTenant-12` | 7,268,887 | **160.7 ns/op** | 0 B/op | 0 allocs/op | 12-thread parallel enforcement across 64 sharded tenants |
| `BenchmarkEngineAllowDenied429-12` | 5,147,314 | **315.1 ns/op** | 0 B/op | 0 allocs/op | Fast-path HTTP 429 quota exhaustion rejection |
| `BenchmarkEngineAllowParallel-12` | 2,027,856 | **599.4 ns/op** | 0 B/op | 0 allocs/op | 12-thread contended single hot-tenant shard |

### `tollgate/gateway/proxy` (`BenchmarkProxyAllow200WithSpool` / `BenchmarkProxyDeny429WithSpool`)
| Benchmark | Before (Time / Allocs) | After Optimization (Time / Allocs) | Improvement |
|---|---|---|---|
| `BenchmarkProxyAllow200WithSpool-12` | `3,541,968 ns/op` (`56,719 B`, `263 allocs`) | **`218,804–423,177 ns/op`** (`18,674–25,306 B`, `162–164 allocs`) | **~8.4x–16.2x faster**, mutex delay `118.73s -> 30.65s` |
| `BenchmarkProxyDeny429WithSpool-12` | `69,692 ns/op` (`15,292 B`, `169 allocs`) | **`12,656–20,406 ns/op`** (`7,486–8,114 B`, `43–46 allocs`) | **~3.4x–5.5x faster** |

---

## 4. Live End-to-End k6 Benchmarks (`tests/performance/run-perf-suite.sh`) — `ALL 4 PASSED`

Sanitized machine-readable JSON summaries are preserved under [docs/testing/evidence/](evidence/):

| Scenario | Exit Code | Total HTTP Reqs (Throughput) | Upstream Allowed `200` (Throughput & Latency) | Rate-Limited `429` (Throughput & Latency) | Combined `http_req_duration` | Checks / Errors | Evidence |
|---|---:|---|---|---|---|---|---|
| `sustained.js` (`200 req/s`, `60s`, `BOUNDED_5`, `p95<25ms`, `p99<75ms`) | **`0`** | `12,005` (`183.99/s`, `200.00 iters/s`) | `12,000` (`183.92/s`) · `avg=5.54ms`, `p95=15.71ms`, `p99=20.68ms` | `0` (`0/s`) | `avg=5.61ms`, `med=3.58ms`, **`p95=15.74ms`**, **`p99=20.76ms`** | `100.00%` (`24,000/24,000`) · `0` errors | [k6-sustained-summary.json](evidence/k6-sustained-summary.json) |
| `burst.js` (`50->500->50 VUs`, `45s`, `STRICT`, `p99<120ms`) | **`0`** | `562,414` (`11,546.54/s`) | `4,893` (`100.45/s`) · `avg=19.79ms`, `med=7.47ms`, `p95=76.39ms` | `557,516` (`11,445.99/s`) · `avg=13.00ms`, `p95=43.79ms`, `p99=95.87ms` | `avg=13.06ms`, `med=6.23ms`, `p(95)=44.05ms`, **`p99=96.69ms`** | `100.00%` (`1,124,818/1,124,818`) · `0` errors | [k6-burst-summary.json](evidence/k6-burst-summary.json) |
| `ramp.js` (`50->300 VUs`, `90s`, `BOUNDED_20`, `p95<40ms`, `p99<100ms`) | **`0`** | `909,677` (`9,340.31/s`) | `190,301` (`1,953.96/s`) · `avg=11.25ms`, `p95=32.96ms`, `p99=63.97ms` | `719,371` (`7,386.30/s`) · `avg=9.91ms`, `p95=28.55ms`, `p99=47.55ms` | `avg=10.19ms`, `med=5.83ms`, **`p95=29.36ms`**, **`p99=50.72ms`** | `100.00%` (`1,819,344/1,819,344`) · `0` errors | [k6-ramp-summary.json](evidence/k6-ramp-summary.json) |
| `multi-gateway-hot-tenant.js` (`30 VUs`, `600 iters`, `STRICT Q=200`) | **`0`** | `605` (`207.53/s`) | **`183`** (`<= 200`, `62.77/s`) · `avg=35.03ms`, `p95=113.92ms` | **`417`** (`>= 400`, `143.04/s`) · `avg=5.73ms`, `p95=25.28ms` | `avg=16.35ms`, `med=4.13ms`, `p95=89.96ms`, `p99=129.25ms` | `100.00%` (`1,200/1,200`) · `0` errors | [k6-multi-gateway-hot-tenant-summary.json](evidence/k6-multi-gateway-hot-tenant-summary.json) |

### Genuine Scope & Bottleneck Notes
- All 4 k6 benchmarks passed on a single-host 12-thread WSL2 workstation when `k6` ran on isolated CPU cores (`6-11`) targeting container bridge IPs directly (`docker-proxy` bypassed). Routing 500 concurrent VUs through Docker Desktop/WSL2's userland `docker-proxy` on `127.0.0.1:8081` introduces `docker-proxy` relay overhead (`~63%` CPU) and raises `burst.js` `p99` to `~201–223 ms`.
- In `burst.js` (`quotaLimit=2500`, `quotaWindowSeconds=120`), when a `45s` run spans a 120-second epoch-aligned window boundary, a new window begins and admits tokens from both windows (`4,893 <= 2 * 2,500`).
