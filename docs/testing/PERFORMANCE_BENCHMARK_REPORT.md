# Performance Benchmark Report

## 1. Test Environment & Honesty Note

Measured host (WSL2 Ubuntu 24.04.3 LTS on Windows 11):
- **CPU**: `13th Gen Intel(R) Core(TM) i5-1335U` (10 cores / 12 logical threads)
- **RAM**: `15.69 GB` (`7.603 GiB` allocated to WSL2)
- **Runtime**: `Go 1.26.1 linux/amd64`, `OpenJDK 21.0.11`, `Docker Engine 29.10.1`, `k6 v2.4.0`

## 2. Observed Go Microbenchmarks (`tollgate/tokenbucket`, Linux) — `PASSED`

Command executed:
```bash
cd tollgate && go test -run='^$' -bench=. -benchmem ./tokenbucket/...
```

Observed output (`ok github.com/sentinel-platform/sentinel/tollgate/tokenbucket 5.981s`):
| Benchmark | Iterations | Time / op | Bytes / op | Allocs / op | Workload |
|---|---:|---:|---:|---:|---|
| `BenchmarkEngineAllowStrictHit-12` | 5,120,971 | **250.6 ns/op** | 0 B/op | 0 allocs/op | Single-goroutine hot-path rate + strict lease + tombstone check |
| `BenchmarkEngineAllowParallelMultiTenant-12` | 8,826,621 | **142.8 ns/op** | 0 B/op | 0 allocs/op | 12-thread parallel enforcement across 64 sharded tenants |
| `BenchmarkEngineAllowDenied429-12` | 6,854,498 | **178.0 ns/op** | 0 B/op | 0 allocs/op | Fast-path HTTP 429 quota exhaustion rejection |
| `BenchmarkEngineAllowParallel-12` | 3,024,111 | **405.6 ns/op** | 0 B/op | 0 allocs/op | 12-thread contended single hot-tenant shard |

## 3. Live End-to-End k6 HTTP Benchmarks (`tests/performance/`)

Executed live against the 9-container Docker Compose dev stack (`rel-dev-01`) on single-host WSL2:

| Scenario | Exit Code | Total HTTP Reqs | Throughput | Checks Passed | Unexpected Errors | Allowed (`200`) / Denied (`429`) | Measured Latency (`http_req_duration`) | Notes |
|---|---:|---:|---:|---:|---:|---:|---|---|
| `sustained.js` (`200 req/s`, `60s`) | `99` | 12,004 | `188.56 req/s` (`200.00 iters/s`) | `100.00%` (`23,998/23,998`) | `0` | `11,999` / `0` | `avg=23.12ms`, `med=14.29ms`, `p(90)=45.61ms`, `p(95)=61.76ms`, `p(99)=111.32ms`, `max=843.68ms` | Crossed strict `p(95)<25ms` / `p(99)<75ms` thresholds on single-host WSL2 bridge |
| `burst.js` (`50->500->50 VUs`, `45s`) | `99` | 106,491 | `2,179.02 req/s` | `100.00%` (`212,972/212,972`) | `0` | `2,350` / `104,136` | `avg=114.47ms`, `med=62.9ms`, `p(90)=305.3ms`, `p(95)=418.82ms`, `p(99)=650.95ms`, `max=1.37s` | Crossed `p(99)<120ms` under 500-VU single-host contention; zero errors |
| `ramp.js` (`50->300 VUs`, `90s`) | `99` | 18,233 | `194.38 req/s` | `100.00%` (`36,456/36,456`) | `0` | `15,814` / `2,414` | `avg=659.21ms`, `med=630.2ms`, `p(90)=1.1s`, `p(95)=1.25s`, `max=1.98s` | Crossed `p(95)<40ms` / `p(99)<100ms` under 300-VU single-host contention; zero errors |
| `multi-gateway-hot-tenant.js` (`30 VUs`, `600 iters`, `Q=200`) | **`0`** | 605 | `151.63 req/s` | `100.00%` (`1,200/1,200`) | `0` | **`192`** (`<= 200`) / **`408`** (`>= 400`) | `avg=93.49ms`, `med=15.74ms`, `p(90)=379.71ms`, `p(95)=418.79ms`, `max=704.28ms` | All thresholds **PASSED**; strict conservation held across 3 gateways |

## 4. Observed Container Resource Utilization (`docker stats --no-stream`)

| Container | Post-k6 Load (`rel-dev-01`) | Idle Hardened mTLS (`ci-mtls-v3`) |
|---|---|---|
| `sentinel-arbiter` | `498.2 MiB` (`15.53% CPU`, `60 PIDs`) | `419.9 MiB` (`13.67% CPU`, `60 PIDs`) |
| `sentinel-postgres` | `109.8 MiB` (`10.70% CPU`, `26 PIDs`) | `77.72 MiB` (`0.67% CPU`, `26 PIDs`) |
| `sentinel-tollgate-1` | `272.0 MiB` (`119.65% CPU`, `24 PIDs`) | `8.758 MiB` (`1.58% CPU`, `14 PIDs`) |
| `sentinel-tollgate-2` | `10.53 MiB` (`1.21% CPU`, `20 PIDs`) | `7.965 MiB` (`0.72% CPU`, `13 PIDs`) |
| `sentinel-tollgate-3` | `24.03 MiB` (`0.48% CPU`, `17 PIDs`) | `8.512 MiB` (`0.61% CPU`, `13 PIDs`) |
| `sentinel-tollgate-sidecar` | `23.84 MiB` (`0.05% CPU`, `14 PIDs`) | `8.223 MiB` (`5.83% CPU`, `13 PIDs`) |
| `sentinel-upstream` | `11.50 MiB` (`0.00% CPU`, `18 PIDs`) | `2.246 MiB` (`0.00% CPU`, `8 PIDs`) |
| `sentinel-prometheus` | `25.00 MiB` (`2.56% CPU`, `17 PIDs`) | `20.28 MiB` (`0.35% CPU`, `17 PIDs`) |
| `sentinel-grafana` | `57.42 MiB` (`0.08% CPU`, `17 PIDs`) | `63.89 MiB` (`0.05% CPU`, `24 PIDs`) |
