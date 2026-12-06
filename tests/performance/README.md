# Sentinel Performance & Load Testing Suite (k6)

This directory contains reproducible [k6](https://k6.io) load test scenarios targeting Tollgate data-plane gateways and Arbiter control-plane workflows.

> **Important:** Full end-to-end k6 benchmarks must run against a live Compose/containerized deployment (`arbiter` + `postgres` + `tollgate-1..3` + `upstream`). When Docker/PostgreSQL are unavailable, host microbenchmarks (`go test -bench=. -benchmem ./tokenbucket/...`) measure in-process enforcement engine overhead separately and are documented alongside container test methodology in [PERFORMANCE_BENCHMARK_REPORT.md](../../docs/testing/PERFORMANCE_BENCHMARK_REPORT.md).

## Scenarios

| Script | Workload Shape | Objective |
| --- | --- | --- |
| `sustained.js` | Constant arrival rate (`200 req/s` for `60s`, generous quota) | Measure steady-state proxy latency (p50/p95/p99) and zero unexpected 5xx |
| `burst.js` | Sudden arrival spike (`50 -> 500 -> 50 VUs` over `45s`) | Verify fast `429` shedding without upstream saturation or panics |
| `ramp.js` | Linear step ramp (`50 -> 300 VUs` over `90s`) | Observe latency scaling and lease renewal cadence under climbing concurrency |
| `multi-gateway-hot-tenant.js` | Concurrent writers spread round-robin across `tollgate-1..3` under strict quota `Q=200` | Assert distributed conservation (`total_200 <= 200`) across 3 gateways under load |

## Execution

```bash
# Reproducible full suite (with CPU isolation & direct container IP when running on Docker host)
EVIDENCE_DIR=docs/testing/evidence bash tests/performance/run-perf-suite.sh

# Or run individual scripts targeting http://localhost:8080 (Arbiter) and http://localhost:8081..8083 (Tollgate)
k6 run tests/performance/sustained.js
k6 run tests/performance/burst.js
k6 run tests/performance/ramp.js
k6 run tests/performance/multi-gateway-hot-tenant.js
```

All scenarios emit separate metrics in [common.js](common.js) for successful upstream requests (`sentinel_allowed_200`, `sentinel_allowed_duration_ms`, `sentinel_upstream_success_rate`) versus rate-limited shedding (`sentinel_denied_429`, `sentinel_denied_429_duration_ms`).

Custom environment overrides:
- `ARBITER_URL` (default `http://localhost:8080`)
- `GATEWAY_URL` (default `http://localhost:8081`)
- `GATEWAY_URLS` (comma-separated, default `http://localhost:8081,http://localhost:8082,http://localhost:8083`)
- `ADMIN_USER` / `ADMIN_PASS` (defaults `sentinel-admin` / `dev-only-admin-secret`)
- `UPSTREAM_TARGET_URL` (default `http://upstream:8085`)
