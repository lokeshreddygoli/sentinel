# Phase 11 — Performance

Reference `.cursor/rules/sentinel.md`.

**Objective:** Put numbers on the latency claims instead of asserting
them.

**Key decisions:**
- k6 scenarios: sustained load (steady-state token bucket contention),
  burst load (loan protocol stress test), gradual ramp (autoscaling
  behavior).
- Benchmark targets to hit and document: p50/p99 enforcement latency,
  gossip convergence time at N=10/50/200 nodes, policy propagation
  latency.
- Go pprof for the gateway hot path; JFR for Arbiter's JVM services.
- Explicit non-goal: not optimizing for sub-microsecond latency
  (Envoy/eBPF territory) — target is reliable sub-millisecond decisions
  with strong failure semantics.

**What gets built:** k6 scripts per scenario, a benchmark results doc
with real numbers from local/staging, profiling flame graphs for
Phase 6's hot-path functions.

## Suggested milestone breakdown
1. k6 script: sustained load
2. k6 script: burst load (loan protocol)
3. k6 script: gradual ramp / autoscaling
4. Go pprof profiling of gateway hot path
5. JFR profiling of Arbiter services
6. Gossip convergence benchmark at N=10/50/200
7. Benchmark results doc + non-goal writeup
