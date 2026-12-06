# Performance / Benchmark

Use during Phase 11, or any time a hot-path change needs numbers instead
of assertions.

```
Follow .cursor/rules/sentinel.md

Benchmark:
<function / module — e.g. token bucket Allow(), gossip message handling>

Provide
• A Go benchmark (testing.B) or JMH benchmark (Java), whichever
  language applies
• p50/p99 latency under sustained load
• Behavior under burst load, if this is loan-protocol or gateway code
• Memory allocations per operation (go test -bench -benchmem, or JFR
  allocation profiling for Java)
• A comparison against the target from the project context (sub-
  millisecond enforcement decisions) — flag clearly if it's not met

Do not change the implementation to hit the target — report the actual
numbers first, then propose optimizations separately if needed.
```
