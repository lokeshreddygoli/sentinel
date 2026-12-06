# Write Tests

```
Follow .cursor/rules/sentinel.md

Write exhaustive tests for:
<file or module just implemented>

Cover
• Normal flow (happy path)
• Race conditions and concurrent access (if the code is concurrent —
  most of Tollgate's hot path is)
• Boundary values and overflow
• Failure/error paths (bad input, dependency unavailable, timeout)
• Idempotency, if the operation is meant to be idempotent

Include a benchmark if this is hot-path code (token bucket ops, gossip
message handling, policy evaluation).

Coverage should exceed 90% for this file/module.

Do not modify the implementation to make tests pass — if a test reveals
a real bug, report it separately instead of silently patching it.
```
