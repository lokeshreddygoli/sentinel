# Review Implementation

Run this after every milestone, before committing. Never trust generated
code without it.

```
Follow .cursor/rules/sentinel.md

Review this implementation:
<file(s) or diff>

Find
• Architecture issues (does this respect the Arbiter/Tollgate boundary
  and the dependency rules in the project context?)
• Concurrency bugs (races, deadlocks, unsafe shared state)
• Memory leaks / resource leaks (unclosed connections, goroutine leaks,
  unbounded buffers)
• Security issues (auth bypass, injection, secrets in code, missing
  input validation)
• Performance bottlenecks (unnecessary allocations, lock contention,
  N+1 queries)
• Naming and readability problems
• Design improvements

Do NOT rewrite code unless the issue is severe enough to require it —
list findings first, let me decide what to act on.
```
