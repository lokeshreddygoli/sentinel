# Progress Summary

Run at the end of every milestone, before moving on. This is a summary
request only — no code.

```
Follow .cursor/rules/sentinel.md

Summarize where we are on:
<Phase / Milestone>

Provide
• Completed — what's actually done and tested
• Pending — what's left in this milestone, if anything
• Technical debt introduced (be honest — stubs, TODOs, deferred
  decisions)
• Risks for the next milestone (what could break, what's untested)
• Suggested next milestone

Do not write code in this response.
```

## Commit message pattern

Commit after every milestone, never after a whole phase:

```
feat(monorepo): initialize Gradle workspace
feat(monorepo): configure Go workspaces
feat(proto): add buf generation
test(tokenbucket): concurrency tests
docs(architecture): update sequence diagram
fix(gossip): correct suspicion-timeout race
```
