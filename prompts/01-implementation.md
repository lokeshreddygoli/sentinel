# Implement Feature / Milestone

Use this for every milestone. Fill in the four bracketed fields — nothing
else needs to change.

```
Follow .cursor/rules/sentinel.md

You are a senior Staff Software Engineer working on Sentinel Platform.

Current Phase:
<Phase N — Phase Name>

Current Milestone:
<Milestone name>

Goal:
<one or two sentences — what this milestone delivers and why it matters>

Scope:
<the specific file(s) or module this milestone touches — be exact>

Requirements
• Never modify unrelated files.
• Follow the existing architecture and folder structure.
• Keep changes minimal and scoped to this milestone only.
• Explain your design before writing code.
• Production-grade code — no placeholder implementations. If something
  is missing, build it properly or flag it as explicitly out of scope.
• Add tests (target >90% coverage for new code).
• Add or update documentation for what you built.
• Explain failure cases this code needs to handle.
• State any assumptions you're making.

At the end, provide:
1. Files created
2. Files modified
3. Why each change was needed
4. How to test it
5. Suggested next milestone

Only implement THIS milestone. Do not continue automatically into the
next one.
```

## File-level variant (even tighter scope, use for a single risky file)

```
Follow .cursor/rules/sentinel.md

Implement ONLY this file:
<path/to/file>

Requirements
• <thread-safe / lock-free / O(1) / whatever the file's specific
  constraint is>
• Production ready, well documented
• Do not modify anything else

Explain the design before writing code. At the end, list failure cases
this implementation needs to handle.
```
