# Phase 2 — Monorepo Design

Reference `.cursor/rules/sentinel.md`.

**Objective:** Make the Java/Go split in one repo livable — shared proto
contracts, independent build/test/deploy per service, no cross-language
leakage.

**Key decisions:**
- Gradle multi-module for `arbiter/*`, Go workspaces (`go.work`) for
  `tollgate/*`, `buf` for proto codegen feeding both.
- Trunk-based dev, short-lived feature branches, protected `main`,
  Conventional Commits.
- Explicit allowed-dependency declarations per module — no service
  reaching into another's internals, only through `proto/` or a
  published client library.
- Google Java Style for Arbiter, `gofmt` + `golangci-lint` for Tollgate,
  both enforced in CI.

**What gets built:** root `Makefile`/`justfile` orchestrating both
toolchains, `buf.gen.yaml`, CODEOWNERS, ADR template + ADR-0001
(recording the CAP-theorem split from Phase 1).

**Failure case to design for:** a proto change that's backward-
incompatible for one language's generated client but not the other —
CI must catch this before merge (buf breaking-change detection).

**Interview question to be ready for:** "Why monorepo instead of
separate repos with a published proto package?"

## Suggested milestone breakdown (one prompt each, via `01-implementation.md`)
1. Repository layout
2. Gradle multi-module setup
3. Go workspace setup
4. buf install + proto directory scaffold
5. Proto codegen wired into both build systems
6. Git hooks (lint/format on commit)
7. CI pipeline skeleton
8. Dependency-boundary enforcement
9. ADR template + ADR-0001
10. Docs
