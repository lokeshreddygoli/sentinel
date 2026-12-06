# Phase 12 — CI/CD

Reference `.cursor/rules/sentinel.md`.

**Objective:** Ship changes to either language's services independently
and safely.

**Key decisions:**
- GitHub Actions: separate workflows per service — a Tollgate-only
  change shouldn't trigger an Arbiter build/test cycle.
- Container registry: GHCR or ECR, image tags = git SHA (immutable),
  never `:latest` in any deployed manifest.
- ArgoCD GitOps: Helm chart values per environment in a separate
  `sentinel-platform-deploy` repo/directory; ArgoCD reconciles cluster
  state, no `kubectl apply` from a human or CI runner directly.
- Progressive delivery: canary rollout for Tollgate gateway (blast-
  radius-sensitive) via Argo Rollouts with automated rollback on
  Phase 9's SLO burn-rate alert; blue-green for Arbiter.

**What gets built:** per-service GitHub Actions workflows, ArgoCD
Application manifests, Argo Rollouts canary config for Tollgate wired
to the Phase 9 SLO alerts as the automated rollback trigger.

## Suggested milestone breakdown
1. GitHub Actions: Arbiter workflow (build/test)
2. GitHub Actions: Tollgate workflow (build/test)
3. Container registry + immutable SHA tagging
4. ArgoCD Application manifests
5. Argo Rollouts: canary config for Tollgate
6. Automated rollback wired to SLO burn-rate alert
7. Blue-green deployment for Arbiter services
