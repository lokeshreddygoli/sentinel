# Deployment & Rollback Runbook

## 1. Configuration & Secrets Hygiene
- Start from `infra/docker-compose/.env.example` for local dev only (`SENTINEL_IMAGE_TAG=dev-local`, dev credentials including `SENTINEL_METRICS_USERNAME` / `SENTINEL_METRICS_PASSWORD`); **never reuse dev passwords or `dev-grpc-shared-secret` in production**.
- Production Arbiter defaults (`arbiter/application/src/main/resources/application.yml`) and `docker-compose.mtls.yml` require:
  - `SENTINEL_GRPC_TLS_ENABLED=true`, valid `SENTINEL_GRPC_CERT_CHAIN`, `SENTINEL_GRPC_PRIVATE_KEY`, `SENTINEL_GRPC_TRUST_CA` (strict key permissions without insecure fallbacks)
  - `SENTINEL_GRPC_ALLOW_INSECURE_DEV_AUTH=false`
  - `https://` `SENTINEL_ISSUER_URI`
  - Unique strong (`>=12`-char) `SENTINEL_ADMIN_PASSWORD`, `SENTINEL_METRICS_PASSWORD` (written into `services/prometheus/metrics.password` with strict `440`/`400` or owner-only NTFS ACL permissions by `generate-certs.{sh,ps1}`), and `POSTGRES_PASSWORD`
  - Strict `SENTINEL_TRUSTED_UPSTREAMS` allowlist (`allow-private-upstreams=false`)

## 2. Candidate Build, Immutable Release Tagging & Staged Rollout

`infra/docker-compose/docker-compose.yml` pins external infrastructure images (`postgres:16-alpine`, `prom/prometheus:v2.55.1`, `grafana/grafana-oss:11.3.0`) and Dockerfile base images (`eclipse-temurin`, `golang:1.26-alpine`, `alpine:3.20`) by immutable `@sha256:` manifest digests, and parameterizes every Sentinel application image with `SENTINEL_IMAGE_TAG` (`ARBITER_IMAGE`, `TOLLGATE_GATEWAY_IMAGE`, `TOLLGATE_SIDECAR_IMAGE`, `UPSTREAM_IMAGE`). `docker-compose.mtls.yml` explicitly forbids `dev-local` fallbacks, and `deploy.{sh,ps1}` & `rollback.{sh,ps1}` reject mutable tags (`latest`, `dev`, `dev-local`, `local`, `main`, `master`, `edge`, `nightly`, `stable`, `canary`, `head`, `snapshot`, `test`, `*-dev`, `*-local`) while enforcing immutable version-based, release/CI-tagged, or SHA-based (`sha-...` / `@sha256:...`) references.

### Controlled Staged Deployment Script
```bash
SENTINEL_IMAGE_TAG=rel-20261206-01 ./scripts/deploy.sh
# Or with hardened mTLS override:
SENTINEL_IMAGE_TAG=rel-20261206-01 OVERRIDE_FILE=infra/docker-compose/docker-compose.mtls.yml ./scripts/deploy.sh
```
```powershell
$env:SENTINEL_IMAGE_TAG = "rel-20261206-01"
.\scripts\deploy.ps1 -OverrideFile infra/docker-compose/docker-compose.mtls.yml
```

What `deploy.{sh,ps1}` performs:
1. Enforces restricted state directory protection (`umask 077` / `chmod 700` on Linux, `.NET` `SetAccessRuleProtection` owner-only ACLs on Windows) on `.sentinel-releases/` and `.sentinel-releases/releases/`.
2. Prepares pinned external infrastructure images (`postgres:16-alpine`, `prom/prometheus:v2.55.1`, `grafana/grafana-oss:11.3.0`) via `docker compose pull --policy missing` so first deployments work on an empty Docker host before `--pull never`.
3. Builds isolated **candidate** images (`cand-<tag>-<timestamp>-<pid>`) first so a rebuild NEVER silently mutates an existing release tag, and runs `check_immutable_match` (`Assert-ImmutableMatch`) against both `.sentinel-releases/releases/<tag>.env` and any existing local Docker tag before tagging.
4. Renders `.sentinel-releases/staging-compose.yml` (including `--profile sidecar` when `ENABLE_SIDECAR=true` / `-EnableSidecar` / `COMPOSE_PROFILES=sidecar`) using **`docker compose config --no-interpolate`** so zero resolved secret passwords are written to disk snapshots (`0600` / owner-only ACL).
5. Executes sequential rollout using `--no-build --pull never` across `postgres`, `upstream`, `arbiter`, `tollgate-1 -> tollgate-2 -> tollgate-3`, optional `tollgate-sidecar` (when enabled), `prometheus`, and `grafana`, then verifies HTTP/HTTPS/mTLS readiness AND inspects running container `.Image` digests (`docker inspect '{{.Image}}'`) against expected SHA-256 image IDs.
6. Only after Stage 5 passes: rotates `current.*` -> `previous.*` and saves `releases/<tag>.env` + `releases/<tag>-compose.yml`. On failure, cleans staging files without corrupting `current.*` and automatically invokes `rollback.{sh,ps1}` targeting the last known-good release (`AUTO_ROLLBACK=true`).

## 3. Immutable Rollback Procedure
```bash
./scripts/rollback.sh
# Or target an explicit immutable tag:
ROLLBACK_TAG=rel-20261206-00 ./scripts/rollback.sh
```
```powershell
.\scripts\rollback.ps1
```
`rollback.{sh,ps1}` rejects unknown tags (`releases/<ROLLBACK_TAG>.env` missing) or empty/unverified SHA-256 digests, checks explicit `-ComposeFile`/`-OverrideFile` compatibility against recorded release metadata, uses the preserved `releases/<tag>-compose.yml` (or `previous-compose.yml`) snapshot, validates all 4 local image digests (`upstream`, `arbiter`, `tollgate-gateway`, `tollgate-sidecar`) before touching containers, restores every enabled release-managed service (including `upstream`, `arbiter`, `tollgate-1..3`, optional `tollgate-sidecar` — or removes orphaned sidecar when `SIDECAR_ENABLED=false`, plus `prometheus`/`grafana`) with `--no-deps --no-build --pull never --wait`, asserts readiness, and verifies all running container `.Image` digests match the target release.

> **Flyway Note:** Schema migrations `V1`–`V5` are strictly additive/forward-compatible across adjacent releases so application container rollbacks do not require destructive database down-migrations.
