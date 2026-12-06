# Sentinel Platform

Distributed API rate-limiting and global quota management platform: **Arbiter** (Java 21 / Spring Boot 3 control plane) and **Tollgate** (Go 1.26 data plane), backed solely by **PostgreSQL 16**, **gRPC/Protobuf**, **OpenSSL PKI**, **Prometheus/Grafana**, and **Docker Compose**. Architecture rules live in [`.cursor/rules/sentinel.md`](.cursor/rules/sentinel.md).

**Maintainer:** [lokeshreddy.goli](https://github.com/lokeshreddygoli)

## Repository Layout

```text
proto/           Shared protobuf contracts (buf)
arbiter/         Java 21 / Spring Boot control plane (6 Gradle modules)
tollgate/        Go 1.26 data plane (gateway, sidecar, tokenbucket, gossip, gen, testserver)
infra/           Docker Compose (dev & mTLS), Prometheus/Grafana monitoring, PKI docs
tests/           Docker Compose chaos experiments & k6 performance scenarios
scripts/         Cross-platform verification, OpenSSL PKI, deploy, rollback, log correlation
docs/            Architecture, ADRs, schema, security, operations, and test/status reports
prompts/         Reference prompt history
```

See [docs/REPOSITORY_LAYOUT.md](docs/REPOSITORY_LAYOUT.md) and [docs/implementation-status.md](docs/implementation-status.md) for module boundaries and verified implementation status.

## Quick Verification (No Docker Required)

```powershell
# Runs layout + forbidden-tech checks, buf lint, Arbiter spotlessCheck + unit tests, and Tollgate go vet + unit/mTLS/SWIM tests
.\scripts\verify-all.ps1
```

```bash
# Restores POSIX +x permissions automatically when starting from a freshly extracted ZIP archive
bash scripts/verify-all.sh
```

## Build & Run Individual Components

```powershell
# Arbiter (Java 21)
cd arbiter
.\gradlew.bat spotlessCheck test :application:bootJar --no-daemon

# Arbiter live PostgreSQL 16 integration tests (requires Docker Engine)
.\gradlew.bat :application:integrationTest --no-daemon
```

```powershell
# Tollgate (Go 1.26)
cd tollgate
go vet ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
go test -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
```

## Local Compose Stack & Hardened mTLS

```powershell
# Generate isolated OpenSSL PKI (ca-private/ca.key never mounted into containers)
.\scripts\generate-certs.ps1 -OutDir infra\certificates\generated -Target all

# Controlled staged rollout & rollback (requires Docker Engine)
$env:SENTINEL_IMAGE_TAG = "rel-local-01"
.\scripts\deploy.ps1 -OverrideFile infra\docker-compose\docker-compose.mtls.yml
.\scripts\rollback.ps1
```

See [docs/README.md](docs/README.md) for the complete documentation index.
