# Local Development & Troubleshooting

## Prerequisites
- **Java 21** + Gradle wrapper (`arbiter/gradlew` / `gradlew.bat`)
- **Go 1.26+** (`tollgate/go.work`)
- **Buf CLI** (`proto/buf.yaml`)
- **Docker Engine + Docker Compose v2** (required for live PostgreSQL containers, `:application:integrationTest`, multi-node Compose stack, chaos scripts, and end-to-end k6 benchmarks)
- **OpenSSL** (only when running `scripts/generate-certs.{sh,ps1}` for mTLS)

## Running Tests Without Docker
- **Full non-Docker verification (layout, `buf lint`, Arbiter Spotless/unit, Tollgate `go vet`/tests)**:
  ```bash
  # Also restores POSIX +x permissions when starting from a freshly extracted ZIP archive
  bash scripts/verify-all.sh
  ```
  ```powershell
  .\scripts\verify-all.ps1
  ```
- **Arbiter unit, MockMvc & ArchUnit suite**:
  ```powershell
  cd arbiter
  .\gradlew.bat spotlessCheck test --no-daemon
  ```
- **Tollgate Go suites (all 6 modules)**:
  ```powershell
  cd tollgate
  go vet ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
  go test -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
  ```
- **Protobuf lint & YAML config validation**:
  ```powershell
  cd proto; buf lint
  cd ..; docker compose -f infra/docker-compose/docker-compose.yml config -q
  ```

## Running the Full 3-Node Stack With Docker
```bash
# Development mode (3 Tollgate nodes + SWIM mesh + Arbiter + Postgres + Upstream + Prometheus + Grafana)
docker compose -f infra/docker-compose/docker-compose.yml up --build -d

# Include optional standalone sidecar container
docker compose -f infra/docker-compose/docker-compose.yml --profile sidecar up --build -d

# Mutual TLS mode (requires OpenSSL)
./scripts/generate-certs.sh infra/certificates/generated all
docker compose -f infra/docker-compose/docker-compose.yml -f infra/docker-compose/docker-compose.mtls.yml up --build -d
```

Verify vertical slice & query logs:
```powershell
.\scripts\verify-vertical-slice.ps1
.\scripts\correlate-logs.ps1 -Query "<request_id or trace_id>"
```

## Common Pitfalls
- **Production startup fails immediately (`SecurityStartupValidator`)**: Non-dev profiles reject empty/default `SENTINEL_ADMIN_PASSWORD`, `SENTINEL_GRPC_ALLOW_INSECURE_DEV_AUTH=true`, or disabled mTLS (`SENTINEL_GRPC_TLS_ENABLED=false`). Use `SPRING_PROFILES_ACTIVE=dev` for local dev or configure mTLS certs via `docker-compose.mtls.yml`.
- **Gradle Spotless + configuration cache**: Keep `org.gradle.configuration-cache=false` in `arbiter/gradle.properties` (Spotless 6.25.0 compatibility).
- **Windows `go test -race`**: Old MinGW64 toolchains without `WaitOnAddress` fail linking `-race`; run `-race` in CI (`ubuntu-latest`) or WSL Linux Go.
