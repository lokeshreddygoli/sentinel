# Authentication, Authorization & Threat Model

## 1. Authentication Flows
- **Control-Plane Admin & Telemetry Operators**: HTTP Basic (bootstrap `PLATFORM_ADMIN`) or OAuth2 RS256 Bearer JWTs (`/oauth2/token`). Outside `dev`/`test`, `/actuator/prometheus` requires `PLATFORM_ADMIN` or `METRICS_SCRAPER` (`SENTINEL_METRICS_USERNAME` / `SENTINEL_METRICS_PASSWORD`), leaving only `/actuator/health/**` and `/oauth2/jwks` open for probes/JWKS retrieval.
- **API Data-Plane Clients & JWKS Transport**: OAuth2 `client_credentials` backed by `BCryptPasswordEncoder` client secrets (`api_clients`) with dual-secret grace overlap during `/rotate-secret`. Outside `dev`/`test`, `SecurityStartupValidator` enforces `https://` `issuerUri`, non-default `>=12`-char `adminPassword` & `metricsPassword`, readable TLS credentials, and strict POSIX private-key permissions (`0400`/`0600`/`0440`/`0640` with zero world or group-write bits). Tollgate `auth.NewVerifierWithTLS` rejects non-`https://` JWKS endpoints and pins the trusted CA bundle.
- **Private-Key Permission Hardening (Generation & Runtime)**:
  - `scripts/generate-certs.sh` refuses world-readable fallbacks (`chmod 444` removed) and fails non-zero unless root `chown`, matching host UID, or POSIX `setfacl` secures `tls.key` for the container UID (`10001` for Sentinel services, `65534` for Prometheus). `scripts/generate-certs.ps1` locks NTFS ACLs (`SetAccessRuleProtection`).
  - Both Go (`gossip.ValidatePrivateKeyFile` across `gateway`, `sidecar`, `control`, `gossip`) and Java (`SecurityStartupValidator`, `ReloadableTlsProvider`) reject world/group-write private keys at startup and hot-reload.
- **Control-Plane & Peer gRPC Channels**:
  - **Production default (`GRPC_TLS_ENABLED=true`)**: Mutual TLS (`ClientAuth.REQUIRE`), PKCS#8 keys, X.509 certificate chains, and reloadable PEM providers.
  - **`GatewayAuthServerInterceptor` & `peerAuthInterceptor`**: Bind verified client X.509 SPIFFE SAN URI (`spiffe://sentinel/gateway/<id>`) or CN into request context and reject impersonation (`PermissionDenied`). Outbound peer client `buildClientMTLS` pins expected peer SAN/CN via `VerifyConnection`.
  - **Production HTTP / Sidecar / Metrics Endpoints**: Non-dev `tollgate-gateway` requires client HTTP TLS (`:8081`) and mTLS metrics TLS (`:9100`), non-dev `tollgate-sidecar` enforces TLS (`:8082` w/ `RequireAndVerifyClientCert`) or loopback bind (`127.0.0.1`), and container healthchecks use built-in TLS/mTLS `-healthcheck` probers (`gossip.ProbeReadyz`).

## 2. RBAC & ABAC (`arbiter/rbac-abac`)
- Seeded roles (`V2__seed_rbac_and_partitions.sql`): `PLATFORM_ADMIN`, `TENANT_ADMIN`, `TENANT_OPERATOR`, `TENANT_VIEWER` (plus `METRICS_SCRAPER` for authenticated telemetry scraping).
- Non-platform tokens carrying `tenant_id` are strictly isolated from accessing other tenants' resources (`ACCESS_DENIED` HTTP `403`).
- ABAC attributes layered via `authorization_attributes`: e.g. `max_quota_ceiling` and `allowed_region`.

## 3. Threat Mitigations

| Threat Vector | Mitigation Implemented | Verification Evidence |
|---|---|---|
| Spoofed gateway stealing/releasing leases or impersonating another peer | `GatewayAuthServerInterceptor` & `peerAuthInterceptor` / `requireMatchingCallerIdentity` + `VerifyConnection` bind mTLS SPIFFE/CN on every RPC | `ArbiterDefectRegressionTest`, `TestPeerMTLSIdentityBindingImpersonationRejectionAndCertRotation` |
| Weak / world-readable private key files or CA key exposure | Strict `generate-certs.{sh,ps1}` permissions (fail-loud without fallbacks; `ca-private/ca.key` never mounted) + runtime `ValidatePrivateKeyFile` / `assertSecurePrivateKeyPermissions` checks | `TestValidatePrivateKeyPermissionsAndRejectInsecureModes`, `ArbiterDefectRegressionTest`, WSL neg/pos cert tests |
| Unauthenticated metrics scraping or TLS downgrade on monitoring/health probes | Authenticated HTTPS `prometheus.mtls.yml`, `ROLE_METRICS_SCRAPER`, gateway mTLS `:9100`, built-in `-healthcheck` mTLS probes | `TestSidecarHealthcheckWithHTTPSAndMTLS`, `TestGatewayMetricsHealthcheckWithMTLS`, `ArbiterDefectRegressionTest` |
| Insecure HTTP JWKS / exposed plaintext defaults | `SecurityStartupValidator`, `auth.NewVerifierWithTLS`, non-dev TLS/loopback startup guards | `ArbiterDefectRegressionTest`, `TestNewVerifierWithTLSRejectsInsecureHTTPAndPinsCA` |
| Cross-tenant data / audit / forecast access | `RbacAbacService.authorize` enforces tenant scoping and `PLATFORM_ADMIN` guards | `AdminOperationsAndIsolationTest` |
| SSRF via route `upstreamUrl` | `RouteService` + Tollgate `proxy/Server.validateUpstream` reject private/metadata targets unless explicitly allowlisted | `RoutePolicyMatcherTest` |
| SWIM gossip spoofing | `hashicorp/memberlist` AES-256 `SecretKey` enforced outside dev | `TestThreeNodeSWIMDiscoveryFailureDetectionAndPeerSecurity` |
