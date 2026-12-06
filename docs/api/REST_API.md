# Control-Plane REST API Reference

Base URL: `http://localhost:8080` (HTTP)  
Authentication: HTTP Basic (`ROLE_PLATFORM_ADMIN` bootstrap account) or OAuth2 Bearer JWT issued by `POST /oauth2/token`. Every endpoint enforces `RbacAbacService.authorize(...)` tenant isolation and ABAC constraints (`max_quota_ceiling`, `allowed_region`).

All responses propagate `X-Request-ID` and W3C `traceparent` headers.

## 1. OAuth2 & Health Endpoints
| Method & Path | Auth | Description |
|---|---|---|
| `POST /oauth2/token` | Client Basic (`client_id:client_secret`) | Issues RS256 JWT (`grant_type=client_credentials`) |
| `GET /oauth2/jwks` | Public | Exposes active & rotated public RSA keys (`kid`) |
| `GET /actuator/health` | Public | Liveness / readiness + PostgreSQL status |
| `GET /actuator/prometheus` | Public | Micrometer Prometheus metrics |

## 2. Tenants (`TenantController` — `/api/v1/tenants`)
| Method & Path | Permission | Notes |
|---|---|---|
| `POST /api/v1/tenants` | `tenant:create` (`PLATFORM_ADMIN`) | Body: `{ "name" }` -> HTTP 201 |
| `GET /api/v1/tenants` | `tenant:read` | Platform admins see all; tenant tokens scoped to `token_tenant_id` |
| `GET /api/v1/tenants/{tenantId}` | `tenant:read` | Get tenant details |
| `PATCH /api/v1/tenants/{tenantId}` | `tenant:write` | Optimistic lock update (`name`, `expectedVersion`) |
| `POST /api/v1/tenants/{tenantId}/activate` | `tenant:write` | Activates suspended tenant + emits outbox event |
| `POST /api/v1/tenants/{tenantId}/suspend` | `tenant:write` | Suspends tenant + emits outbox event |

## 3. API Clients & Revocations (`ClientController` — `/api/v1/tenants/{tenantId}`)
| Method & Path | Permission | Notes |
|---|---|---|
| `POST /api/v1/tenants/{tenantId}/clients` | `client:manage` | Creates BCrypt client; returns `plainClientSecret` once |
| `GET /api/v1/tenants/{tenantId}/clients` | `client:manage` | Lists tenant API clients |
| `GET /api/v1/tenants/{tenantId}/clients/{clientUuid}` | `client:manage` | Gets client metadata |
| `POST /api/v1/tenants/{tenantId}/clients/{clientUuid}/rotate-secret` | `client:manage` | Rotates secret with configurable `graceSeconds` (default 900s) |
| `POST /api/v1/tenants/{tenantId}/clients/{clientUuid}/revoke` | `client:manage` | Revokes client + notifies gateways via outbox |
| `POST /api/v1/tenants/{tenantId}/tokens/revoke` | `client:manage` | Revokes specific token `jti` until `expiresAt` |

## 4. Routes (`RouteController` — `/api/v1/tenants/{tenantId}/routes`)
| Method & Path | Permission | Notes |
|---|---|---|
| `POST /api/v1/tenants/{tenantId}/routes` | `route:write` | Validates upstream SSRF host allowlist; HTTP 201 |
| `GET /api/v1/tenants/{tenantId}/routes` | `route:read` | Lists routes ordered by priority |
| `GET /api/v1/tenants/{tenantId}/routes/{routeId}` | `route:read` | Fetches route spec |
| `PUT /api/v1/tenants/{tenantId}/routes/{routeId}` | `route:write` | Updates route with `expectedVersion` |
| `DELETE /api/v1/tenants/{tenantId}/routes/{routeId}` | `route:write` | Soft/hard delete emitting tombstone delta |

## 5. Rate-Limit Policies (`PolicyController` — `/api/v1/tenants/{tenantId}/policies`)
| Method & Path | Permission | Notes |
|---|---|---|
| `POST /api/v1/tenants/{tenantId}/policies` | `policy:write` | Enforces ABAC `max_quota_ceiling`; creates `policy_versions` row |
| `GET /api/v1/tenants/{tenantId}/policies` | `policy:read` | Lists tenant policies |
| `GET /api/v1/tenants/{tenantId}/policies/{policyId}` | `policy:read` | Fetches active policy |
| `GET /api/v1/tenants/{tenantId}/policies/{policyId}/versions` | `policy:read` | Lists immutable historical policy versions |
| `PUT /api/v1/tenants/{tenantId}/policies/{policyId}` | `policy:write` | Bumps version & publishes outbox delta |
| `DELETE /api/v1/tenants/{tenantId}/policies/{policyId}` | `policy:write` | Deletes policy & emits tombstone delta |

## 6. Tenant Observability & Forecasting (`TenantObservabilityController`, `AdminOperationsController`)
| Method & Path | Permission | Notes |
|---|---|---|
| `GET /api/v1/tenants/{tenantId}/leases` | `lease:read` | Lists active/fenced/released quota leases |
| `GET /api/v1/tenants/{tenantId}/quota-windows` | `lease:read` | Inspects `availablePool`, `activeLeased`, `settledConsumed`, `uncertainExpired` |
| `GET /api/v1/tenants/{tenantId}/usage` | `analytics:read` | Bucketed usage query (`from`, `to`, `bucketSeconds`, `page`, `size`) |
| `GET /api/v1/tenants/{tenantId}/audit-logs` | `audit:read` | Search partitioned audit logs (`actorId`, `action`, `from`, `to`) |
| `GET /api/v1/tenants/{tenantId}/forecast` | `analytics:read` | SMA + SES + bounded trend demand prediction (`policyId`) |

## 7. Platform Admin Operations (`AdminOperationsController` — `/api/v1/admin`)
| Method & Path | Permission | Notes |
|---|---|---|
| `GET /api/v1/admin/failed-events` | `admin:operations` | Lists quarantined events (`status=QUARANTINED`, `page`, `size`) |
| `POST /api/v1/admin/failed-events/{id}/replay` | `admin:operations` | Re-ingests a quarantined event |
| `POST /api/v1/admin/retention/archive-export` | `admin:operations` | Writes `.jsonl.gz` archival batch & optional partition purge |
| `GET /api/v1/admin/exports/usage` | `analytics:read` / `admin:operations` | Streams compressed `application/gzip` usage JSONL export |
| `POST /api/v1/admin/keys/rotate` | `admin:operations` | Generates a new active RS256 JWK keypair |
| `POST /api/v1/admin/rbac/roles` | `admin:operations` | Assigns role (`principalId`, `tenantId`, `roleName`) |
| `POST /api/v1/admin/rbac/attributes` | `admin:operations` | Sets ABAC attribute (`principalId`, `tenantId`, `key`, `value`) |
| `GET /api/v1/admin/gateways` | `admin:operations` | Lists registered Tollgate nodes & epochs |
