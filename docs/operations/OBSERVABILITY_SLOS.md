# Observability, Structured Logging & SLOs

## 1. Metrics Exported

| Service | Endpoint | Exported Metrics | Transport & Auth Mode |
|---|---|---|---|
| **Arbiter** (`:8080`) | `/actuator/prometheus` | `sentinel_arbiter_outbox_pending`, `sentinel_arbiter_lease_allocation_failures_total`, `sentinel_arbiter_lease_expired_total`, `sentinel_arbiter_usage_events_accepted_total`, `sentinel_arbiter_usage_events_deduplicated_total`, `sentinel_arbiter_usage_events_quarantined_total`, `http_server_requests_seconds_*` | Dev HTTP (`prometheus.yml`); Prod HTTPS + HTTP Basic `ROLE_METRICS_SCRAPER` (`prometheus.mtls.yml`, `password_file: /run/secrets/prometheus_metrics_password`) |
| **Tollgate Gateway** (`:9100`, host `:9101..9103`) | `/metrics` | `sentinel_gateway_requests_total{decision,status}`, `sentinel_gateway_enforcement_duration_seconds`, `sentinel_gateway_policy_synced`, `sentinel_gateway_policy_staleness_seconds`, `sentinel_gateway_active_buckets`, `sentinel_gateway_spool_utilization_ratio`, `sentinel_gateway_gossip_alive_peers` | Dev HTTP (`prometheus.yml`); Prod HTTPS + mTLS client cert (`METRICS_TLS_ENABLED=true`, `METRICS_TLS_CLIENT_CA_PATH=/etc/sentinel/certs/ca.crt`) |
| **Tollgate Sidecar** (`:8082`, host `127.0.0.1:8092`) | `/metrics` | `sentinel_sidecar_authorize_requests_total{decision,status}`, `sentinel_sidecar_enforcement_duration_seconds` | Dev HTTP (`prometheus.yml`); Prod HTTPS + mTLS client cert (`HTTP_TLS_CLIENT_CA_PATH=/etc/sentinel/certs/ca.crt`) |

Configuration files:
- Dev Prometheus config: `infra/monitoring/prometheus.yml`
- Production TLS/auth Prometheus config: `infra/monitoring/prometheus.mtls.yml`
- Alert rules & Grafana: `infra/monitoring/alerts.yml`, `infra/monitoring/grafana/provisioning/`, `infra/monitoring/grafana/dashboards/sentinel-overview.json`

## 2. Service Level Objectives & Alert Rules (`alerts.yml`)

| SLO / Signal | Alert Name | Threshold |
|---|---|---|
| Gateway Availability | `SentinelGatewayHigh5xxRate` | `5xx / total > 1%` over 5m for 2m |
| Enforcement Latency | `SentinelGatewayEnforcementLatencyHighP99` | `p99 > 5ms` over 5m for 3m |
| Bounded Policy Staleness | `SentinelPolicyCacheStale` | `staleness > 120s` or `synced == 0` for 1m |
| Usage Spool Pressure | `SentinelUsageSpoolNearFull` | `spool_utilization_ratio > 0.85` for 1m |
| SWIM Mesh Health | `SentinelGossipPeerDegraded` | `alive_peers < 2` for 1m |
| Control-Plane Outbox | `SentinelArbiterOutboxBacklog` | `outbox_pending > 100` for 2m |
| Usage Quarantine | `SentinelArbiterUsageQuarantineSpike` | `rate(quarantined[5m]) > 0.1/s` for 2m |

## 3. Structured Logging & Correlation
- **Arbiter (`logback-spring.xml`)**: Emits redacted JSON lines (`RedactingJsonMessageConverter` + `SensitiveDataRedactor`) containing `timestamp`, `level`, `service`, `trace_id`, `span_id`, `request_id`, `tenant_id`, `gateway_id`, and `message`.
- **Tollgate (`cmd/gateway`, `cmd/sidecar`)**: Uses `log/slog` JSON handler recording `requestId`, `traceId`, `tenantId`, `errorCode`, `status`, `gatewayId`.
- **Trace Correlation**: `TraceCorrelationFilter` + `proxy/Server.handleProxy` preserve/generate W3C `traceparent` and `X-Request-ID` headers across Client -> Tollgate -> Upstream and Tollgate -> Arbiter. Use `scripts/correlate-logs.sh` / `.ps1` to trace a request across all Compose containers.
