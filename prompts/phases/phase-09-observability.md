# Phase 9 — Observability

Reference `.cursor/rules/sentinel.md`.

**Objective:** SLO/SLI-driven, not dashboard-for-its-own-sake — define
what "healthy" means numerically before building the dashboards that
show it.

**Key decisions:**
- SLIs: p99 enforcement decision latency (target: sub-millisecond,
  in-process), policy propagation latency, loan protocol success rate
  under peer failure.
- SLOs derived from SLIs, with error budgets — this is what makes
  Phase 10's chaos experiments meaningful.
- OpenTelemetry across the Java/Go boundary (W3C traceparent
  propagation through gRPC metadata and Kafka headers).
- Prometheus + Grafana for metrics, Loki for logs, Jaeger for traces,
  Alertmanager wired to error-budget burn rate, not raw thresholds.

**What gets built:** OTel instrumentation for both languages, Grafana
dashboards mapped 1:1 to defined SLOs, alerting rules tied to
error-budget burn rate.

## Suggested milestone breakdown
1. Define SLIs + SLOs + error budgets (doc, not code)
2. OTel instrumentation: Arbiter (Java)
3. OTel instrumentation: Tollgate (Go)
4. Trace propagation across gRPC + Kafka headers
5. Prometheus metrics export
6. Grafana dashboards per SLO
7. Alertmanager rules: error-budget burn rate
