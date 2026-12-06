# ADR-0002: Simplify Infrastructure to PostgreSQL, gRPC, OpenSSL mTLS, and Docker Compose

- **Status:** Accepted (Supersedes original Phase 3, 7, 8, 9, 10, 12 cloud/middleware sprawl)
- **Date:** 2026-12-04
- **Decision Makers:** Sentinel Engineering

## Context

The initial repository design documents (`prompts/phases/` and initial `.cursor/rules/sentinel.md`) proposed an expansive infrastructure stack: Apache Kafka (KRaft/MSK), Redis, Cassandra, Elasticsearch, Amazon S3/Parquet/Athena, Kubernetes, Helm, Terraform (VPC/EKS/RDS/MSK), ArgoCD, Argo Rollouts, cert-manager, Loki, Jaeger, and Chaos Mesh/Litmus.

None of those components had running implementations in the repository, and together they imposed massive operational overhead, vendor lock-in (AWS EKS/MSK/RDS/S3/Athena), duplicated sources of truth, and high local reproduction friction — while all core functional capabilities can be delivered more reliably with a focused stack.

## Decision

Standardize on the approved, cloud-portable stack while **preserving 100% of original functional features**:

1. **PostgreSQL as Sole External Database**:
   - Replaces Cassandra (`usage_events` and `usage_aggregates` using PostgreSQL declarative range partitioning and SQL rollups).
   - Replaces Elasticsearch (`audit_logs` partitioned table with indexed JSONB/B-tree columns and paginated search API).
   - Replaces Redis (revocation lists persisted in PostgreSQL `revoked_tokens` + `api_clients` and pushed over gRPC `PolicyDistributionService` into Tollgate's in-memory cache).
   - Replaces S3 + Parquet + Athena (automated retention + portable gzip-compressed `.jsonl.gz` archival exports via `DataRetentionService` and streaming export API).
2. **PostgreSQL Transactional Outbox + Batched gRPC + Tollgate Disk Spool**:
   - Replaces Kafka (`policy-changes`, `usage-events`, `usage-events-dlq`, `audit-events`) with ACID `outbox_events` polling -> gRPC server-streaming policy/revocation updates, plus Tollgate's durable bounded disk spool -> batched gRPC `ReportUsageBatch` -> PostgreSQL `failed_events` quarantine + replay API.
3. **Statistical Forecasting in Java**:
   - Replaces any ML frameworks with moving averages, exponential smoothing, linear traffic trend estimation, cold-start defaults, and hard budget caps inside `forecast-service`.
4. **Prometheus + Grafana + Structured JSON Logs + W3C Trace Context**:
   - Replaces Loki and standalone Jaeger with structured JSON logging (with secret redaction), W3C `traceparent` + `X-Request-ID` propagation across HTTP/gRPC boundaries, and Prometheus/Grafana dashboards + SLO burn-rate alerts.
5. **Reproducible Local PKI + Hot Reloadable mTLS**:
   - Replaces `cert-manager` with reproducible OpenSSL CA/leaf generation scripts and zero-downtime certificate file reload in Go and Java.
6. **Docker Compose + GitHub Actions + Portable Deploy/Rollback Scripts + Docker Failure Injection**:
   - Replaces Terraform, EKS, Helm, ArgoCD, Argo Rollouts, and Chaos Mesh/Litmus.

## Consequences

### Positive
- One external stateful dependency (PostgreSQL) drastically reduces split-data consistency bugs and operational overhead.
- Entire multi-node distributed platform starts cleanly via `docker compose up --build` with zero cloud accounts.
- Transactional outbox eliminates dual-write drift between database state and distributed policy streams.

### Negative / Tradeoffs
- Single-node Docker Compose deployment does not provide multi-node Kubernetes pod autoscaling or automated L7 canary traffic splitting out of the box; this limitation is documented explicitly alongside portable health-checked deploy/rollback scripts.
- Extremely high write throughput (>100k sustained usage events/sec per instance) would eventually require horizontal PostgreSQL partitioning/sharding or dedicated time-series storage, though batched gRPC ingestion + local aggregation scales cleanly for typical control-plane workloads.
