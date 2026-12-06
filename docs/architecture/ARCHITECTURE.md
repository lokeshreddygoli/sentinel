# Sentinel System Architecture

Sentinel is a two-plane distributed API rate-limiting and global quota management platform:

1. **Control Plane — Arbiter (`arbiter/`, Java 21 / Spring Boot 3.4.3 / PostgreSQL 16)**
   - **Authoritative Registry**: Manages tenants, OAuth2 API clients (`BCrypt` secrets, secret rotation grace windows, JWT signing keypairs via `JwtSigningKeyService`, JTI revocations), route matchers, versioned rate/quota policies, and RBAC + ABAC policies.
   - **Lease Ledger & Reclamation**: Enforces transactional quota allocation (`quota_windows`, `quota_leases`, `lease_renew_operations`) with serializable/row-locked ledger accounting and monotonic epoch fencing across gateway restarts.
   - **Demand Forecasting**: `StatisticalForecastService` applies SMA, exponential smoothing (SES), and bounded trend slope to `usage_aggregates` buckets to advise lease chunk sizes (`ForecastSizingPort`) without ever expanding authorized window budgets.
   - **Transactional Outbox & Streaming**: Commits policy/route/tenant/revocation changes atomically with `outbox_events` and streams ordered deltas + heartbeats over bidirectional/server-streaming gRPC (`PolicyStreamHub`, `PolicyDistributionService`).
   - **Usage Ingestion & Governance**: Deduplicates gateway usage reports by `(gateway_id, node_epoch, sequence_no)`, rolls up analytics (`usage_aggregates`), quarantines malformed events (`failed_events`), archives/streams gzip JSONL (`DataRetentionService`), and records immutable `audit_logs`.

2. **Data Plane — Tollgate (`tollgate/`, Go 1.26)**
   - **Local Token Bucket & Lease Engine (`tollgate/tokenbucket`)**: Sharded in-memory limiter executing zero-allocation (`0 B/op`) checks against local RPS/burst limits, active regular lease allowance, borrowed peer loans, and bounded standby budget.
   - **Peer Mesh & Quota Borrowing (`tollgate/gossip`)**: Optional SWIM cluster discovery (`hashicorp/memberlist`, AES-encrypted messages) paired with authenticated gRPC `PeerLoanService` (`RequestLoan`, `AckLoanGrant`, `ReturnLoan`) featuring unique loan IDs and single-owner state transitions.
   - **Sidecar & Proxy Runtime (`tollgate/sidecar`, `tollgate/gateway`)**: Provides JWKS-cached RS256 verification, prefix/exact route resolution with tombstone-guarded policy cache, crash-safe JSONL WAL spool (`usage/spool.go`), `/v1/authorize` sidecar API (`cmd/sidecar`), and hardened HTTP reverse proxy with SSRF host validation (`cmd/gateway`).

## Design Principles
- **Zero-dependency hot path**: Incoming client requests never wait on PostgreSQL, Arbiter RPCs, or peer RPCs before allowing or rejecting a request.
- **Safety over optimism**: Unknown or unreturned leases/loans fail conservative (`EXPIRED_UNCERTAIN`) and are subtracted from reusable pool capacity rather than risk violating strict or bounded quota budgets.
- **Minimal operational footprint**: PostgreSQL + gRPC + OpenSSL + Prometheus/Grafana replace Kafka, Redis, Cassandra, Elasticsearch, Kubernetes, Terraform, Loki, and ML pipelines.
