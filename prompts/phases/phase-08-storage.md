# Phase 8 — Storage

Reference `.cursor/rules/sentinel.md`.

**Objective:** Get schema, indexing, and partitioning right before
volume makes it expensive to fix.

**Key decisions:**
- Postgres: tenants, policies, RBAC/ABAC rules, lease ledger —
  normalized, `tenant_id` indexed everywhere, row-level security
  considered for defense-in-depth.
- Usage history: start on Postgres with time-based partitioning, with
  an explicit documented threshold that triggers Cassandra migration —
  write it into an ADR now, not "later."
- Elasticsearch: audit log/dashboard query store only — never a source
  of truth, always rebuildable from Kafka's `audit-events` topic.
- S3: cold storage past retention window, Parquet format for cheap
  analytical queries (Athena-compatible).

**What gets built:** Postgres schema + migrations, partitioning
strategy for usage tables, Elasticsearch index templates, the
Cassandra-graduation ADR with concrete trigger metrics.

**Failure case:** a partition-key hot-spot (one huge tenant dominating
writes) caught by a metric/alert before it degrades the whole table.

## Suggested milestone breakdown
1. Postgres schema: tenants, policies, RBAC/ABAC
2. Postgres schema: lease ledger
3. Migrations tooling (Flyway/Liquibase)
4. Usage-history time-based partitioning
5. Cassandra-graduation ADR + trigger metrics
6. Elasticsearch index templates
7. S3 cold-storage + Parquet export
8. Hot-spot detection metric/alert
