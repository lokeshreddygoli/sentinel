# Phase 7 — Distributed Communication

Reference `.cursor/rules/sentinel.md`.

**Objective:** Make Kafka/gRPC/protobuf usage disciplined — retries and
DLQs aren't optional, they're what stops a downstream outage from
becoming an upstream one.

**Key decisions:**
- Topics: `usage-events` (high volume, short retention), `policy-changes`
  (low volume, compacted — latest policy per key), `audit-events` (long
  retention, feeds Elasticsearch).
- Idempotent producers + dedup key (tenant+route+timestamp-bucket) so
  usage events aren't double-counted on producer retry.
- DLQ: a malformed/unprocessable usage event goes to
  `usage-events-dlq` with enough context to replay — never silently
  dropped or crash-looping the consumer.
- gRPC bidirectional stream for Config Distribution with keepalive +
  reconnect-with-backoff on the Tollgate side.

**What gets built:** Kafka topic provisioning, producer/consumer
wrappers with idempotency + DLQ built in, gRPC streaming contract with
reconnect logic.

**Interview question:** "What happens if Kafka is down for 10 minutes?"
— usage events buffer locally in Tollgate's `eventEmitter` (bounded,
oldest-drop past a size limit); enforcement is entirely unaffected
since usage reporting is decoupled from the enforcement decision.

## Suggested milestone breakdown
1. Kafka topic provisioning (Terraform/Helm)
2. Idempotent producer wrapper + dedup key
3. Consumer wrapper + offset management
4. DLQ implementation + replay tooling
5. gRPC streaming contract (proto)
6. gRPC client reconnect-with-backoff
7. Local bounded buffer for Kafka-down scenario
