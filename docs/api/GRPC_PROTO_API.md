# gRPC & Protobuf API Reference

All protobuf contracts reside under `proto/sentinel/v1/` and pass `buf lint`. Generated bindings output to `tollgate/gen/sentinel/v1/` and Arbiter Gradle `:common`.

## 1. `PolicyDistributionService` (`proto/sentinel/v1/policy.proto`)
Runs on Arbiter gRPC (`:9090`), protected by `GatewayAuthServerInterceptor` and `ReloadableTlsProvider` (mTLS in prod, shared-secret header in `dev`).

- `GetPolicySnapshot(GetPolicySnapshotRequest) returns (GetPolicySnapshotResponse)`
  Returns authoritative full snapshot (`tenants`, `routes`, `policies`, active `revocations`) with monotonic `snapshot_sequence`.
- `StreamPolicies(StreamPoliciesRequest) returns (stream StreamPoliciesResponse)`
  Pushes an initial snapshot (or resumes from `last_applied_sequence`), ordered `PolicyDelta` messages (`UPSERT`/`DELETE` tombstones), `RevocationEntry`, and periodic `Heartbeat` keepalives so gateways detect control-plane staleness.
- `AckPolicyEvent(AckPolicyEventRequest) returns (AckPolicyEventResponse)`
  Records gateway `last_applied_policy_seq` for visibility in `/api/v1/admin/gateways`.

## 2. `LeaseService` (`proto/sentinel/v1/lease.proto`)
- `RegisterGateway(RegisterGatewayRequest) returns (RegisterGatewayResponse)`
  Registers gateway `(gateway_id, node_epoch, advertise_addr, peer_rpc_addr)`. Strictly monotonically rejects lower epochs and fences all active leases owned by prior epochs (`LEASE_STATUS_FENCED`).
- `AcquireLease(AcquireLeaseRequest) returns (AcquireLeaseResponse)`
  Allocates time-bounded lease capacity from `quota_windows` (`AllocatedAmount` + optional bounded `StandbyAllowance`), checking `PolicyVersion` compatibility and persisting `idempotency_key`. Returns `CurrentPolicyVersion`.
- `RenewLease(RenewLeaseRequest) returns (RenewLeaseResponse)`
  Locks the active lease row (`FOR UPDATE`) prior to checking `lease_renew_operations` idempotency, reconciles reported consumption (`RegularConsumed`, `StandbyConsumed`), and tops up regular allowance if pool budget allows.
- `ReleaseLease(ReleaseLeaseRequest) returns (ReleaseLeaseResponse)`
  Transitions `ACTIVE` lease to `RELEASED` (idempotent on `(lease_id, idempotency_key)`), returning unused regular allowance to `available_pool` while keeping `regular_consumed`, `standby_consumed`, and `uncertain_loaned` debited against `authorized_budget`.

## 3. `UsageIngestionService` (`proto/sentinel/v1/usage.proto`)
- `ReportUsageBatch(ReportUsageBatchRequest) returns (ReportUsageBatchResponse)`
  Processes batched `UsageEvent` records idempotently using `usage_dedup_keys` `(gateway_id, node_epoch, sequence_no)`.
  Returns per-event arrays (`acked_event_ids`, `quarantined_event_ids`, `retryable_event_ids`) so Tollgate never deletes unacknowledged or transiently failed events.

## 4. `PeerLoanService` (`proto/sentinel/v1/peer.proto`)
Runs on each Tollgate node (`:9092`), protected by TLS 1.3 mTLS (`ClientAuth: RequireAndVerifyClientCert`) or dev shared-secret metadata interceptor.
- `RequestLoan(RequestLoanRequest) returns (RequestLoanResponse)` — Atomically reserves spare regular capacity (`RESERVED_GRANTED`) matching exact `window_start` and `policy_version`, keyed by `loan_id` and `(borrower_node_id, idempotency_key)`.
- `AckLoanGrant(AckLoanGrantRequest) returns (AckLoanGrantResponse)` — Promotes grant to `ACTIVE_GRANTED`.
- `ReturnLoan(ReturnLoanRequest) returns (ReturnLoanResponse)` — Returns unused borrowed quota once per `loan_id` (`RETURNED_RECONCILED`), flagging duplicate retries without double-crediting or rejecting late returns on `EXPIRED_UNCERTAIN` loans.
