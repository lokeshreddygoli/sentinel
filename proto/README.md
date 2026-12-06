# proto/

Shared Protocol Buffer contracts for Sentinel, managed with `buf`.

## Packages

- `sentinel/v1/common.proto` — Tenant, route, policy, enforcement mode, and revocation types.
- `sentinel/v1/policy.proto` — `PolicyDistributionService` (snapshot, streaming deltas/tombstones, acks).
- `sentinel/v1/lease.proto` — `LeaseService` (gateway registration/fencing, lease acquisition, renewal, safe release).
- `sentinel/v1/usage.proto` — `UsageIngestionService` (batched at-least-once reporting with sequence deduplication).
- `sentinel/v1/peer.proto` — `PeerLoanService` (Tollgate-to-Tollgate single-owner quota loan protocol).

## Code Generation & Verification

From `proto/`:

```bash
buf lint
buf generate
```

Arbiter (Java) generates protobuf & gRPC classes directly during Gradle build (`:common:generateProto`) from `../proto/sentinel/v1/*.proto`.
Tollgate (Go) consumes the generated packages under `tollgate/gen/sentinel/v1`.
