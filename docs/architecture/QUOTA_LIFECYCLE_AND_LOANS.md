# Quota Lifecycle, Standby Budget, & Peer Loan Protocol

## 1. Enforcement Modes & Authorized Window Budget

For any policy quota limit $Q$ and window $[W_{\text{start}}, W_{\text{end}})$:

| Enforcement Mode | Authorized Budget $B$ | Standby Allowance Distribution |
|---|---|---|
| `STRICT` | $B = Q$ | $0$ (hard fail/deny on empty regular + borrowed capacity) |
| `BOUNDED_5` | $B = Q + \lfloor 0.05 Q \rfloor$ | Partitioned from $B - Q$ only during window allocation |
| `BOUNDED_20` | $B = Q + \lfloor 0.20 Q \rfloor$ | Partitioned from $B - Q$ only during window allocation |

In Arbiter (`quota_windows`), the conservation invariant holds inside one database transaction:

$$\text{available\_pool} + \text{active\_leased} + \text{settled\_consumed} + \text{uncertain\_expired} = B$$

Flyway `V5__window_overlap_and_policy_boundaries.sql` enforces `chk_quota_windows_no_overlap` (`EXCLUDE USING gist (policy_id WITH =, tstzrange(window_start, window_end, '[)') WITH &&)`), preventing overlapping windows even when `quota_window_seconds` changes dynamically.

## 2. Gateway Lease, Shard Bounds & Tombstone Retention (`tollgate/tokenbucket`)

Each active `LeaseState` maintains strictly separate counters (`Allocated`/`Consumed`, `StandbyAllocated`/`StandbyConsumed`, `LoanedOut`, and `EffectiveCap`/`HasPolicyCap`). Each shard enforces `maxBucketsPerShard` and `maxRetiredPerShard` without evicting active-window leases or active loans (`DenyCapacityExceeded` / HTTP `503`). `EnsureLeaseSync` closes and releases superseded active leases when policy version changes before syncing the replacement version.

`borrowedLoanTombstone` retention rules in `tollgate/tokenbucket/limiter.go`:
- `pruneBorrowedTombstonesLocked` retains tombstones strictly until `max(WindowEnd, ExpiresAt) + 2*time.Minute` and never evicts active replay-protection tombstones early.
- All retired/rejected tombstone inserts route through `insertBorrowedTombstoneLocked` honoring `maxRetiredPerShard` (failing `ApplyBorrowedLoan` with `SHARD_CAPACITY_EXCEEDED` and `TerminalRecorded: false` if tombstone capacity is full).
- `ApplyBorrowedLoan` validates `WindowStart`/`WindowEnd`/`ExpiresAt` and checks expired/stale-policy/window-mismatch before allocating a `bucketEntry`.

## 3. Atomic Peer Loan Idempotency, Grant Validation & `ApplyBorrowedLoanResult` (`tollgate/gossip` + `tokenbucket`)

1. **Atomic Server Idempotency (`LoanManager.RequestLoan`)**: Requests are serialized per `(BorrowerNodeId, BorrowerEpoch, IdempotencyKey)` across payload fingerprint comparison, active lease validation, `ReserveForLoanWithEpoch`, and `reqIdemCache` outcome persistence (`Granted: true` or deterministic rejection). Reusing an idempotency key with conflicting parameters fails with `codes.AlreadyExists`.
2. **Full Response Validation & Bounded Quarantine (`LoanManager.TryBorrow`)**: `validateBorrowGrantResponse` validates all 14 wire grant fields (`LoanId`, `BorrowerNodeId`, `BorrowerEpoch`, `LenderNodeId`, `TenantId`, `RouteId`, `PolicyId`, `PolicyVersion`, `SourceLeaseId`, bounded `GrantedAmount`, `WindowStart`, `WindowEnd`, future `ExpiresAt <= WindowEnd`). Invalid or mismatched grants enter bounded `invalidQuarantine` (`maxQuarantineEntries = 1024`) without emitting `AckLoanGrant` or `ReturnLoan`.
3. **Structured Grant Application Outcome (`Engine.ApplyBorrowedLoan`)**: Executed **before** `AckLoanGrant`, returning `ApplyBorrowedLoanResult` (`Status`, `Accepted`, `AcceptedBefore`, `Consumed`, `Remaining`, `TerminalRecorded`, `Reason`):
   - `APPLIED`: Newly attached grant (`Accepted: true`, `Consumed: 0`).
   - `DUPLICATE`: Active untouched duplicate delivery (`AcceptedBefore: true`, `Consumed: 0`).
   - `DUPLICATE_PARTIAL`: Duplicate delivery after partial consumption (`AcceptedBefore: true`, live `Consumed` updated directly inside `deductQuotaLocked`, `Remaining = GrantedAmount - Consumed`).
   - `TERMINAL`: Exhausted, frozen, expired, or policy/window-superseded grant (`AcceptedBefore`, `Consumed` preserved, `TerminalRecorded: true` when anti-replay tombstone persisted).
   - `INVALID`: Mismatched borrower identity/epoch, expired new grant, stale version, window mismatch, or full shard (`SHARD_CAPACITY_EXCEEDED` leaves `TerminalRecorded: false`).
4. **Safe Unapplied Return Guard (`shouldSafelyReturnRejectedGrant`)**: `TryBorrow` emits `ReturnLoan(0, GrantedAmount)` **only** when `res.TerminalRecorded && !res.AcceptedBefore && res.Consumed == 0 && grant.BorrowerEpoch == NodeEpoch` (so capacity-exceeded unrecorded grants, previously accepted, partially consumed, duplicate, terminal, or pre-restart grants are never refunded). Unreturned lent loans retire permanently as `EXPIRED_UNCERTAIN` on lender expiry.
