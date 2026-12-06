# ADR-0003: Conservative Quota Conservation, Fencing, and Single-Owner Peer Loan State Machine

- **Status:** Accepted (Supersedes naive 5-second TTL loan auto-reclamation in original Phase 6 spec)
- **Date:** 2026-12-04
- **Decision Makers:** Sentinel Engineering

## Context

The initial design rules stated: *"Loans between gossip peers are TTL-bounded (~5s) and expire rather than requiring an explicit release message."*

Under strict global quota enforcement (`STRICT`), that assumption creates a **double-spending bug**: if Lender A lends 100 tokens to Borrower B with a 5s TTL, and B either consumes 80 tokens or becomes network-partitioned, A automatically reclaiming those 100 tokens after 5s allows A + B to consume up to 180 tokens from a 100-token allocation. Similarly, blindly reclaiming an expired Arbiter lease after its TTL expires when a partitioned or restarted Tollgate node may have consumed tokens before disconnecting violates quota conservation.

## Decision

1. **Disjoint Accounting in PostgreSQL (`quota_windows`)**:
   Every token in `authorized_budget(Q, mode)` belongs to exactly one state:
   `available_pool + active_leased + settled_consumed + uncertain_expired = authorized_budget`.
2. **Conservative Lease Expiry & Epoch Fencing**:
   - Each Tollgate instance generates a strictly increasing/unique `node_epoch` on startup and registers with Arbiter. If a gateway restarts with a new epoch, all previous-epoch active leases for that `gateway_id` are immediately fenced to `EXPIRED_UNCERTAIN` — unconfirmed capacity moves to `uncertain_expired`, NEVER back to `available_pool`.
   - When an active lease passes `expires_at + grace`, Arbiter transitions it to `EXPIRED_UNCERTAIN` and moves unconfirmed capacity to `uncertain_expired`. Capacity returns to `available_pool` ONLY on an explicit `ReleaseLease` after the gateway has locally frozen its lease (`CLOSED`) and reported exact `final_consumed`.
3. **Bounded Overshoot Coordination**:
   - `STRICT`: `authorized_budget = Q`, `standby_allowance = 0`.
   - `BOUNDED_5`: `authorized_budget = Q + floor(0.05 * Q)`.
   - `BOUNDED_20`: `authorized_budget = Q + floor(0.20 * Q)`.
   - All gateway regular leases and standby partition allowances draw from PostgreSQL's single `authorized_budget` pool so N gateways can NEVER multiply overshoot allowances independently.
4. **Explicit Peer Loan Ownership State Machine**:
   - `REQUESTED` -> `RESERVED_GRANTED` (lender atomically subtracts `amount` locally) -> `ACTIVE_ON_BORROWER` -> `RETURNED_RECONCILED` (only after borrower freezes loan and sends `ReturnLoan(consumed, unused)`) OR `EXPIRED_UNCERTAIN` (lender never auto-reclaims unconfirmed loaned tokens!).

## Consequences

### Positive
- Mathematically provable quota conservation across partitions, crashes, restarts, duplicate RPCs, and out-of-order acknowledgements.
- Strict mode never exceeds `Q`; bounded modes never exceed `Q + floor(r * Q)`.

### Negative / Tradeoffs
- Under a hard crash or permanent partition mid-lease/mid-loan, unconfirmed capacity remains locked in `uncertain_expired` for the remainder of that quota window (sacrificing peak utilization to preserve correctness).
