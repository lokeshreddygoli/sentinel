# Quota Correctness & Distributed Safety Invariants

This document defines the non-negotiable mathematical and protocol invariants governing Sentinel's quota accounting across Arbiter (PostgreSQL) and Tollgate (Gateway / Sidecar / Peer Loan mesh).

## 1. Rate Limit vs. Global Quota Separation

- **Local Rate/Burst Limit** (`requests_per_second`, `burst_capacity`): Enforced by Tollgate's sharded in-memory token bucket (`tollgate/tokenbucket`). Controls short-term traffic pacing.
- **Global Quota Budget** (`quota_limit` $Q$, `quota_window_seconds` $W$, `enforcement_mode`): Enforced globally by Arbiter's PostgreSQL ledger over fixed UTC-aligned tumbling windows $[w_{\text{start}}, w_{\text{end}})$ where $w_{\text{start}} = \lfloor t / W \rfloor \cdot W$.
- **Invariant I1 (Non-Minting)**: Time-based token replenishment in the local token bucket NEVER creates global quota credits. A request of cost $c \ge 1$ is permitted if and only if **both** `rateBucket.tokens >= c` and `activeLease.remainingCredits >= c` hold atomically inside the same shard lock.

## 2. Global Budget & Enforcement Modes

For any `(tenant_id, policy_id, window_start)` with configured `quota_limit` $Q \ge 0$:

$$
B(Q, \text{mode}) =
\begin{cases}
Q & \text{if mode} = \text{STRICT} \\
Q + \lfloor 0.05 \times Q \rfloor & \text{if mode} = \text{BOUNDED\_5} \\
Q + \lfloor 0.20 \times Q \rfloor & \text{if mode} = \text{BOUNDED\_20}
\end{cases}
$$

- **Invariant I2 (Strict Global Bound)**: In `STRICT` mode, total successful request cost across all gateways in window $[w_{\text{start}}, w_{\text{end}})$ is strictly $\le Q$. Standby emergency allowance is $0$.
- **Invariant I3 (Bounded Overshoot Aggregate Bound)**: In `BOUNDED_5` and `BOUNDED_20`, all regular lease allocations and any pre-authorized emergency standby slices across **all** gateways draw from the **single** `authorized_budget` $B(Q, \text{mode})$ in PostgreSQL. Total successful consumption across all gateways never exceeds $B(Q, \text{mode})$. Gateways never multiply overshoot allowances independently.

## 3. Quota Conservation Ledger (PostgreSQL)

Every row in `quota_windows` satisfies:

$$
\text{available\_pool} + \sum_{\ell \in \text{ACTIVE}} \ell.\text{allocated\_amount} + \text{settled\_consumed} + \text{uncertain\_expired} = \text{authorized\_budget}
$$

with all terms $\ge 0$ (enforced by database `CHECK` constraints and row-level `SELECT ... FOR UPDATE` locks).

- **Invariant I4 (Idempotent Allocation)**: `AcquireLease` carries `(gateway_id, node_epoch, idempotency_key)` with a PostgreSQL unique constraint. Retries return the original lease rather than double-allocating.
- **Invariant I5 (Epoch Fencing on Restart)**: Each Tollgate process generates a monotonically unique `node_epoch` at startup. When Arbiter observes `new_epoch > registered_epoch` for a `gateway_id`, all active leases for `gateway_id` with `node_epoch < new_epoch` are immediately transitioned to `EXPIRED_UNCERTAIN`; unconfirmed credits move to `uncertain_expired` (never `available_pool`).
- **Invariant I6 (Conservative Expiry)**: A lease passing `expires_at + grace` without an explicit fenced `ReleaseLease` transitions to `EXPIRED_UNCERTAIN`. Its unconfirmed credits `(allocated_amount - last_reported_consumed)` move to `uncertain_expired` and are NEVER reallocated within the same window.
- **Invariant I7 (Safe Return)**: `ReleaseLease` is valid only after the gateway locally sets the lease state to `CLOSED` (preventing further local consumption) and reports `final_consumed`. Only `allocated_amount - final_consumed` returns to `available_pool`, and duplicate `ReleaseLease` calls are idempotent.

## 4. Peer-to-Peer Quota Borrowing (Single-Owner State Machine)

Loans transfer already-authorized lease credits between peers in the same `(tenant_id, policy_id, window_start)`.

States on Lender / Borrower:
1. `REQUESTED`: Borrower requests `amount` with unique `(borrower_node_id, idempotency_key)`.
2. `RESERVED_GRANTED`: Lender atomically deducts `amount` from its own active lease `remaining_credits` BEFORE transmitting `LoanGrant` (with `loan_id`, `lender_epoch`, `borrower_epoch`, `expires_at = min(now + loanTTL, lenderLease.expires_at)`).
3. `ACTIVE_ON_BORROWER`: Borrower validates `window_start`, `borrower_epoch`, `!expired`, and `policy_version`, then adds `amount` to its local loan credit balance.
4. `RETURNED_RECONCILED`: When the loan drains or hits `expires_at`, borrower freezes the loan locally (`frozen = true`), computes `unused = remaining`, and sends `ReturnLoan(loan_id, consumed, unused)`. Lender verifies `consumed + unused == amount` and `lenderLease` is still active in the same window/epoch, then credits `unused` back once (`RETURNED_RECONCILED`).
5. `EXPIRED_UNCERTAIN`: If `ReturnLoan` is never received by `expires_at + grace`, lender retires the loan WITHOUT reclaiming `amount`.

- **Invariant I8 (No Double-Spend on Loans)**: At no instant in time can both Lender and Borrower consider the same token available to spend. Expired unreturned loans never revert capacity to the lender automatically.

## 5. Partition & Policy Update Semantics

- **Invariant I9 (Partition Availability Bound)**: While Arbiter is unreachable, Tollgate continues enforcing valid cached policies within remaining active lease credits (`remaining_credits > 0 && now < expires_at`). Once exhausted or expired, requests receive HTTP `429` (or `503` if policy snapshot is absent/expired beyond max staleness).
- **Invariant I10 (Monotonic Policy Version)**: Tollgate ignores any incoming policy update with `version < cached.version`. Policy reductions clamp unused local lease credits downward (`new_cap = max(0, new_quota_limit - consumed)` if reduced below local holding) and apply immediately upon stream delivery.
- **Invariant I11 (Disconnected Revocation Bound)**: Revocations (client/token/tenant suspension) propagate immediately over the persistent gRPC stream to connected gateways; disconnected gateways honor revocation upon reconnect or when short-lived JWTs expire (`max_ttl` default 10 minutes).
