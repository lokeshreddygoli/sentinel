# Sentinel Chaos & Fault-Injection Suite

Automated fault-injection harness verifying Sentinel's distributed quota conservation, crash recovery, and availability guarantees across a live Docker Compose stack (`postgres`, `arbiter`, `tollgate-1`, `tollgate-2`, `tollgate-3`, `upstream`).

> **Zero-mock invariant:** These chaos scripts run against live containers with real PostgreSQL persistence and real gRPC/SWIM/HTTP traffic. Do **not** run against shared production clusters.

## Automated Experiments (`run-chaos-suite.sh` / `run-chaos-suite.ps1`)

1. **Kill Gateway Mid-Traffic (`SIGKILL` `tollgate-2`)**:
   - Sends concurrent traffic across `tollgate-1..3` under `STRICT` quota `N=30`, kills `tollgate-2`, continues traffic on `tollgate-1` and `tollgate-3`, then restarts `tollgate-2`.
   - Asserts `total_allowed <= 30`, `node_epoch` incremented on restart, prior leases fenced, and clean recovery.
2. **Arbiter Outage & Bounded Standby Window (`stop arbiter`)**:
   - Provisions `BOUNDED_20` policy (`N=50`, budget `60`), warms leases, stops `arbiter`, sends burst traffic triggering local standby + peer borrowing + local fail-closed/429 behavior once exhausted, then restores `arbiter`.
   - Asserts spooled usage events flush on recovery with idempotent deduplication and `total_allowed <= 60`.
3. **PostgreSQL Restart Recovery (`restart postgres`)**:
   - Restarts PostgreSQL while traffic runs, polls `arbiter/actuator/health`, verifies Hikari pool recovery and duplicate usage event deduplication.
4. **Peer Loan Network Partition (`docker network disconnect` / reconnect `tollgate-3`)**:
   - Partitions `tollgate-3` from the Compose bridge network so SWIM detects peer departure and active loans expire as `EXPIRED_UNCERTAIN` without reclaiming lost capacity.
   - Asserts `total_allowed <= strict_quota` after network heal.
5. **Control-Plane Latency / Drop Resilience (`pause` / `unpause arbiter`)**:
   - Freezes `arbiter` briefly via `docker compose pause` / `unpause` during lease renewal loops to verify retry idempotency keys (`acquire`/`renew`) never double-deduct budget.

## Usage

Bash:
```bash
./tests/chaos/run-chaos-suite.sh
```

PowerShell:
```powershell
.\tests\chaos\run-chaos-suite.ps1
```
