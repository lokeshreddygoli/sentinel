# Phase 10 — Chaos Engineering

Reference `.cursor/rules/sentinel.md`.

**Objective:** Prove the Phase 1 promises under actual failure, not
just architecture-diagram assertion.

**Experiments, each testing a specific claim from earlier phases:**

| Experiment | Claim under test |
|---|---|
| Kill a Tollgate node | Gossip mesh detects (suspicion→dead), traffic reroutes, no enforcement gap |
| Kill Arbiter entirely for 10 min | Tollgate keeps enforcing on cached policy (Phase 1 circuit breaker) |
| Partition Tollgate mesh into two halves | Each half enforces independently, reconciles on heal, no double-loan |
| Kill Kafka | Usage events buffer/drop per policy, enforcement unaffected (Phase 7) |
| Kill Postgres primary | Arbiter degrades to read-only/cached mode, doesn't crash-loop |
| Simulate split-brain | Confirm it can't actually happen — Arbiter has one Postgres writer by construction |

**What gets built:** chaos experiments as code (Chaos Mesh or Litmus on
the Kubernetes cluster), a runbook per experiment with
expected-vs-actual SLO impact, gameday process.

## Suggested milestone breakdown
1. Chaos Mesh / Litmus setup on the cluster
2. Experiment: kill a Tollgate node
3. Experiment: kill Arbiter for 10 min
4. Experiment: partition the gossip mesh
5. Experiment: kill Kafka
6. Experiment: kill Postgres primary
7. Split-brain absence verification + writeup
8. Runbooks + gameday process doc
