# Phase 3 — Infrastructure

Reference `.cursor/rules/sentinel.md`.

**Objective:** Local dev parity with production topology, so "works on
my machine" actually means something.

**Key decisions:**
- `docker-compose.yml`: Kafka (KRaft mode, no ZooKeeper), Postgres,
  Redis, a 3-node Tollgate mesh (to exercise gossip locally), single
  Arbiter instance.
- Kubernetes: separate Helm charts per service — not one mega-chart.
- Terraform: modules for VPC/subnet, EKS, RDS Postgres, MSK — one
  module per AWS service, environment-specific `tfvars`.
- cert-manager + private CA for mTLS between Tollgate↔Arbiter and
  Tollgate↔Tollgate gossip.

**What gets built:** `infra/docker-compose/`, `infra/helm/*/Chart.yaml`
skeletons, `infra/terraform/modules/{vpc,eks,rds,msk}`, a working local
`docker-compose up` that produces a 3-node gossip mesh talking to a
single Arbiter — the first thing that should actually run.

**Failure case:** cert rotation — mTLS certs expiring mid-operation
shouldn't take down the gossip mesh.

## Suggested milestone breakdown
1. Docker Compose: Postgres + Kafka (KRaft)
2. Docker Compose: single Arbiter instance
3. Docker Compose: 3-node Tollgate mesh
4. Helm chart skeletons per service
5. Terraform VPC module
6. Terraform EKS module
7. Terraform RDS + MSK modules
8. cert-manager + private CA, mTLS wiring
9. Cert rotation strategy
