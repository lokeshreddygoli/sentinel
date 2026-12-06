# infra/

Deployment, observability, and PKI assets for Sentinel using Docker Compose, OpenSSL PKI scripts, and Prometheus/Grafana.

| Path | Tooling | Purpose |
|---|---|---|
| `docker-compose/` | Docker Compose (`docker-compose.yml`, `docker-compose.mtls.yml`, `.env.example`) | Parameterized `SENTINEL_IMAGE_TAG` 3-gateway stack + Postgres 16 + Arbiter + Upstream + Prometheus + Grafana + optional Sidecar profile |
| `certificates/` | OpenSSL (`scripts/generate-certs.{sh,ps1}`) | Isolated CA/service mTLS layout guide (`ca-private/ca.key` unmounted; per-service `10001:10001` mounts) |
| `monitoring/` | Prometheus & Grafana | Scrape config (`prometheus.yml`), SLO burn-rate alerts (`alerts.yml`), and overview dashboard provisioning |
