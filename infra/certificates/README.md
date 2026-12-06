# Sentinel TLS & mTLS Certificate Management

Sentinel secures gRPC channels (`Arbiter <-> Tollgate` on `:9090` and peer RPCs on `:9092`), Arbiter HTTPS/JWKS/Metrics (`:8080`), Tollgate HTTPS ingress (`:8081`), Tollgate mTLS metrics (`:9100`), and Tollgate Sidecar (`:8082` mTLS) using ECDSA P-256 PKCS#8 keys with SAN URIs (`spiffe://sentinel/...`).

## Strict Key Isolation & Zero Fallback Policy

Generated materials under `infra/certificates/generated/` enforce strict access separation:
- `ca-private/ca.key` (`0600` inside `0700`): Root CA signing key. **NEVER mounted into runtime containers.**
- `ca/ca.crt` (`0644`): Public Root CA trust bundle mounted read-only (`/etc/sentinel/certs/ca.crt`).
- `services/<node>/tls.{crt,key}`: Per-service credentials mounted **only** to the owning container at `/etc/sentinel/certs/self:ro`:
  - `arbiter`, `tollgate-1..3`, `tollgate-sidecar`: non-root UID/GID `10001:10001` (`0440` when run as root or `0400` matching host UID / `setfacl`).
  - `prometheus`: non-root UID/GID `65534:65534` (`PROMETHEUS_UID`/`PROMETHEUS_GID`) matching `prom/prometheus:v2.55.1`.
- **Zero Insecure Fallbacks**: `scripts/generate-certs.sh` NEVER falls back to `0444` world-readable keys; it exits non-zero if secure ownership/ACL cannot be established. `scripts/generate-certs.ps1` locks NTFS ACLs (`SetAccessRuleProtection`) to current user, `Administrators`, and `SYSTEM`. Both Go (`gossip.ValidatePrivateKeyFile`) and Java (`SecurityStartupValidator`, `ReloadableTlsProvider`) reject world/group-write key modes at startup and hot-reload.

## Generating Local / Test PKI

Linux/macOS:
```bash
sudo ./scripts/generate-certs.sh infra/certificates/generated all
```

Windows PowerShell (PATH `openssl` or Git OpenSSL):
```powershell
.\scripts\generate-certs.ps1 -OutDir infra/certificates/generated -Target all
```

## Zero-Downtime Certificate Rotation

Re-issue a single service certificate atomically and verify live mTLS handshakes without restarting Arbiter or Tollgate:
```bash
sudo ./scripts/generate-certs.sh infra/certificates/generated tollgate-1
```
