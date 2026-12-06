# Security Review

Run this for anything touching auth, tenant boundaries, or the network
edge (Phase 4, Phase 6 gateway, Phase 7 mTLS/Kafka).

```
Follow .cursor/rules/sentinel.md

Security review:
<file(s) or module>

Check specifically for
• Tenant isolation — can one tenant's request path ever read/affect
  another tenant's data or quota?
• AuthN/AuthZ — is every endpoint checking the JWT and RBAC/ABAC rules,
  not just the ones that "obviously" need it?
• Token handling — no tokens logged, no tokens in error messages, TTLs
  respected, revocation/denylist path actually checked
• mTLS — is this code path actually inside the trust boundary it
  assumes it's in?
• Input validation — especially anything coming from gRPC/Kafka
  payloads, which are less trustworthy than typed internal calls
• Secrets — nothing hardcoded, nothing in version control
• Injection — SQL, log injection, header injection

List findings by severity. Do not fix silently — propose fixes and let
me confirm before applying.
```
