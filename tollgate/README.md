# tollgate/

Go 1.26 data plane (`go.work`). AP availability within finite pre-authorized quota bounds. Every request decision is local and in-process — zero synchronous calls to Arbiter, PostgreSQL, or peers on the request hot path.

| Module | Purpose |
|---|---|
| `gen/` | Buf-generated Go protobuf and gRPC packages (`sentinel/v1`) |
| `tokenbucket/` | Lock-sharded token bucket (`0 B/op` hot path), independent regular/standby/loan accounting, borrowed-loan replay tombstones, and hard shard bounds |
| `gossip/` | `hashicorp/memberlist` SWIM discovery + `PeerLoanService` mTLS identity binding (`spiffe://sentinel/gateway/<id>` / CN) and single-owner loan state machine |
| `sidecar/` | Shared policy cache, JWKS RS256 verifier w/ CA pinning, retry-stable control client, crash-safe JSONL WAL usage spool w/ retry backoff, and standalone `/v1/authorize` sidecar binary |
| `gateway/` | Production HTTP/HTTPS reverse proxy binary with SSRF guard, W3C `traceparent` propagation, and Prometheus `/metrics` |
| `testserver/` | Lightweight demo upstream HTTP server used in Compose and vertical-slice verification |

## Verify & Test

From `tollgate/`:

```powershell
gofmt -l .
go vet ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
go test -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
go test "-run=^$" "-bench=." -benchmem ./tokenbucket/...
```
