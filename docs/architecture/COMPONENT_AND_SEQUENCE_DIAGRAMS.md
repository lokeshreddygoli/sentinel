# Sentinel Component & Sequence Diagrams

## 1. System Topology

```mermaid
flowchart LR
    Client["API Clients (OAuth2 JWT)"] -->|"HTTP/HTTPS"| TG1["Tollgate-1 (:8081)"]
    Client -->|"HTTP/HTTPS"| TG2["Tollgate-2 (:8082)"]
    Client -->|"HTTP/HTTPS"| TG3["Tollgate-3 (:8083)"]

    TG1 <-->|"SWIM (:7946) + PeerLoanService gRPC (:9092)"| TG2
    TG2 <-->|"SWIM (:7946) + PeerLoanService gRPC (:9092)"| TG3
    TG1 <-->|"SWIM (:7946) + PeerLoanService gRPC (:9092)"| TG3

    TG1 -->|"Reverse Proxy (SSRF allowlist)"| Upstream["Upstream API (:8085)"]
    TG2 -->|"Reverse Proxy"| Upstream
    TG3 -->|"Reverse Proxy"| Upstream

    TG1 <-->|"gRPC mTLS (:9090): Policy, Lease, Usage"| Arbiter["Arbiter Control Plane (:8080 REST / :9090 gRPC)"]
    TG2 <-->|"gRPC mTLS (:9090)"| Arbiter
    TG3 <-->|"gRPC mTLS (:9090)"| Arbiter

    Arbiter <-->|"JDBC + Flyway + Row Locks"| PG[("PostgreSQL 16")]
    Prom["Prometheus (:9095)"] -->|"Scrape /actuator/prometheus & /metrics"| Arbiter
    Prom -->|"Scrape :9101..9103/metrics"| TG1
    Grafana["Grafana (:3000)"] --> Prom
```

## 2. Request Enforcement & Async Spool Path

```mermaid
sequenceDiagram
    participant C as Client
    participant T as Tollgate Enforcer + Engine
    participant S as Disk Usage Spool
    participant U as Upstream API
    participant A as Arbiter gRPC

    C->>T: GET /api/v1/orders/1 (Bearer JWT, traceparent)
    T->>T: Verify RS256 JWT (cached JWKS + revocation map)
    T->>T: Check PolicyCache bounded staleness & match route/policy
    T->>T: tokenbucket.Engine.Allow() [rate + lease/borrowed/standby]
    alt Allowed (Quota & Rate Available)
        T->>S: Append UsageEvent (eventId, gatewayId, epoch, seq, cost)
        T->>U: Forward request + X-Sentinel-Tenant-Id + traceparent
        U-->>T: HTTP 200
        T-->>C: HTTP 200 + X-RateLimit-*
    else Exhausted / Rate Limited
        T->>S: Append denied UsageEvent
        T-->>C: HTTP 429 Too Many Requests + Retry-After
    end
    loop Async Reporter Batch
        S->>A: ReportUsageBatch(events)
        A-->>S: ackedEventIds / quarantinedEventIds / retryableEventIds
    end
```

## 3. Quota Lease Lifecycle & Peer Loan Borrowing

```mermaid
sequenceDiagram
    participant G1 as Tollgate-1 (Lender)
    participant G3 as Tollgate-3 (Borrower)
    participant A as Arbiter LeaseService

    G1->>A: AcquireLease(gw1, epoch=1, idempotencyKey=k1)
    A-->>G1: QuotaLease(allocated=30, standby=3, fencingToken=1)
    G3->>T: Local lease exhausted, NeedBorrow triggered
    G3->>G1: PeerLoanService.RequestLoan(loanId, amount=5, policyVersion=1)
    G1->>G1: ReserveForLoan (loanState=RESERVED_GRANTED, LoanedOut+=granted)
    G1-->>G3: RequestLoanResponse(granted=true, LoanGrant)
    G3->>G1: AckLoanGrant(loanId) -> ACTIVE_GRANTED
    G3->>G3: ApplyBorrowedLoan -> serve client requests
    alt Loan unused / TTL expires cleanly
        G3->>G1: ReturnLoan(loanId, consumed, unused)
        G1->>G1: ReconcileReturnedLoan -> RETURNED_RECONCILED (once!)
    else Borrower crashed or partitioned
        G1->>G1: ExpireUncertainLentLoans -> EXPIRED_UNCERTAIN (never auto-reclaimed!)
    end
```
