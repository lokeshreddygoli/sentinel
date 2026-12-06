-- Sentinel Platform (Arbiter) — Lease Renewal Idempotency & Quota Transfer Constraints (Flyway V3)

CREATE TABLE lease_renew_operations (
    lease_id UUID NOT NULL REFERENCES quota_leases(lease_id) ON DELETE CASCADE,
    idempotency_key VARCHAR(160) NOT NULL,
    renewed BOOLEAN NOT NULL,
    exhausted BOOLEAN NOT NULL,
    fenced BOOLEAN NOT NULL,
    granted_extra BIGINT NOT NULL DEFAULT 0 CHECK (granted_extra >= 0),
    resulting_allocated BIGINT NOT NULL DEFAULT 0 CHECK (resulting_allocated >= 0),
    resulting_expires_at TIMESTAMPTZ,
    rejection_reason VARCHAR(120),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (lease_id, idempotency_key)
);

CREATE INDEX idx_lease_renew_ops_created ON lease_renew_operations(created_at);
