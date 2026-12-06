-- Sentinel Platform (Arbiter) — Core Normalized PostgreSQL Schema (Flyway V1)
-- All timestamps are UTC TIMESTAMPTZ.

CREATE TABLE tenants (
    id UUID PRIMARY KEY,
    name VARCHAR(120) NOT NULL UNIQUE,
    status VARCHAR(24) NOT NULL CHECK (status IN ('ACTIVE', 'SUSPENDED')),
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE api_clients (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    client_id VARCHAR(120) NOT NULL UNIQUE,
    client_name VARCHAR(160) NOT NULL,
    client_secret_hash VARCHAR(255) NOT NULL,
    previous_secret_hash VARCHAR(255),
    previous_secret_expires_at TIMESTAMPTZ,
    secret_version BIGINT NOT NULL DEFAULT 1,
    scopes VARCHAR(500) NOT NULL DEFAULT 'api:read api:write',
    status VARCHAR(24) NOT NULL CHECK (status IN ('ACTIVE', 'REVOKED')),
    revoked_at TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_api_clients_tenant ON api_clients(tenant_id);

CREATE TABLE routes (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    name VARCHAR(120) NOT NULL,
    method VARCHAR(16) NOT NULL CHECK (method IN ('ANY','GET','POST','PUT','PATCH','DELETE','HEAD','OPTIONS')),
    path_pattern VARCHAR(500) NOT NULL,
    upstream_url VARCHAR(1000) NOT NULL,
    priority INT NOT NULL DEFAULT 100,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, method, path_pattern)
);
CREATE INDEX idx_routes_tenant_enabled ON routes(tenant_id, enabled, priority);

CREATE TABLE rate_limit_policies (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    route_id UUID REFERENCES routes(id),
    name VARCHAR(160) NOT NULL,
    requests_per_second DOUBLE PRECISION NOT NULL CHECK (requests_per_second > 0),
    burst_capacity BIGINT NOT NULL CHECK (burst_capacity > 0),
    quota_limit BIGINT NOT NULL CHECK (quota_limit >= 0),
    quota_window_seconds BIGINT NOT NULL CHECK (quota_window_seconds >= 1),
    enforcement_mode VARCHAR(24) NOT NULL CHECK (enforcement_mode IN ('STRICT', 'BOUNDED_5', 'BOUNDED_20')),
    request_cost BIGINT NOT NULL DEFAULT 1 CHECK (request_cost >= 1),
    priority INT NOT NULL DEFAULT 100,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    version BIGINT NOT NULL DEFAULT 0,
    effective_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, name)
);
CREATE INDEX idx_policies_tenant_route ON rate_limit_policies(tenant_id, route_id, enabled);
CREATE UNIQUE INDEX uq_active_policy_precedence
    ON rate_limit_policies (tenant_id, COALESCE(route_id, '00000000-0000-0000-0000-000000000000'::uuid), priority)
    WHERE enabled = TRUE AND deleted = FALSE;

CREATE TABLE policy_versions (
    id UUID PRIMARY KEY,
    policy_id UUID NOT NULL REFERENCES rate_limit_policies(id),
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    route_id UUID,
    version BIGINT NOT NULL,
    snapshot_json JSONB NOT NULL,
    change_type VARCHAR(24) NOT NULL CHECK (change_type IN ('CREATED', 'UPDATED', 'DISABLED', 'DELETED')),
    changed_by VARCHAR(160) NOT NULL,
    effective_from TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (policy_id, version)
);
CREATE INDEX idx_policy_versions_tenant_policy ON policy_versions(tenant_id, policy_id, version DESC);

CREATE TABLE gateway_nodes (
    gateway_id VARCHAR(120) PRIMARY KEY,
    current_epoch BIGINT NOT NULL CHECK (current_epoch >= 1),
    advertise_addr VARCHAR(255) NOT NULL,
    peer_rpc_addr VARCHAR(255) NOT NULL,
    version VARCHAR(64),
    status VARCHAR(24) NOT NULL CHECK (status IN ('ACTIVE', 'SUSPECT', 'OFFLINE')),
    last_applied_policy_seq BIGINT NOT NULL DEFAULT 0,
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE quota_windows (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    policy_id UUID NOT NULL REFERENCES rate_limit_policies(id),
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    quota_limit BIGINT NOT NULL CHECK (quota_limit >= 0),
    authorized_budget BIGINT NOT NULL CHECK (authorized_budget >= 0),
    enforcement_mode VARCHAR(24) NOT NULL CHECK (enforcement_mode IN ('STRICT', 'BOUNDED_5', 'BOUNDED_20')),
    available_pool BIGINT NOT NULL CHECK (available_pool >= 0),
    active_leased BIGINT NOT NULL DEFAULT 0 CHECK (active_leased >= 0),
    settled_consumed BIGINT NOT NULL DEFAULT 0 CHECK (settled_consumed >= 0),
    uncertain_expired BIGINT NOT NULL DEFAULT 0 CHECK (uncertain_expired >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (available_pool + active_leased + settled_consumed + uncertain_expired <= authorized_budget),
    CHECK (window_end > window_start),
    UNIQUE (tenant_id, policy_id, window_start)
);
CREATE INDEX idx_quota_windows_lookup ON quota_windows(tenant_id, policy_id, window_start DESC);

CREATE TABLE quota_leases (
    lease_id UUID PRIMARY KEY,
    window_id UUID NOT NULL REFERENCES quota_windows(id),
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    route_id UUID,
    policy_id UUID NOT NULL REFERENCES rate_limit_policies(id),
    policy_version BIGINT NOT NULL,
    gateway_id VARCHAR(120) NOT NULL REFERENCES gateway_nodes(gateway_id),
    node_epoch BIGINT NOT NULL,
    fencing_token BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    allocated_amount BIGINT NOT NULL CHECK (allocated_amount >= 0),
    standby_allowance BIGINT NOT NULL DEFAULT 0 CHECK (standby_allowance >= 0),
    last_reported_consumed BIGINT NOT NULL DEFAULT 0 CHECK (last_reported_consumed >= 0),
    final_consumed BIGINT,
    status VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'RELEASED', 'EXPIRED_UNCERTAIN', 'FENCED')),
    idempotency_key VARCHAR(160) NOT NULL,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    closed_at TIMESTAMPTZ,
    CHECK (last_reported_consumed <= allocated_amount),
    UNIQUE (gateway_id, node_epoch, idempotency_key)
);
CREATE INDEX idx_quota_leases_active_expiry ON quota_leases(status, expires_at) WHERE status = 'ACTIVE';
CREATE INDEX idx_quota_leases_gateway_epoch ON quota_leases(gateway_id, node_epoch, status);
CREATE INDEX idx_quota_leases_tenant_window ON quota_leases(tenant_id, window_id);

CREATE TABLE quota_transfers (
    id UUID PRIMARY KEY,
    loan_id UUID NOT NULL UNIQUE,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    policy_id UUID NOT NULL REFERENCES rate_limit_policies(id),
    lender_gateway_id VARCHAR(120) NOT NULL,
    lender_epoch BIGINT NOT NULL,
    borrower_gateway_id VARCHAR(120) NOT NULL,
    borrower_epoch BIGINT NOT NULL,
    source_lease_id UUID NOT NULL REFERENCES quota_leases(lease_id),
    amount BIGINT NOT NULL CHECK (amount > 0),
    consumed_amount BIGINT NOT NULL DEFAULT 0 CHECK (consumed_amount >= 0),
    returned_amount BIGINT NOT NULL DEFAULT 0 CHECK (returned_amount >= 0),
    status VARCHAR(32) NOT NULL CHECK (status IN ('GRANTED', 'RETURNED_RECONCILED', 'EXPIRED_UNCERTAIN')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reconciled_at TIMESTAMPTZ
);
CREATE INDEX idx_quota_transfers_tenant ON quota_transfers(tenant_id, created_at DESC);

CREATE TABLE usage_dedup_keys (
    gateway_id VARCHAR(120) NOT NULL,
    node_epoch BIGINT NOT NULL,
    sequence_no BIGINT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (gateway_id, node_epoch, sequence_no)
);
CREATE INDEX idx_usage_dedup_occurred ON usage_dedup_keys(occurred_at);

CREATE TABLE usage_events (
    id UUID NOT NULL,
    event_id VARCHAR(200) NOT NULL,
    gateway_id VARCHAR(120) NOT NULL,
    node_epoch BIGINT NOT NULL,
    sequence_no BIGINT NOT NULL,
    tenant_id UUID NOT NULL,
    route_id UUID,
    policy_id UUID,
    lease_id UUID,
    cost BIGINT NOT NULL CHECK (cost >= 0),
    allowed BOOLEAN NOT NULL,
    status_code INT NOT NULL,
    critical BOOLEAN NOT NULL DEFAULT TRUE,
    latency_micros BIGINT NOT NULL DEFAULT 0,
    trace_id VARCHAR(64),
    request_id VARCHAR(64),
    occurred_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);

CREATE TABLE usage_events_default PARTITION OF usage_events DEFAULT;
CREATE INDEX idx_usage_events_tenant_time ON usage_events(tenant_id, occurred_at DESC);
CREATE INDEX idx_usage_events_gateway_seq ON usage_events(gateway_id, node_epoch, sequence_no);

CREATE TABLE usage_aggregates (
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    route_key VARCHAR(120) NOT NULL,
    policy_id UUID,
    bucket_start TIMESTAMPTZ NOT NULL,
    bucket_seconds INT NOT NULL CHECK (bucket_seconds IN (60, 3600)),
    allowed_count BIGINT NOT NULL DEFAULT 0,
    denied_count BIGINT NOT NULL DEFAULT 0,
    total_cost BIGINT NOT NULL DEFAULT 0,
    total_latency_micros BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, route_key, bucket_start, bucket_seconds)
);
CREATE INDEX idx_usage_agg_lookup ON usage_aggregates(tenant_id, bucket_seconds, bucket_start DESC);

CREATE TABLE roles (
    name VARCHAR(64) PRIMARY KEY,
    description VARCHAR(255) NOT NULL
);

CREATE TABLE permissions (
    name VARCHAR(96) PRIMARY KEY,
    description VARCHAR(255) NOT NULL
);

CREATE TABLE role_permissions (
    role_name VARCHAR(64) NOT NULL REFERENCES roles(name) ON DELETE CASCADE,
    permission_name VARCHAR(96) NOT NULL REFERENCES permissions(name) ON DELETE CASCADE,
    PRIMARY KEY (role_name, permission_name)
);

CREATE TABLE tenant_role_assignments (
    id UUID PRIMARY KEY,
    principal_id VARCHAR(160) NOT NULL,
    tenant_id UUID REFERENCES tenants(id),
    role_name VARCHAR(64) NOT NULL REFERENCES roles(name),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (principal_id, tenant_id, role_name)
);
CREATE INDEX idx_role_assign_principal ON tenant_role_assignments(principal_id);

CREATE TABLE authorization_attributes (
    id UUID PRIMARY KEY,
    principal_id VARCHAR(160) NOT NULL,
    tenant_id UUID REFERENCES tenants(id),
    attribute_key VARCHAR(80) NOT NULL,
    attribute_value VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (principal_id, tenant_id, attribute_key)
);
CREATE INDEX idx_auth_attr_principal ON authorization_attributes(principal_id, tenant_id);

CREATE TABLE revoked_tokens (
    revocation_id UUID PRIMARY KEY,
    tenant_id UUID REFERENCES tenants(id),
    client_id VARCHAR(120),
    token_jti VARCHAR(160),
    reason VARCHAR(255) NOT NULL,
    revoked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX idx_revoked_tokens_jti ON revoked_tokens(token_jti) WHERE token_jti IS NOT NULL;
CREATE INDEX idx_revoked_tokens_client ON revoked_tokens(client_id) WHERE client_id IS NOT NULL;

CREATE TABLE signing_keys (
    key_id VARCHAR(120) PRIMARY KEY,
    algorithm VARCHAR(24) NOT NULL DEFAULT 'RS256',
    public_key_pem TEXT NOT NULL,
    private_key_pem TEXT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    retired_at TIMESTAMPTZ
);

CREATE TABLE audit_logs (
    id UUID NOT NULL,
    tenant_id UUID,
    actor_id VARCHAR(160) NOT NULL,
    actor_type VARCHAR(32) NOT NULL,
    action VARCHAR(80) NOT NULL,
    resource_type VARCHAR(80) NOT NULL,
    resource_id VARCHAR(160) NOT NULL,
    outcome VARCHAR(24) NOT NULL CHECK (outcome IN ('SUCCESS', 'DENIED', 'FAILURE')),
    trace_id VARCHAR(64),
    request_id VARCHAR(64),
    source_ip VARCHAR(64),
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE audit_logs_default PARTITION OF audit_logs DEFAULT;
CREATE INDEX idx_audit_logs_tenant_time ON audit_logs(tenant_id, created_at DESC);
CREATE INDEX idx_audit_logs_actor_time ON audit_logs(actor_id, created_at DESC);
CREATE INDEX idx_audit_logs_action ON audit_logs(action, resource_type);
CREATE INDEX idx_audit_logs_details_gin ON audit_logs USING GIN (details);

CREATE TABLE outbox_events (
    id BIGSERIAL PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id VARCHAR(120) NOT NULL,
    tenant_id UUID,
    payload_json JSONB NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DISPATCHED', 'FAILED')),
    retry_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dispatched_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_pending ON outbox_events(id) WHERE status = 'PENDING';

CREATE TABLE failed_events (
    id UUID PRIMARY KEY,
    source_type VARCHAR(48) NOT NULL,
    gateway_id VARCHAR(120),
    event_key VARCHAR(200),
    payload_json JSONB NOT NULL,
    error_reason TEXT NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    status VARCHAR(24) NOT NULL DEFAULT 'QUARANTINED' CHECK (status IN ('QUARANTINED', 'REPLAYED', 'DISCARDED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_retried_at TIMESTAMPTZ
);
CREATE INDEX idx_failed_events_status ON failed_events(status, created_at DESC);
