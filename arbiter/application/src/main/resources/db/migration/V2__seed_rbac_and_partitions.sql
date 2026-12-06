-- Sentinel Platform (Arbiter) — Seed RBAC Roles, Permissions & Monthly Partitions (Flyway V2)

INSERT INTO roles (name, description) VALUES
    ('PLATFORM_ADMIN', 'Full cross-tenant administrative privileges'),
    ('TENANT_ADMIN', 'Full management within assigned tenant boundaries'),
    ('POLICY_EDITOR', 'Create and update routes and rate-limit policies within assigned tenants'),
    ('AUDITOR', 'Read-only access to usage analytics, forecasts, and audit logs'),
    ('VIEWER', 'Read-only access to tenant policies and routes')
ON CONFLICT (name) DO NOTHING;

INSERT INTO permissions (name, description) VALUES
    ('tenant:create', 'Create new tenants'),
    ('tenant:read', 'View tenant details'),
    ('tenant:write', 'Update, activate, or suspend tenants'),
    ('client:manage', 'Create, rotate, and revoke API clients'),
    ('route:read', 'View API routes'),
    ('route:write', 'Create, update, and delete API routes'),
    ('policy:read', 'View rate-limit policies and versions'),
    ('policy:write', 'Create, update, and disable rate-limit policies'),
    ('lease:read', 'Inspect quota windows and active leases'),
    ('analytics:read', 'Query historical usage analytics and forecasts'),
    ('audit:read', 'Search and export audit logs'),
    ('admin:operations', 'Manage failed-event replay, retention exports, and RBAC assignments')
ON CONFLICT (name) DO NOTHING;

INSERT INTO role_permissions (role_name, permission_name) VALUES
    ('PLATFORM_ADMIN', 'tenant:create'),
    ('PLATFORM_ADMIN', 'tenant:read'),
    ('PLATFORM_ADMIN', 'tenant:write'),
    ('PLATFORM_ADMIN', 'client:manage'),
    ('PLATFORM_ADMIN', 'route:read'),
    ('PLATFORM_ADMIN', 'route:write'),
    ('PLATFORM_ADMIN', 'policy:read'),
    ('PLATFORM_ADMIN', 'policy:write'),
    ('PLATFORM_ADMIN', 'lease:read'),
    ('PLATFORM_ADMIN', 'analytics:read'),
    ('PLATFORM_ADMIN', 'audit:read'),
    ('PLATFORM_ADMIN', 'admin:operations'),
    ('TENANT_ADMIN', 'tenant:read'),
    ('TENANT_ADMIN', 'tenant:write'),
    ('TENANT_ADMIN', 'client:manage'),
    ('TENANT_ADMIN', 'route:read'),
    ('TENANT_ADMIN', 'route:write'),
    ('TENANT_ADMIN', 'policy:read'),
    ('TENANT_ADMIN', 'policy:write'),
    ('TENANT_ADMIN', 'lease:read'),
    ('TENANT_ADMIN', 'analytics:read'),
    ('TENANT_ADMIN', 'audit:read'),
    ('POLICY_EDITOR', 'tenant:read'),
    ('POLICY_EDITOR', 'route:read'),
    ('POLICY_EDITOR', 'route:write'),
    ('POLICY_EDITOR', 'policy:read'),
    ('POLICY_EDITOR', 'policy:write'),
    ('POLICY_EDITOR', 'lease:read'),
    ('AUDITOR', 'tenant:read'),
    ('AUDITOR', 'route:read'),
    ('AUDITOR', 'policy:read'),
    ('AUDITOR', 'lease:read'),
    ('AUDITOR', 'analytics:read'),
    ('AUDITOR', 'audit:read'),
    ('VIEWER', 'tenant:read'),
    ('VIEWER', 'route:read'),
    ('VIEWER', 'policy:read')
ON CONFLICT DO NOTHING;

-- Helper function to create monthly range partitions on usage_events and audit_logs safely.
CREATE OR REPLACE FUNCTION ensure_monthly_partitions(target_month DATE)
RETURNS VOID AS $$
DECLARE
    start_ts TIMESTAMPTZ := date_trunc('month', target_month::timestamptz);
    end_ts TIMESTAMPTZ := start_ts + INTERVAL '1 month';
    suffix TEXT := to_char(start_ts, 'YYYY_MM');
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS usage_events_%s PARTITION OF usage_events FOR VALUES FROM (%L) TO (%L)',
        suffix, start_ts, end_ts
    );
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS audit_logs_%s PARTITION OF audit_logs FOR VALUES FROM (%L) TO (%L)',
        suffix, start_ts, end_ts
    );
END;
$$ LANGUAGE plpgsql;

SELECT ensure_monthly_partitions(CURRENT_DATE);
SELECT ensure_monthly_partitions((CURRENT_DATE + INTERVAL '1 month')::DATE);
SELECT ensure_monthly_partitions((CURRENT_DATE + INTERVAL '2 month')::DATE);
