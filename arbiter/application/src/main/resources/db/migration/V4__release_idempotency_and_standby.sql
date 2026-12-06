-- Sentinel Platform (Arbiter) — Lease Release Idempotency & Standby/Loan Settlement Tracking (Flyway V4)

ALTER TABLE quota_leases
    ADD COLUMN IF NOT EXISTS standby_consumed BIGINT NOT NULL DEFAULT 0 CHECK (standby_consumed >= 0),
    ADD COLUMN IF NOT EXISTS uncertain_loaned BIGINT NOT NULL DEFAULT 0 CHECK (uncertain_loaned >= 0),
    ADD COLUMN IF NOT EXISTS release_idempotency_key VARCHAR(160);

-- Drop V1 unnamed check (last_reported_consumed <= allocated_amount) so standby consumption can be accounted safely.
DO $$
DECLARE
    cname TEXT;
BEGIN
    SELECT conname INTO cname
    FROM pg_constraint
    WHERE conrelid = 'quota_leases'::regclass
      AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%last_reported_consumed <= allocated_amount%'
      AND pg_get_constraintdef(oid) NOT LIKE '%standby_allowance%';
    IF cname IS NOT NULL THEN
        EXECUTE format('ALTER TABLE quota_leases DROP CONSTRAINT %I', cname);
    END IF;
END $$;

ALTER TABLE quota_leases
    ADD CONSTRAINT chk_quota_leases_consumed_within_held
    CHECK (last_reported_consumed + uncertain_loaned <= allocated_amount + standby_allowance);

CREATE UNIQUE INDEX IF NOT EXISTS uq_quota_leases_release_idem
    ON quota_leases (lease_id, release_idempotency_key)
    WHERE release_idempotency_key IS NOT NULL;
