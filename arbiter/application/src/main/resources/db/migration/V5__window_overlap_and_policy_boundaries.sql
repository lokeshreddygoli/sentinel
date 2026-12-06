-- Sentinel Platform (Arbiter) — Non-overlapping quota windows & deterministic boundary constraints (Flyway V5)

CREATE EXTENSION IF NOT EXISTS btree_gist;

ALTER TABLE quota_windows
    DROP CONSTRAINT IF EXISTS chk_quota_windows_no_overlap;

ALTER TABLE quota_windows
    ADD CONSTRAINT chk_quota_windows_no_overlap
    EXCLUDE USING gist (
        tenant_id WITH =,
        policy_id WITH =,
        tstzrange(window_start, window_end, '[)') WITH &&
    );
