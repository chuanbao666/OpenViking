-- Stop old writers before this migration; use the configured Task table prefix.
-- Existing rows keep generation 0 until the first owned claim.
ALTER TABLE ov_tasks_works
    ADD COLUMN delivery_generation BIGINT NOT NULL DEFAULT 0;
