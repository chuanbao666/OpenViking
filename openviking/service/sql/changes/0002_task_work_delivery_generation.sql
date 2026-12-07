-- Apply after 0001_task_store_service_name.sql and before starting the new workers.
-- Existing Work starts at generation zero until its first versioned delivery.
-- Replace ov_tasks consistently if using a custom TaskStore table prefix.
ALTER TABLE `ov_tasks_works`
    ADD COLUMN delivery_generation BIGINT NOT NULL DEFAULT 0 AFTER requeue_count;
