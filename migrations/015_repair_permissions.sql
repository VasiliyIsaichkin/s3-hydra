ALTER TABLE repair_job ADD COLUMN blocked_at timestamptz;
ALTER TABLE repair_job ADD COLUMN blocked_context jsonb;
CREATE INDEX job_permission_recovery ON repair_job(destination_source_id,blocked_at)
 WHERE state='blocked' AND blocked_reason='permissions';
