ALTER TABLE hydra.snapshot_projection_record ADD COLUMN retry_at timestamptz NOT NULL DEFAULT clock_timestamp();
CREATE INDEX snapshot_pending_retry ON hydra.snapshot_projection_record(generation,retry_at,snapshot_id,event_id) WHERE state IN ('ready','pending');
