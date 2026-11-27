-- Completion metadata and immutable native transport receipts only; no payloads.
ALTER TABLE multipart_upload ADD COLUMN completion_operation_id uuid REFERENCES operation;
CREATE UNIQUE INDEX multipart_completion_operation ON multipart_upload(completion_operation_id)
 WHERE completion_operation_id IS NOT NULL;
CREATE INDEX multipart_completion_pending ON multipart_upload(last_activity_at)
 WHERE state='completing';
