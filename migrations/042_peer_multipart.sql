-- Shadow facts carry receipts and authorization context, never local execution
-- ownership. P12 must explicitly adopt/resolve them before any cross-site resume.
ALTER TABLE multipart_upload ADD COLUMN peer_completion_context jsonb,
 ADD COLUMN peer_completed_parts uuid[];
ALTER TABLE multipart_source ADD COLUMN peer_completion_state jsonb;
ALTER TABLE multipart_part_native ADD COLUMN peer_mapping_current boolean NOT NULL DEFAULT false;
ALTER TABLE multipart_part_write ADD COLUMN peer_shadow boolean NOT NULL DEFAULT false;
ALTER TABLE multipart_part_write ALTER COLUMN owner_instance DROP NOT NULL;
ALTER TABLE multipart_part_write ALTER COLUMN lease_until DROP NOT NULL;
ALTER TABLE multipart_part_write ADD CONSTRAINT multipart_local_owner
 CHECK(peer_shadow OR (owner_instance IS NOT NULL AND lease_until IS NOT NULL));
