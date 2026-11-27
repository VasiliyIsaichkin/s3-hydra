ALTER TABLE multipart_upload
 ADD COLUMN created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 ADD COLUMN created_by_material uuid REFERENCES key_material,
 ADD COLUMN cleanup_state text NOT NULL DEFAULT 'pending';

-- A Create intent must be durable before the provider returns an UploadId.
-- SQL NULL identifies an unknown outcome, never an invented native upload.
ALTER TABLE multipart_source ALTER COLUMN native_upload_id DROP NOT NULL;
ALTER TABLE multipart_source
 ADD COLUMN credential_generation bigint NOT NULL DEFAULT 0 CHECK(credential_generation>=0),
 ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 ADD COLUMN attempt_count bigint NOT NULL DEFAULT 0 CHECK(attempt_count>=0),
 ADD COLUMN lease_owner uuid,
 ADD COLUMN lease_token bigint NOT NULL DEFAULT 0 CHECK(lease_token>=0),
 ADD COLUMN lease_until timestamptz,
 ADD COLUMN last_error text,
 ADD COLUMN cleanup_credential_generation bigint;
CREATE INDEX multipart_cleanup_ready ON multipart_source(next_attempt_at,upload_id)
 WHERE state IN ('abort_pending','cleanup_leased','cleanup_blocked');
