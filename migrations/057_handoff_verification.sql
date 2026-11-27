ALTER TABLE multipart_handoff ADD COLUMN verify_owner uuid, ADD COLUMN verify_token bigint NOT NULL DEFAULT 0,
 ADD COLUMN verify_until timestamptz, ADD COLUMN retry_at timestamptz NOT NULL DEFAULT now();
CREATE INDEX handoff_verification_ready ON multipart_handoff(retry_at,id) WHERE state IN ('draining','granted');
