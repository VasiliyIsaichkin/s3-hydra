-- Logical checksums never alter user metadata or physical object keys.
ALTER TABLE multipart_upload
 ADD COLUMN checksum_contract jsonb,
 ADD COLUMN completion_contract_version integer NOT NULL DEFAULT 1 CHECK(completion_contract_version IN (1,2));
ALTER TABLE multipart_part ADD COLUMN checksum jsonb;
ALTER TABLE multipart_part_write ADD COLUMN authorization_context jsonb, ADD COLUMN checksum jsonb;
ALTER TABLE object_revision ADD COLUMN logical_checksum jsonb;
ALTER TABLE mutation_attempt
 ADD COLUMN native_checksum jsonb,
 ADD COLUMN verify_owner uuid,
 ADD COLUMN verify_token bigint NOT NULL DEFAULT 0,
 ADD COLUMN verify_until timestamptz,
 ADD COLUMN verify_after timestamptz NOT NULL DEFAULT now();
CREATE INDEX multipart_verification_due ON mutation_attempt(verify_after,updated_at)
 WHERE request_phase='publish_dispatched' AND native_result ? 'multipartTransport';
