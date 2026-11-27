ALTER TABLE operation DROP CONSTRAINT operation_state_check;
ALTER TABLE operation ADD CONSTRAINT operation_state_check CHECK(state IN ('prepared','indeterminate','metadata_committed','failed','committed','replicating','converged','payload_lost'));
ALTER TABLE mutation_attempt ADD COLUMN config_generation bigint NOT NULL DEFAULT 0,
 ADD COLUMN credential_generation bigint NOT NULL DEFAULT 0, ADD COLUMN native_upload_id text,
 ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();
ALTER TABLE virtual_bucket ADD COLUMN catalog_epoch uuid NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN inventory_complete boolean NOT NULL DEFAULT false;
CREATE INDEX attempt_unresolved ON mutation_attempt(operation_id,source_id) WHERE verification_state <> 'verified';
