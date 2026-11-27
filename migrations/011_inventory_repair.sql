-- Forward-only initial inventory ownership. No object bytes are stored here.
ALTER TABLE object_revision ALTER COLUMN origin_site DROP NOT NULL;
ALTER TABLE object_revision ADD COLUMN origin_source_id uuid REFERENCES source_connection;
ALTER TABLE object_revision ADD CONSTRAINT revision_origin CHECK(origin_site IS NOT NULL OR origin_source_id IS NOT NULL);
CREATE TABLE inventory_job (
 binding_id uuid PRIMARY KEY REFERENCES bucket_source,
 operation_id uuid NOT NULL REFERENCES source_operation,
 config_generation bigint NOT NULL,
 credential_generation bigint NOT NULL,
 cursor text,
 lease_owner uuid,
 lease_token bigint NOT NULL DEFAULT 0,
 lease_until timestamptz,
 state text NOT NULL DEFAULT 'ready' CHECK(state IN ('ready','leased','complete','blocked')),
 next_attempt_at timestamptz NOT NULL DEFAULT now(),
 last_error text,
 objects_verified bigint NOT NULL DEFAULT 0,
 CHECK(objects_verified>=0 AND lease_token>=0)
);
CREATE INDEX inventory_due ON inventory_job(next_attempt_at,binding_id) WHERE state IN ('ready','leased');
