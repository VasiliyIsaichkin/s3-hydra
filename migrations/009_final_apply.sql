ALTER TABLE credential_apply ADD COLUMN target_generation bigint,
 ADD COLUMN polled_at timestamptz NOT NULL DEFAULT '-infinity',
 ADD COLUMN public_revision uuid NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp();
-- Historical pending rows have no trustworthy target snapshot. Do not fabricate it.
UPDATE credential_apply SET state='failed' WHERE state='pending';
UPDATE backend_credential SET apply_state='failed',public_revision=gen_random_uuid() WHERE apply_state='pending';
CREATE TABLE credential_apply_target(
 apply_id uuid NOT NULL REFERENCES credential_apply(id),
 source_id uuid NOT NULL REFERENCES source_connection(id),
 config_generation bigint NOT NULL,
 operation_id uuid REFERENCES source_operation(id),
 PRIMARY KEY(apply_id,source_id)
);
CREATE INDEX credential_apply_pending ON credential_apply(polled_at,created_at,id) WHERE state='pending';
ALTER TABLE source_operation ADD COLUMN public_revision uuid NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp();
CREATE FUNCTION operation_public_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.state IS DISTINCT FROM OLD.state OR
    (to_jsonb(NEW)->'report') IS DISTINCT FROM (to_jsonb(OLD)->'report') THEN
  NEW.public_revision=gen_random_uuid();
  NEW.updated_at=GREATEST(clock_timestamp(),OLD.updated_at+interval '1 microsecond');
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER source_operation_public_change BEFORE UPDATE ON source_operation FOR EACH ROW EXECUTE FUNCTION operation_public_change();
CREATE TRIGGER credential_apply_public_change BEFORE UPDATE ON credential_apply FOR EACH ROW EXECUTE FUNCTION operation_public_change();
-- Previously asserted levels were not produced by the actual probe forms.
-- Preserve rows/history, but make old evidence ineligible until re-probed.
UPDATE capability_evidence SET state='unknown',reason='Legacy evidence level unverified; repeat diagnostics' WHERE probe_version='p04-v1';
UPDATE required_capability SET required_evidence=ARRAY['configuration_read'] WHERE operation='GetBucketVersioning' AND reason='policy' AND feature IN ('versioning_enabled','versioning_disabled');
GRANT SELECT,INSERT,UPDATE,DELETE ON credential_apply_target TO hydra_runtime;
