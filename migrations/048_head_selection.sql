-- Selection is not a synthetic user PUT and cannot reference a fabricated revision.
ALTER TABLE head_resolution DROP CONSTRAINT head_resolution_selection_revision_fkey;
ALTER TABLE head_resolution ADD COLUMN bucket_id uuid REFERENCES virtual_bucket, ADD COLUMN key_bytes bytea;
CREATE INDEX resolution_key ON head_resolution(bucket_id,key_bytes,settled);
ALTER TABLE object_head ADD COLUMN selection_modified_at timestamptz;
CREATE TABLE revision_execution (
 revision_id uuid PRIMARY KEY REFERENCES object_revision,
 operation_id uuid NOT NULL UNIQUE REFERENCES operation,
 execution_site uuid NOT NULL REFERENCES site
);
-- Auth generations are local invalidation counters, never foreign authority.
CREATE FUNCTION local_ui_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.role,NEW.state,NEW.deleted) IS DISTINCT FROM (OLD.role,OLD.state,OLD.deleted) THEN
  NEW.auth_generation=GREATEST(OLD.auth_generation+1,NEW.auth_generation);
 ELSE NEW.auth_generation=GREATEST(OLD.auth_generation,NEW.auth_generation); END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER local_ui_generation BEFORE UPDATE ON ui_user FOR EACH ROW EXECUTE FUNCTION local_ui_generation();
CREATE FUNCTION local_password_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.password_hash IS DISTINCT FROM OLD.password_hash THEN
  UPDATE ui_user SET auth_generation=auth_generation+1,public_revision=gen_random_uuid() WHERE id=NEW.user_id;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER local_password_generation AFTER UPDATE ON local_credential FOR EACH ROW EXECUTE FUNCTION local_password_generation();
