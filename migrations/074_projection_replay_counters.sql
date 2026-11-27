-- Preserve exact local afterimages in a grant-checked staging bank. The existing
-- immutable identity and projection guards remain enabled on every row.
CREATE FUNCTION hydra.hydra_raw_projection_replay() RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN current_setting('hydra.projection_raw_replay',true)='true' THEN
  EXISTS(SELECT 1 FROM hydra.projection_generation g
   WHERE g.generation=NULLIF(current_setting('hydra.projection_generation',true),'')::bigint
    AND g.state IN ('building','verified')
    AND g.recovery_operation_id::text=current_setting('hydra.projection_permit',true)
    AND g.owner_instance::text=current_setting('hydra.projection_owner',true)
    AND g.lease_token::text=current_setting('hydra.projection_fence',true)
    AND g.lease_until>statement_timestamp()) ELSE false END
$$;
GRANT EXECUTE ON FUNCTION hydra.hydra_raw_projection_replay() TO hydra_runtime;
ALTER FUNCTION hydra.hydra_apply_projection_delta(bigint,uuid,uuid,bigint,integer) RENAME TO hydra_apply_projection_delta_rows;
CREATE FUNCTION hydra.hydra_apply_projection_delta(wanted bigint,permit uuid,worker uuid,fence bigint,row_limit integer) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE old_flag text; changed bigint;
BEGIN
 old_flag=current_setting('hydra.projection_raw_replay',true);
 PERFORM set_config('hydra.projection_raw_replay','true',true);
 changed=hydra.hydra_apply_projection_delta_rows(wanted,permit,worker,fence,row_limit);
 PERFORM set_config('hydra.projection_raw_replay',COALESCE(old_flag,''),true);
 RETURN changed;
END $$;
GRANT EXECUTE ON FUNCTION hydra.hydra_apply_projection_delta(bigint,uuid,uuid,bigint,integer) TO hydra_runtime;
CREATE OR REPLACE FUNCTION hydra.local_ui_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF hydra.hydra_raw_projection_replay() THEN RETURN NEW; END IF;
 IF (NEW.role,NEW.state,NEW.deleted) IS DISTINCT FROM (OLD.role,OLD.state,OLD.deleted) THEN
  NEW.auth_generation=GREATEST(OLD.auth_generation+1,NEW.auth_generation);
 ELSE NEW.auth_generation=GREATEST(OLD.auth_generation,NEW.auth_generation); END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION hydra.local_password_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF hydra.hydra_raw_projection_replay() THEN RETURN NEW; END IF;
 IF NEW.password_hash IS DISTINCT FROM OLD.password_hash THEN
  UPDATE ui_user SET auth_generation=auth_generation+1,public_revision=gen_random_uuid() WHERE id=NEW.user_id;
 END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION hydra.local_source_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF hydra.hydra_raw_projection_replay() THEN RETURN NEW; END IF;
 IF (NEW.endpoint,NEW.bucket_name,NEW.region,NEW.addressing_style,NEW.credential_id,NEW.deleted)
 IS DISTINCT FROM (OLD.endpoint,OLD.bucket_name,OLD.region,OLD.addressing_style,OLD.credential_id,OLD.deleted)
 THEN NEW.config_generation=GREATEST(OLD.config_generation+1,NEW.config_generation);
 ELSE NEW.config_generation=GREATEST(OLD.config_generation,NEW.config_generation); END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION hydra.local_credential_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF hydra.hydra_raw_projection_replay() THEN RETURN NEW; END IF;
 IF (NEW.key_material_id,NEW.deleted) IS DISTINCT FROM (OLD.key_material_id,OLD.deleted)
 THEN NEW.generation=GREATEST(OLD.generation+1,NEW.generation);
 ELSE NEW.generation=GREATEST(OLD.generation,NEW.generation); END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION hydra.local_key_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF hydra.hydra_raw_projection_replay() THEN RETURN NEW; END IF;
 IF (NEW.encrypted_secret_id,NEW.expires_at,NEW.revoked_at,NEW.deleted) IS DISTINCT FROM (OLD.encrypted_secret_id,OLD.expires_at,OLD.revoked_at,OLD.deleted)
 THEN NEW.generation=GREATEST(OLD.generation+1,NEW.generation);
 ELSE NEW.generation=GREATEST(OLD.generation,NEW.generation); END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION hydra.local_secret_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF hydra.hydra_raw_projection_replay() THEN RETURN NEW; END IF;
 IF (NEW.key_id,NEW.nonce,NEW.ciphertext) IS DISTINCT FROM (OLD.key_id,OLD.nonce,OLD.ciphertext) THEN
  UPDATE backend_credential c SET generation=generation+1 WHERE EXISTS(SELECT 1 FROM key_material k WHERE k.id=c.key_material_id AND k.encrypted_secret_id=NEW.id);
 END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION hydra.operation_public_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF hydra.hydra_raw_projection_replay() THEN RETURN NEW; END IF;
 IF NEW.state IS DISTINCT FROM OLD.state OR (to_jsonb(NEW)->'report') IS DISTINCT FROM (to_jsonb(OLD)->'report') THEN
  NEW.public_revision=gen_random_uuid();
  NEW.updated_at=GREATEST(clock_timestamp(),OLD.updated_at+interval '1 microsecond');
 END IF;
 RETURN NEW;
END $$;
