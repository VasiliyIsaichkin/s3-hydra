CREATE FUNCTION local_source_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.endpoint,NEW.bucket_name,NEW.region,NEW.addressing_style,NEW.credential_id,NEW.deleted)
 IS DISTINCT FROM (OLD.endpoint,OLD.bucket_name,OLD.region,OLD.addressing_style,OLD.credential_id,OLD.deleted)
 THEN NEW.config_generation=GREATEST(OLD.config_generation+1,NEW.config_generation);
 ELSE NEW.config_generation=GREATEST(OLD.config_generation,NEW.config_generation); END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER local_source_generation BEFORE UPDATE ON source_connection FOR EACH ROW EXECUTE FUNCTION local_source_generation();
CREATE FUNCTION local_credential_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.key_material_id,NEW.deleted) IS DISTINCT FROM (OLD.key_material_id,OLD.deleted)
 THEN NEW.generation=GREATEST(OLD.generation+1,NEW.generation);
 ELSE NEW.generation=GREATEST(OLD.generation,NEW.generation); END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER local_credential_generation BEFORE UPDATE ON backend_credential FOR EACH ROW EXECUTE FUNCTION local_credential_generation();
CREATE FUNCTION local_key_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.encrypted_secret_id,NEW.expires_at,NEW.revoked_at,NEW.deleted) IS DISTINCT FROM (OLD.encrypted_secret_id,OLD.expires_at,OLD.revoked_at,OLD.deleted)
 THEN NEW.generation=GREATEST(OLD.generation+1,NEW.generation);
 ELSE NEW.generation=GREATEST(OLD.generation,NEW.generation); END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER local_key_generation BEFORE UPDATE ON key_material FOR EACH ROW EXECUTE FUNCTION local_key_generation();
CREATE FUNCTION local_secret_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.key_id,NEW.nonce,NEW.ciphertext) IS DISTINCT FROM (OLD.key_id,OLD.nonce,OLD.ciphertext) THEN
  UPDATE backend_credential c SET generation=generation+1 WHERE EXISTS(SELECT 1 FROM key_material k WHERE k.id=c.key_material_id AND k.encrypted_secret_id=NEW.id);
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER local_secret_generation AFTER UPDATE ON encrypted_secret FOR EACH ROW EXECUTE FUNCTION local_secret_generation();
