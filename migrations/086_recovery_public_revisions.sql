CREATE TABLE hydra.recovery_collection_revision (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 snapshots uuid NOT NULL DEFAULT gen_random_uuid()
);
INSERT INTO hydra.recovery_collection_revision DEFAULT VALUES;
ALTER TABLE hydra.snapshot_manifest ADD COLUMN public_revision uuid NOT NULL DEFAULT gen_random_uuid();
CREATE FUNCTION hydra.snapshot_public_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' AND
  (NEW.site_id,NEW.recipient_site_id,NEW.epoch,NEW.barrier,NEW.lifecycle,NEW.direction,NEW.retained_bytes,NEW.source_generation,NEW.safe_error,NEW.created_at)
  IS NOT DISTINCT FROM
  (OLD.site_id,OLD.recipient_site_id,OLD.epoch,OLD.barrier,OLD.lifecycle,OLD.direction,OLD.retained_bytes,OLD.source_generation,OLD.safe_error,OLD.created_at) THEN
  NEW.public_revision=OLD.public_revision; RETURN NEW;
 END IF;
 UPDATE hydra.recovery_collection_revision SET snapshots=gen_random_uuid() WHERE singleton;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 NEW.public_revision=gen_random_uuid(); RETURN NEW;
END $$;
CREATE TRIGGER snapshot_public_revision BEFORE INSERT OR UPDATE OR DELETE ON hydra.snapshot_manifest
 FOR EACH ROW EXECUTE FUNCTION hydra.snapshot_public_revision();
