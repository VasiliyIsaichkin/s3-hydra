ALTER TABLE multipart_upload ADD COLUMN owner_site_id uuid REFERENCES site,
 ADD COLUMN owner_epoch bigint NOT NULL DEFAULT 1 CHECK(owner_epoch>0),
 ADD COLUMN dispatch_closed boolean NOT NULL DEFAULT false, ADD COLUMN transfer_id uuid;
UPDATE multipart_upload SET owner_site_id=COALESCE(origin_site_id,
 (SELECT site_id FROM peer_local_state WHERE enabled),
 (SELECT id FROM site WHERE NOT deleted ORDER BY id LIMIT 1));
ALTER TABLE multipart_upload ALTER COLUMN owner_site_id SET NOT NULL;
CREATE FUNCTION multipart_default_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.owner_site_id IS NULL THEN
  NEW.owner_site_id=COALESCE(NEW.origin_site_id,
   (SELECT site_id FROM peer_local_state WHERE enabled),
   (SELECT site_id FROM runtime_state LIMIT 1),
   (SELECT id FROM site WHERE NOT deleted ORDER BY id LIMIT 1));
 END IF;
 NEW.origin_site_id=COALESCE(NEW.origin_site_id,NEW.owner_site_id);
 RETURN NEW;
END $$;
CREATE TRIGGER multipart_default_owner BEFORE INSERT ON multipart_upload
 FOR EACH ROW EXECUTE FUNCTION multipart_default_owner();
CREATE TABLE multipart_handoff (
 id uuid PRIMARY KEY, upload_id uuid REFERENCES multipart_upload NOT NULL,
 owner_epoch bigint NOT NULL CHECK(owner_epoch>0), from_site uuid REFERENCES site NOT NULL,
 to_site uuid REFERENCES site NOT NULL, state text NOT NULL CHECK(state IN ('draining','granted','accepted')),
 manifest_hash bytea CHECK(manifest_hash IS NULL OR octet_length(manifest_hash)=32),
 manifest_counter bigint, reason text, updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(upload_id,owner_epoch), CHECK(from_site<>to_site)
);
ALTER TABLE multipart_part_write ADD COLUMN owner_epoch bigint NOT NULL DEFAULT 1;
ALTER TABLE mutation_attempt ADD COLUMN mpu_owner_epoch bigint;
CREATE FUNCTION hydra_mpu_owned(target uuid,allow_closed boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM multipart_upload u WHERE u.logical_upload_id=target
 AND u.owner_site_id=COALESCE((SELECT site_id FROM peer_local_state WHERE enabled),
 (SELECT site_id FROM runtime_state LIMIT 1),(SELECT id FROM site WHERE NOT deleted ORDER BY id LIMIT 1))
 AND (allow_closed OR NOT u.dispatch_closed))
$$;
GRANT EXECUTE ON FUNCTION hydra_mpu_owned(uuid,boolean) TO hydra_runtime;
