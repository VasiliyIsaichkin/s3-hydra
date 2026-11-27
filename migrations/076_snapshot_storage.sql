ALTER TABLE hydra.snapshot_manifest DROP CONSTRAINT snapshot_manifest_lifecycle_check;
ALTER TABLE hydra.snapshot_manifest ADD CHECK(lifecycle IN ('building','complete','retired','failed'));
ALTER TABLE hydra.snapshot_manifest
 ADD COLUMN direction text NOT NULL DEFAULT 'export' CHECK(direction IN ('export','import')),
 ADD COLUMN recovery_operation_id uuid, ADD COLUMN recipient_site_id uuid,
 ADD COLUMN owner_instance uuid, ADD COLUMN lease_token bigint NOT NULL DEFAULT 0 CHECK(lease_token>=0),
 ADD COLUMN lease_until timestamptz, ADD COLUMN source_generation bigint,
 ADD COLUMN format_version integer NOT NULL DEFAULT 1,
 ADD COLUMN manifest_bytes bytea CHECK(octet_length(manifest_bytes)<=1048576),
 ADD COLUMN retained_bytes bigint NOT NULL DEFAULT 0 CHECK(retained_bytes>=0),
 ADD COLUMN safe_error text, ADD COLUMN created_at timestamptz NOT NULL DEFAULT clock_timestamp();
CREATE UNIQUE INDEX snapshot_one_builder ON hydra.snapshot_manifest(direction) WHERE lifecycle='building';
CREATE TABLE hydra.snapshot_staging_record (
 snapshot_id uuid NOT NULL REFERENCES hydra.snapshot_manifest ON DELETE CASCADE,
 record_type integer NOT NULL CHECK(record_type BETWEEN 1 AND 11), producer_site uuid NOT NULL,
 identity bytea NOT NULL CHECK(octet_length(identity) BETWEEN 1 AND 2048), fragment integer NOT NULL CHECK(fragment>=0),
 header bytea NOT NULL CHECK(octet_length(header)<=8192),
 payload bytea NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 262144),
 PRIMARY KEY(snapshot_id,record_type,producer_site,identity,fragment)
);
CREATE TABLE hydra.snapshot_chunk (
 snapshot_id uuid NOT NULL REFERENCES hydra.snapshot_manifest ON DELETE CASCADE,
 number integer NOT NULL CHECK(number>=0), canonical_bytes bytea NOT NULL CHECK(octet_length(canonical_bytes)<=1048576),
 chunk_hash bytea NOT NULL CHECK(octet_length(chunk_hash)=32), chain_hash bytea NOT NULL CHECK(octet_length(chain_hash)=32),
 PRIMARY KEY(snapshot_id,number)
);
CREATE TABLE hydra.snapshot_record_index (
 snapshot_id uuid NOT NULL, record_type integer NOT NULL, producer_site uuid NOT NULL,
 identity bytea NOT NULL, fragment integer NOT NULL, chunk_number integer NOT NULL, record_number integer NOT NULL,
 payload_hash bytea NOT NULL CHECK(octet_length(payload_hash)=32), journal_epoch uuid NOT NULL, sequence bigint CHECK(sequence>0),
 PRIMARY KEY(snapshot_id,record_type,producer_site,identity,fragment),
 FOREIGN KEY(snapshot_id,chunk_number) REFERENCES hydra.snapshot_chunk(snapshot_id,number) ON DELETE CASCADE
);
CREATE INDEX snapshot_event_lookup ON hydra.snapshot_record_index(producer_site,identity) WHERE record_type=1;
CREATE TABLE hydra.snapshot_pin (
 snapshot_id uuid NOT NULL REFERENCES hydra.snapshot_manifest,
 kind text NOT NULL CHECK(kind IN ('semantic_base','export_base','grant','rejoin','checkpoint')), pin_id uuid NOT NULL,
 PRIMARY KEY(snapshot_id,kind,pin_id)
);
CREATE FUNCTION hydra.protect_snapshot_manifest() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.lifecycle IN ('complete','retired') AND
  ((NEW.id,NEW.site_id,NEW.epoch,NEW.barrier,NEW.schema_version,NEW.manifest_bytes,
    NEW.recovery_operation_id,NEW.recipient_site_id,NEW.source_generation,NEW.format_version)
   IS DISTINCT FROM
   (OLD.id,OLD.site_id,OLD.epoch,OLD.barrier,OLD.schema_version,OLD.manifest_bytes,
    OLD.recovery_operation_id,OLD.recipient_site_id,OLD.source_generation,OLD.format_version)
   OR NEW.lifecycle NOT IN ('complete','retired')) THEN RAISE EXCEPTION 'immutable_snapshot_manifest'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_snapshot_manifest BEFORE UPDATE ON hydra.snapshot_manifest FOR EACH ROW EXECUTE FUNCTION hydra.protect_snapshot_manifest();
CREATE TRIGGER immutable_snapshot_chunk BEFORE UPDATE ON hydra.snapshot_chunk FOR EACH ROW EXECUTE FUNCTION hydra.reject_record_update();
CREATE TRIGGER immutable_snapshot_index BEFORE UPDATE ON hydra.snapshot_record_index FOR EACH ROW EXECUTE FUNCTION hydra.reject_record_update();
