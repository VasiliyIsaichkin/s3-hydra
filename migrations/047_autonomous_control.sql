CREATE TABLE management_frontier (
 producer_site uuid PRIMARY KEY REFERENCES site, ordinal bigint NOT NULL CHECK(ordinal>=0)
);
CREATE TABLE control_action (
 producer_site uuid NOT NULL REFERENCES site, action_id uuid NOT NULL,
 ordinal bigint NOT NULL CHECK(ordinal>0), context_bytes bytea NOT NULL,
 event_clock action_clock NOT NULL,
 state text NOT NULL DEFAULT 'applied' CHECK(state IN ('applied','blocked','superseded')),
 reason text, PRIMARY KEY(producer_site,action_id), UNIQUE(producer_site,ordinal)
);
CREATE TABLE control_proposal (
 entity_type text NOT NULL, entity_id uuid NOT NULL, field_path text NOT NULL,
 producer_site uuid NOT NULL, action_id uuid NOT NULL, ordinal bigint NOT NULL,
 mutation_bytes bytea NOT NULL CHECK(octet_length(mutation_bytes)<=262144),
 PRIMARY KEY(entity_type,entity_id,field_path,producer_site,action_id),
 FOREIGN KEY(producer_site,action_id) REFERENCES control_action(producer_site,action_id)
);
CREATE INDEX control_field_latest ON control_proposal(entity_type,entity_id,field_path,producer_site,ordinal DESC);
CREATE TABLE config_capture_baseline (
 entity_type text NOT NULL, entity_id uuid NOT NULL, field_path text NOT NULL,
 semantic_hash bytea NOT NULL CHECK(octet_length(semantic_hash)=32),
 PRIMARY KEY(entity_type,entity_id,field_path)
);
CREATE TABLE primary_change_history (
 action_id uuid PRIMARY KEY, primary_site uuid NOT NULL REFERENCES site,
 event_clock action_clock NOT NULL
);
ALTER TABLE bucket_policy ADD COLUMN partition_background text NOT NULL DEFAULT 'defer' CHECK(partition_background IN ('defer','local_primary'));
CREATE TRIGGER immutable_control_proposal BEFORE UPDATE ON control_proposal FOR EACH ROW EXECUTE FUNCTION reject_record_update();
CREATE TRIGGER immutable_primary_change BEFORE UPDATE ON primary_change_history FOR EACH ROW EXECUTE FUNCTION reject_record_update();
