-- Legacy bytes remain immutable; new streams start only on empty installations.
CREATE TABLE peer_local_state (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 installation_id uuid NOT NULL, site_id uuid NOT NULL REFERENCES site,
 primary_site_id uuid NOT NULL REFERENCES site, enabled boolean NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE SEQUENCE outbox_enqueue_order;
GRANT USAGE,SELECT ON SEQUENCE outbox_enqueue_order TO hydra_runtime;
ALTER TABLE outbox_event
 ADD COLUMN payload_format text NOT NULL DEFAULT 'legacy_json_v1' CHECK(payload_format IN ('legacy_json_v1','protobuf_event_v1')),
 ADD COLUMN producer_site uuid REFERENCES site,
 ADD COLUMN wire_schema integer,
 ADD COLUMN min_reader integer,
 ADD COLUMN enqueue_order bigint,
 ADD COLUMN action_group uuid,
 ADD COLUMN event_clock action_clock;
ALTER TABLE outbox_event DROP CONSTRAINT outbox_event_producer_id_event_type_key;
CREATE UNIQUE INDEX legacy_outbox_identity ON outbox_event(producer_id,event_type) WHERE payload_format='legacy_json_v1';
CREATE UNIQUE INDEX wire_enqueue_identity ON outbox_event(enqueue_order) WHERE enqueue_order IS NOT NULL;
CREATE INDEX wire_unpublished ON outbox_event(enqueue_order) WHERE payload_format='protobuf_event_v1' AND publication_seq IS NULL;
CREATE INDEX wire_clock ON outbox_event(((event_clock).utc_ms) DESC,((event_clock).logical_counter) DESC) WHERE payload_format='protobuf_event_v1';
ALTER TABLE published_event
 ADD COLUMN payload_format text NOT NULL DEFAULT 'legacy_json_v1',
 ADD COLUMN envelope_hash bytea CHECK(envelope_hash IS NULL OR octet_length(envelope_hash)=32);
ALTER TABLE peer_state
 ADD COLUMN applied_seq bigint NOT NULL DEFAULT 0 CHECK(applied_seq>=0),
 ADD COLUMN remote_applied_seq bigint NOT NULL DEFAULT 0 CHECK(remote_applied_seq>=0),
 ADD COLUMN connector_owner uuid,
 ADD COLUMN connector_token bigint NOT NULL DEFAULT 0 CHECK(connector_token>=0),
 ADD COLUMN connector_until timestamptz,
 ADD COLUMN retry_at timestamptz NOT NULL DEFAULT now(),
 ADD COLUMN failures integer NOT NULL DEFAULT 0 CHECK(failures>=0),
 ADD COLUMN max_clock_ms bigint NOT NULL DEFAULT 0,
 ADD COLUMN max_clock_counter bigint NOT NULL DEFAULT 0;
ALTER TABLE inbox_event DROP CONSTRAINT inbox_event_state_check;
ALTER TABLE inbox_event
 ADD COLUMN canonical_bytes bytea,
 ADD COLUMN payload_bytes bytea,
 ADD COLUMN envelope_hash bytea CHECK(envelope_hash IS NULL OR octet_length(envelope_hash)=32),
 ADD COLUMN wire_schema integer,
 ADD COLUMN min_reader integer,
 ADD COLUMN record_kind text,
 ADD COLUMN action_group uuid,
 ADD COLUMN group_index integer,
 ADD COLUMN group_count integer,
 ADD COLUMN pending_reason text,
 ADD COLUMN lease_owner uuid,
 ADD COLUMN lease_token bigint NOT NULL DEFAULT 0,
 ADD COLUMN lease_until timestamptz,
 ADD COLUMN received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 ADD COLUMN applied_at timestamptz,
 ADD CONSTRAINT inbox_event_state_check CHECK(state IN ('received','applied','pending_dependency','pending_feature','quarantined'));
CREATE INDEX inbox_work ON inbox_event(received_at,sender_site,sequence) WHERE state IN ('received','pending_dependency');
CREATE INDEX inbox_group ON inbox_event(sender_site,action_group,group_index) WHERE action_group IS NOT NULL;
CREATE UNIQUE INDEX inbox_group_member ON inbox_event(sender_site,action_group,group_index) WHERE action_group IS NOT NULL;
CREATE INDEX inbox_unapplied_prefix ON inbox_event(sender_site,epoch,sequence) WHERE state<>'applied';
CREATE TABLE peer_dependency (
 event_id uuid NOT NULL REFERENCES inbox_event(event_id), kind text NOT NULL, identity text NOT NULL,
 required_revision bigint NOT NULL DEFAULT 0 CHECK(required_revision>=0), PRIMARY KEY(event_id,kind,identity)
);
CREATE INDEX dependency_resolution ON peer_dependency(kind,identity,event_id);
CREATE TABLE local_projection_fact (
 kind text NOT NULL, identity text NOT NULL,
 revision bigint NOT NULL CHECK(revision>0), payload_hash bytea NOT NULL CHECK(octet_length(payload_hash)=32),
 clock action_clock NOT NULL, PRIMARY KEY(kind,identity)
);
CREATE TABLE applied_projection_fact (
 producer_site uuid NOT NULL REFERENCES site, kind text NOT NULL, identity text NOT NULL,
 revision bigint NOT NULL CHECK(revision>0), payload_hash bytea NOT NULL CHECK(octet_length(payload_hash)=32),
 PRIMARY KEY(producer_site,kind,identity)
);
CREATE TABLE captured_local_event (
 event_id uuid PRIMARY KEY, trigger_kind text NOT NULL, trigger_hash bytea NOT NULL CHECK(octet_length(trigger_hash)=32)
);
CREATE TABLE peer_inflight (
 producer_site uuid NOT NULL REFERENCES site, operation_id uuid NOT NULL,
 bucket_id uuid NOT NULL, key_bytes bytea NOT NULL CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024),
 generation bigint NOT NULL CHECK(generation>=0), expires_at timestamptz NOT NULL,
 policy_revision uuid, PRIMARY KEY(producer_site,operation_id)
);
CREATE INDEX peer_inflight_expiry ON peer_inflight(expires_at);
CREATE TABLE peer_pending_conflict (
 bucket_id uuid NOT NULL REFERENCES virtual_bucket,key_bytes bytea NOT NULL,
 event_id uuid NOT NULL REFERENCES inbox_event(event_id),reason text NOT NULL,
 PRIMARY KEY(bucket_id,key_bytes,event_id)
);
CREATE FUNCTION protect_wire_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.payload_format,NEW.producer_site,NEW.wire_schema,NEW.min_reader,NEW.enqueue_order,NEW.action_group,NEW.event_clock)
 IS DISTINCT FROM (OLD.payload_format,OLD.producer_site,OLD.wire_schema,OLD.min_reader,OLD.enqueue_order,OLD.action_group,OLD.event_clock)
 THEN RAISE EXCEPTION 'immutable_wire_event'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_wire_outbox BEFORE UPDATE ON outbox_event FOR EACH ROW EXECUTE FUNCTION protect_wire_outbox();
CREATE FUNCTION protect_inbox_bytes() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.sender_site,NEW.epoch,NEW.sequence,NEW.event_id,NEW.payload_hash,NEW.canonical_bytes,NEW.payload_bytes,NEW.envelope_hash,NEW.wire_schema,NEW.min_reader,NEW.record_kind,NEW.action_group,NEW.group_index,NEW.group_count)
 IS DISTINCT FROM (OLD.sender_site,OLD.epoch,OLD.sequence,OLD.event_id,OLD.payload_hash,OLD.canonical_bytes,OLD.payload_bytes,OLD.envelope_hash,OLD.wire_schema,OLD.min_reader,OLD.record_kind,OLD.action_group,OLD.group_index,OLD.group_count)
 THEN RAISE EXCEPTION 'immutable_inbox_event'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_inbox_bytes BEFORE UPDATE ON inbox_event FOR EACH ROW EXECUTE FUNCTION protect_inbox_bytes();
