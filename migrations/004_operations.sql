CREATE TABLE operation (
 id uuid PRIMARY KEY, bucket_id uuid NOT NULL REFERENCES virtual_bucket, key_bytes bytea CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024) NOT NULL, key_hash bytea CHECK(octet_length(key_hash) = 32) NOT NULL,
 origin_site uuid NOT NULL REFERENCES site, kind text NOT NULL CHECK(kind IN ('put','delete','delete_version','metadata')),
 actor_id uuid, prepared_clock action_clock, commit_clock action_clock, policy_context jsonb NOT NULL DEFAULT '{"schemaVersion":1}',
 state text NOT NULL DEFAULT 'prepared' CHECK(state IN ('prepared','indeterminate','metadata_committed','failed')),
 expected_parents uuid[] NOT NULL DEFAULT '{}', request_digest bytea CHECK(octet_length(request_digest) = 32) NOT NULL, result_revision_id uuid REFERENCES object_revision,
 record_version bigint CHECK(record_version >= 0) NOT NULL DEFAULT 0, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(result_revision_id,bucket_id,key_bytes) REFERENCES object_revision(id,bucket_id,key_bytes)
);
CREATE INDEX operation_state ON operation(state,updated_at);
CREATE INDEX operation_key ON operation(bucket_id,key_hash);
CREATE TABLE object_lease (
 bucket_id uuid NOT NULL REFERENCES virtual_bucket, key_bytes bytea CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024) NOT NULL, key_hash bytea CHECK(octet_length(key_hash) = 32) NOT NULL,
 owner_instance uuid NOT NULL, token bigint CHECK(token >= 0) NOT NULL, expires_at timestamptz NOT NULL,
 operation_id uuid NOT NULL REFERENCES operation, phase text NOT NULL DEFAULT 'prepared', PRIMARY KEY(bucket_id,key_bytes)
);
CREATE TABLE mutation_attempt (
 id uuid PRIMARY KEY, operation_id uuid NOT NULL REFERENCES operation, source_id uuid NOT NULL REFERENCES source_connection,
 attempt bigint CHECK(attempt >= 0) NOT NULL, lease_token bigint CHECK(lease_token >= 0) NOT NULL, expected_native_state jsonb NOT NULL,
 request_phase text NOT NULL, native_result jsonb, verification_state text NOT NULL, UNIQUE(operation_id,source_id,attempt)
);
CREATE TABLE repair_job (
 id uuid PRIMARY KEY, revision_id uuid NOT NULL REFERENCES object_revision, destination_source_id uuid NOT NULL REFERENCES source_connection,
 kind text NOT NULL CHECK(kind IN ('repair','verify','delete')), next_attempt_at timestamptz NOT NULL DEFAULT now(),
 attempt_count bigint CHECK(attempt_count >= 0) NOT NULL DEFAULT 0, lease_owner uuid, lease_token bigint CHECK(lease_token >= 0) NOT NULL DEFAULT 0, lease_until timestamptz,
 state text NOT NULL DEFAULT 'ready' CHECK(state IN ('ready','leased','blocked','complete')), blocked_reason text,
 UNIQUE(revision_id,destination_source_id,kind)
);
CREATE INDEX job_ready ON repair_job(next_attempt_at,id) WHERE state='ready';
CREATE INDEX job_expired ON repair_job(lease_until,id) WHERE state='leased';
CREATE TABLE multipart_upload (
 logical_upload_id uuid PRIMARY KEY, bucket_id uuid NOT NULL REFERENCES virtual_bucket, key_bytes bytea CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024) NOT NULL,
 principal_id uuid NOT NULL REFERENCES s3_principal, state text NOT NULL, generation bigint CHECK(generation >= 0) NOT NULL DEFAULT 0,
 metadata jsonb NOT NULL, policy_context jsonb NOT NULL, expected_parents uuid[] NOT NULL,
 created_clock action_clock, state_clock action_clock, acknowledged_manifest_revision bigint CHECK(acknowledged_manifest_revision >= 0) NOT NULL DEFAULT 0,
 anchor_sources uuid[] NOT NULL, completion_manifest_digest bytea CHECK(octet_length(completion_manifest_digest) = 32), result_revision_id uuid REFERENCES object_revision,
 last_activity_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX multipart_key ON multipart_upload(bucket_id,key_bytes);
CREATE INDEX multipart_state ON multipart_upload(state,last_activity_at);
CREATE TABLE multipart_part (
 upload_id uuid NOT NULL REFERENCES multipart_upload, part_number integer NOT NULL CHECK(part_number BETWEEN 1 AND 10000),
 generation bigint CHECK(generation >= 0) NOT NULL, part_revision_id uuid NOT NULL UNIQUE, commit_clock action_clock,
 size bigint CHECK(size >= 0) NOT NULL, logical_etag text NOT NULL, md5 bytea, sha256 bytea CHECK(octet_length(sha256)=32), current boolean NOT NULL DEFAULT false,
 PRIMARY KEY(upload_id,part_number,generation)
);
CREATE UNIQUE INDEX current_part ON multipart_part(upload_id,part_number) WHERE current;
CREATE TABLE multipart_source (
 upload_id uuid NOT NULL REFERENCES multipart_upload, source_id uuid NOT NULL REFERENCES source_connection,
 native_upload_id text NOT NULL, native_part_etags jsonb NOT NULL, generation bigint CHECK(generation >= 0) NOT NULL,
 config_generation bigint CHECK(config_generation >= 0) NOT NULL, state text NOT NULL, clock action_clock, PRIMARY KEY(upload_id,source_id,generation)
);
CREATE TABLE outbox_event (
 event_id uuid PRIMARY KEY, producer_id uuid NOT NULL, event_type text NOT NULL, payload bytea NOT NULL,
 payload_hash bytea CHECK(octet_length(payload_hash) = 32) NOT NULL, publication_seq bigint CHECK(publication_seq >= 0), created_at timestamptz NOT NULL DEFAULT now(), UNIQUE(producer_id,event_type)
);
CREATE INDEX unpublished ON outbox_event(event_id) WHERE publication_seq IS NULL;
CREATE TABLE publication_state (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), epoch uuid NOT NULL, last_sequence bigint CHECK(last_sequence >= 0) NOT NULL DEFAULT 0
);
CREATE TABLE published_event (
 epoch uuid NOT NULL, sequence bigint CHECK(sequence >= 0) NOT NULL CHECK(sequence>0), event_id uuid NOT NULL UNIQUE REFERENCES outbox_event,
 canonical_bytes bytea NOT NULL, payload_hash bytea CHECK(octet_length(payload_hash) = 32) NOT NULL, published_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(epoch,sequence)
);
CREATE TABLE inbox_event (
 sender_site uuid NOT NULL REFERENCES site, epoch uuid NOT NULL, sequence bigint CHECK(sequence >= 0) NOT NULL CHECK(sequence>0), event_id uuid NOT NULL UNIQUE,
 payload_hash bytea CHECK(octet_length(payload_hash) = 32) NOT NULL, state text NOT NULL CHECK(state IN ('received','applied','pending_dependency','quarantined')),
 PRIMARY KEY(sender_site,epoch,sequence)
);
-- No age-only purge. These are durable facts, not TTL cache entries.
CREATE FUNCTION reject_identity_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.id,NEW.bucket_id,NEW.source_id) IS DISTINCT FROM (OLD.id,OLD.bucket_id,OLD.source_id) THEN
  RAISE EXCEPTION 'immutable_binding';
 END IF; RETURN NEW;
END $$;
CREATE TRIGGER immutable_binding BEFORE UPDATE ON bucket_source FOR EACH ROW EXECUTE FUNCTION reject_identity_change();
CREATE FUNCTION reject_source_identity_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.endpoint,NEW.normalized_endpoint,NEW.bucket_name) IS DISTINCT FROM (OLD.endpoint,OLD.normalized_endpoint,OLD.bucket_name)
 AND (EXISTS(SELECT 1 FROM bucket_source WHERE source_id=OLD.id)
 OR EXISTS(SELECT 1 FROM replica_state WHERE source_id=OLD.id)
 OR EXISTS(SELECT 1 FROM probe_run WHERE source_id=OLD.id)
 OR EXISTS(SELECT 1 FROM multipart_source WHERE source_id=OLD.id)
 OR EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=OLD.id)) THEN
  RAISE EXCEPTION 'immutable_source';
 END IF; RETURN NEW;
END $$;
CREATE TRIGGER immutable_source BEFORE UPDATE ON source_connection FOR EACH ROW EXECUTE FUNCTION reject_source_identity_change();
CREATE FUNCTION protect_operation_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.id,NEW.bucket_id,NEW.key_bytes,NEW.key_hash,NEW.origin_site,NEW.kind,NEW.request_digest,NEW.expected_parents)
 IS DISTINCT FROM (OLD.id,OLD.bucket_id,OLD.key_bytes,OLD.key_hash,OLD.origin_site,OLD.kind,OLD.request_digest,OLD.expected_parents) THEN
  RAISE EXCEPTION 'immutable_operation';
 END IF; RETURN NEW;
END $$;
CREATE TRIGGER immutable_operation BEFORE UPDATE ON operation FOR EACH ROW EXECUTE FUNCTION protect_operation_identity();
CREATE FUNCTION protect_outbox_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.event_id,NEW.producer_id,NEW.event_type,NEW.payload,NEW.payload_hash)
 IS DISTINCT FROM (OLD.event_id,OLD.producer_id,OLD.event_type,OLD.payload,OLD.payload_hash) THEN
  RAISE EXCEPTION 'immutable_event';
 END IF; RETURN NEW;
END $$;
CREATE TRIGGER immutable_outbox BEFORE UPDATE ON outbox_event FOR EACH ROW EXECUTE FUNCTION protect_outbox_identity();
CREATE FUNCTION reject_record_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW IS DISTINCT FROM OLD THEN RAISE EXCEPTION 'immutable_record'; END IF; RETURN NEW;
END $$;
CREATE TRIGGER immutable_revision BEFORE UPDATE ON object_revision FOR EACH ROW EXECUTE FUNCTION reject_record_update();
CREATE TRIGGER immutable_audit BEFORE UPDATE ON audit_event FOR EACH ROW EXECUTE FUNCTION reject_record_update();
CREATE TRIGGER immutable_publication BEFORE UPDATE ON published_event FOR EACH ROW EXECUTE FUNCTION reject_record_update();
