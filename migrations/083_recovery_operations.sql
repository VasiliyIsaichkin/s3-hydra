CREATE TABLE hydra.recovery_operation (
 id uuid PRIMARY KEY, local_site uuid NOT NULL, remote_site uuid,
 kind text NOT NULL CHECK(kind IN ('snapshot_export','rejoin_journal','rejoin_snapshot','bootstrap','replacement','s3_preview','s3_apply','compaction')),
 expected_generation bigint NOT NULL CHECK(expected_generation>0), decision_generation bigint NOT NULL CHECK(decision_generation>0),
 request_body jsonb NOT NULL CHECK(octet_length(request_body::text)<=16384),request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
 phase text NOT NULL DEFAULT 'queued' CHECK(phase IN ('queued','prepare','offer','export','transfer','verify','overlay','catchup','switch','reconcile','checkpoint','complete','blocked','failed')),
 progress jsonb NOT NULL DEFAULT '{}', safe_error text, revision uuid NOT NULL DEFAULT gen_random_uuid(),
 owner_instance uuid, lease_token bigint NOT NULL DEFAULT 0, lease_until timestamptz,
 next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX recovery_work ON hydra.recovery_operation(next_attempt_at,id) WHERE phase NOT IN ('complete','failed');
CREATE FUNCTION hydra.protect_recovery_request() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.id,NEW.local_site,NEW.remote_site,NEW.kind,NEW.expected_generation,NEW.decision_generation,NEW.request_body,NEW.request_hash)
 IS DISTINCT FROM (OLD.id,OLD.local_site,OLD.remote_site,OLD.kind,OLD.expected_generation,OLD.decision_generation,OLD.request_body,OLD.request_hash) THEN
 RAISE EXCEPTION 'immutable_recovery_request'; END IF;RETURN NEW;
END $$;
CREATE TRIGGER immutable_recovery_request BEFORE UPDATE ON hydra.recovery_operation FOR EACH ROW EXECUTE FUNCTION hydra.protect_recovery_request();
CREATE FUNCTION hydra.peer_absence_expired(seen timestamptz,evaluated_at timestamptz,threshold_ms bigint) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT COALESCE(seen<=evaluated_at-(threshold_ms*interval '1 millisecond'),false)
$$;
GRANT EXECUTE ON FUNCTION hydra.peer_absence_expired(timestamptz,timestamptz,bigint) TO hydra_runtime;
