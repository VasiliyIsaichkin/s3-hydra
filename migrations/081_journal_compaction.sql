CREATE TABLE hydra.journal_floor (
 producer_site uuid NOT NULL, epoch uuid NOT NULL, retained_floor bigint NOT NULL CHECK(retained_floor>=1),
 clock_ms bigint NOT NULL DEFAULT 0, clock_counter bigint NOT NULL DEFAULT 0 CHECK(clock_counter>=0),
 changed_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(producer_site,epoch)
);
CREATE TABLE hydra.compact_event_identity (
 producer_site uuid NOT NULL, epoch uuid NOT NULL, sequence bigint NOT NULL CHECK(sequence>0),
 event_id uuid NOT NULL, envelope_hash bytea NOT NULL CHECK(octet_length(envelope_hash)=32),
 payload_hash bytea NOT NULL CHECK(octet_length(payload_hash)=32),
 PRIMARY KEY(producer_site,epoch,sequence), UNIQUE(producer_site,event_id)
);
CREATE TRIGGER immutable_compact_identity BEFORE UPDATE ON hydra.compact_event_identity FOR EACH ROW EXECUTE FUNCTION hydra.reject_record_update();
