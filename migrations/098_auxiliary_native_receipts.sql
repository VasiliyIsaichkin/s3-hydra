CREATE TABLE hydra.native_aux_attempt (
 kind text NOT NULL CHECK(kind IN ('create','part','abort','policy')),
 subject_id uuid NOT NULL,source_id uuid NOT NULL,ordinal bigint NOT NULL CHECK(ordinal>=0),
 generation bigint NOT NULL CHECK(generation>0),scope jsonb NOT NULL CHECK(octet_length(scope::text)<=262144),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),PRIMARY KEY(kind,subject_id,source_id,ordinal)
);
CREATE TABLE hydra.native_aux_receipt (
 kind text NOT NULL,subject_id uuid NOT NULL,source_id uuid NOT NULL,ordinal bigint NOT NULL,
 receipt bytea NOT NULL CHECK(octet_length(receipt) BETWEEN 1 AND 262144),
 receipt_hash bytea NOT NULL CHECK(octet_length(receipt_hash)=32),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),restored_generation bigint,
 next_restore_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(kind,subject_id,source_id,ordinal),
 FOREIGN KEY(kind,subject_id,source_id,ordinal) REFERENCES hydra.native_aux_attempt
);
CREATE INDEX native_aux_restore ON hydra.native_aux_receipt(recorded_at) WHERE restored_generation IS NULL;
CREATE FUNCTION hydra.protect_aux_intent() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW IS DISTINCT FROM OLD THEN RAISE EXCEPTION 'immutable_aux_intent'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_aux_intent BEFORE UPDATE ON hydra.native_aux_attempt FOR EACH ROW EXECUTE FUNCTION hydra.protect_aux_intent();
CREATE FUNCTION hydra.protect_aux_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.kind,NEW.subject_id,NEW.source_id,NEW.ordinal,NEW.receipt,NEW.receipt_hash,NEW.recorded_at)
 IS DISTINCT FROM (OLD.kind,OLD.subject_id,OLD.source_id,OLD.ordinal,OLD.receipt,OLD.receipt_hash,OLD.recorded_at)
 THEN RAISE EXCEPTION 'immutable_aux_receipt'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_aux_receipt BEFORE UPDATE ON hydra.native_aux_receipt FOR EACH ROW EXECUTE FUNCTION hydra.protect_aux_receipt();
