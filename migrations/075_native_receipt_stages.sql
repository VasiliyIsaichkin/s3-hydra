ALTER TABLE hydra.native_response_receipt ADD COLUMN stage text NOT NULL DEFAULT 'put'
 CHECK(stage IN ('put','delete','multipart_transport'));
ALTER TABLE hydra.native_response_receipt DROP CONSTRAINT native_response_receipt_pkey;
ALTER TABLE hydra.native_response_receipt ADD PRIMARY KEY(attempt_id,stage);
ALTER TABLE hydra.native_response_receipt ADD COLUMN restored_generation bigint;
CREATE INDEX native_receipt_restore ON hydra.native_response_receipt(recorded_at) WHERE restored_generation IS NULL;
CREATE FUNCTION hydra.protect_native_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.attempt_id,NEW.operation_id,NEW.source_id,NEW.generation,NEW.stage,NEW.receipt,NEW.receipt_hash,NEW.recorded_at)
 IS DISTINCT FROM (OLD.attempt_id,OLD.operation_id,OLD.source_id,OLD.generation,OLD.stage,OLD.receipt,OLD.receipt_hash,OLD.recorded_at)
 THEN RAISE EXCEPTION 'immutable_native_receipt'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_native_receipt BEFORE UPDATE ON hydra.native_response_receipt FOR EACH ROW EXECUTE FUNCTION hydra.protect_native_receipt();
