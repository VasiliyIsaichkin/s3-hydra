ALTER TABLE mutation_attempt ADD COLUMN dispatch_token bigint CHECK(dispatch_token>=0);
UPDATE mutation_attempt SET dispatch_token=lease_token;
ALTER TABLE mutation_attempt ALTER COLUMN dispatch_token SET DEFAULT 0, ALTER COLUMN dispatch_token SET NOT NULL;
CREATE FUNCTION protect_dispatch_token() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.dispatch_token IS DISTINCT FROM OLD.dispatch_token THEN RAISE EXCEPTION 'immutable_dispatch_token'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_dispatch_token BEFORE UPDATE ON mutation_attempt FOR EACH ROW EXECUTE FUNCTION protect_dispatch_token();
CREATE INDEX pending_native_dispatch ON mutation_attempt(operation_id) WHERE request_phase IN ('publish_armed','publish_dispatched','native_completed');
