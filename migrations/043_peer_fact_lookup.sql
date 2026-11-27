-- Derived lookup only. Immutable original wire bytes/hash are unchanged.
ALTER TABLE inbox_event ADD COLUMN fact_identity text, ADD COLUMN fact_revision bigint;
ALTER TABLE inbox_event ADD CONSTRAINT inbox_fact_bounds CHECK (
 (fact_identity IS NULL AND fact_revision IS NULL) OR
 (octet_length(fact_identity) BETWEEN 1 AND 4096 AND fact_revision>0)
);
CREATE INDEX inbox_fact_lookup ON inbox_event(sender_site,record_kind,fact_identity,fact_revision DESC) WHERE fact_identity IS NOT NULL;
CREATE FUNCTION protect_inbox_fact_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.fact_identity IS NOT NULL AND (NEW.fact_identity,NEW.fact_revision) IS DISTINCT FROM (OLD.fact_identity,OLD.fact_revision)
 THEN RAISE EXCEPTION 'immutable_fact_identity'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_inbox_fact_identity BEFORE UPDATE ON inbox_event FOR EACH ROW EXECUTE FUNCTION protect_inbox_fact_identity();
