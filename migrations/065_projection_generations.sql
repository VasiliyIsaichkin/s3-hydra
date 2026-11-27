-- Recovery control is outside the replaceable application projection.
CREATE TABLE projection_state (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 active_generation bigint NOT NULL DEFAULT 1 CHECK(active_generation>0),
 capture_generation bigint CHECK(capture_generation>active_generation),
 changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO projection_state(singleton) VALUES(true);
CREATE TABLE projection_generation (
 generation bigint PRIMARY KEY CHECK(generation>0),
 slot smallint NOT NULL CHECK(slot IN (1,2)),
 state text NOT NULL CHECK(state IN ('active','building','verified','retired','failed')),
 recovery_operation_id uuid,
 owner_instance uuid, lease_token bigint NOT NULL DEFAULT 0 CHECK(lease_token>=0),
 lease_until timestamptz,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO projection_generation(generation,slot,state) VALUES(1,1,'active');
CREATE UNIQUE INDEX one_active_projection ON projection_generation(state) WHERE state='active';
CREATE UNIQUE INDEX one_building_projection ON projection_generation((true)) WHERE state IN ('building','verified');
CREATE TABLE projection_delta (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 target_generation bigint NOT NULL REFERENCES projection_generation,
 transaction_id xid8 NOT NULL DEFAULT pg_current_xact_id(),
 relation_name text NOT NULL,
 operation text NOT NULL CHECK(operation IN ('INSERT','UPDATE','DELETE')),
 old_key jsonb, row_value jsonb,
 applied boolean NOT NULL DEFAULT false,
 CHECK((operation='DELETE')=(row_value IS NULL))
);
CREATE INDEX projection_delta_pending ON projection_delta(target_generation,id) WHERE NOT applied;
CREATE TABLE native_response_receipt (
 attempt_id uuid PRIMARY KEY,
 operation_id uuid NOT NULL,
 source_id uuid NOT NULL,
 generation bigint NOT NULL CHECK(generation>0),
 receipt_hash bytea NOT NULL CHECK(octet_length(receipt_hash)=32),
 receipt bytea NOT NULL CHECK(octet_length(receipt)<=262144),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION hydra_projection_generation() RETURNS bigint LANGUAGE sql STABLE AS $$
 SELECT active_generation FROM projection_state WHERE singleton
$$;
ALTER TABLE operation ADD COLUMN projection_generation bigint NOT NULL DEFAULT 1 CHECK(projection_generation>0);
ALTER TABLE mutation_attempt ADD COLUMN projection_generation bigint NOT NULL DEFAULT 1 CHECK(projection_generation>0);
ALTER TABLE operation ALTER COLUMN projection_generation SET DEFAULT hydra_projection_generation();
ALTER TABLE mutation_attempt ALTER COLUMN projection_generation SET DEFAULT hydra_projection_generation();
