-- Runtime feedback is separate from compatibility evidence and object outcomes.
CREATE TABLE source_backpressure (
 source_id uuid PRIMARY KEY REFERENCES source_connection(id),
 config_generation bigint NOT NULL,
 credential_generation bigint NOT NULL,
 epoch bigint NOT NULL DEFAULT 1 CHECK(epoch>0),
 strikes integer NOT NULL CHECK(strikes BETWEEN 0 AND 16),
 max_parallel integer NOT NULL CHECK(max_parallel BETWEEN 1 AND 65536),
 successes integer NOT NULL DEFAULT 0 CHECK(successes BETWEEN 0 AND 16),
 spacing_ms integer NOT NULL CHECK(spacing_ms BETWEEN 0 AND 30000),
 retry_at timestamptz NOT NULL,
 next_dispatch_at timestamptz NOT NULL,
 last_status integer NOT NULL CHECK(last_status BETWEEN 0 AND 599),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
GRANT SELECT,INSERT,UPDATE ON source_backpressure TO hydra_runtime;

CREATE FUNCTION notify_source_backpressure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pg_notify('hydra_source_backpressure', NEW.source_id::text);
 RETURN NEW;
END;
$$;
CREATE TRIGGER source_backpressure_wake AFTER INSERT OR UPDATE ON source_backpressure
 FOR EACH ROW EXECUTE FUNCTION notify_source_backpressure();
