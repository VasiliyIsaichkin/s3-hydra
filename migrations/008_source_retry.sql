ALTER TABLE source_operation
 ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT now(),
 ADD COLUMN retry_count integer NOT NULL DEFAULT 0 CHECK(retry_count BETWEEN 0 AND 31),
 ADD COLUMN last_error_code text CHECK(last_error_code IS NULL OR last_error_code ~ '^[A-Za-z0-9]{1,80}$');
CREATE INDEX source_operation_due ON source_operation(next_attempt_at,created_at,id) WHERE state='running' AND kind<>'source_attach';
GRANT SELECT,INSERT,UPDATE,DELETE ON source_operation TO hydra_runtime;
