ALTER TABLE source_operation ADD COLUMN started boolean NOT NULL DEFAULT false;
ALTER TABLE probe_run ADD COLUMN operation_id uuid REFERENCES source_operation(id);
CREATE INDEX source_operation_pending ON source_operation(created_at,id) WHERE state='running' AND kind<>'source_attach';
CREATE INDEX probe_operation ON probe_run(operation_id) WHERE operation_id IS NOT NULL;
GRANT SELECT,INSERT,UPDATE,DELETE ON source_operation,probe_run TO hydra_runtime;
CREATE FUNCTION guard_source_recovery_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.config_generation<>OLD.config_generation AND (EXISTS(SELECT 1 FROM probe_run WHERE source_id=OLD.id AND cleanup_status<>'clean') OR EXISTS(SELECT 1 FROM source_operation WHERE source_id=OLD.id AND state='running' AND kind<>'source_attach')) THEN
  RAISE EXCEPTION 'source recovery obligations pending' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_source_recovery_generation BEFORE UPDATE ON source_connection FOR EACH ROW EXECUTE FUNCTION guard_source_recovery_generation();
