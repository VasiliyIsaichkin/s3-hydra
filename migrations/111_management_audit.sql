-- Local command correlation and audit. Existing receipts and digests remain readable.
CREATE TABLE hydra.management_command_outcome (
 operation_id uuid PRIMARY KEY,
 audit_id uuid NOT NULL DEFAULT gen_random_uuid(),
 actor_id uuid NOT NULL,
 request_id uuid NOT NULL,
 terminal_result text CHECK(terminal_result IN ('succeeded','failed')),
 completed_at timestamptz,
 CHECK ((terminal_result IS NULL)=(completed_at IS NULL))
);
CREATE INDEX management_terminal_audit ON hydra.management_command_outcome(audit_id) WHERE completed_at IS NOT NULL;
CREATE INDEX management_terminal_occurred ON hydra.management_command_outcome(completed_at DESC,audit_id) WHERE completed_at IS NOT NULL;
CREATE VIEW hydra.management_operation_audit AS
 SELECT audit_id AS id,'ui_user'::text AS actor_kind,actor_id,'operation_result'::text AS action,
        ARRAY[operation_id] AS resource_refs,completed_at AS occurred_at,terminal_result AS result,
        NULL::text AS reason,request_id,operation_id
 FROM hydra.management_command_outcome WHERE completed_at IS NOT NULL;
GRANT SELECT,INSERT,UPDATE ON hydra.management_command_outcome TO hydra_runtime;
GRANT SELECT ON hydra.management_operation_audit TO hydra_runtime;

CREATE FUNCTION hydra.management_command_terminal(p_id uuid,p_state text) RETURNS void LANGUAGE sql AS $$
 UPDATE hydra.management_command_outcome
 SET terminal_result=CASE WHEN p_state IN ('succeeded','applied','complete') THEN 'succeeded' ELSE 'failed' END,
     completed_at=clock_timestamp()
 WHERE operation_id=p_id AND completed_at IS NULL
 AND p_state IN ('succeeded','applied','complete','failed','cancelled','superseded');
$$;
CREATE FUNCTION hydra.management_outcome_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s text;
BEGIN
 IF TG_TABLE_SCHEMA<>'hydra' AND TG_TABLE_SCHEMA IS DISTINCT FROM
   (SELECT format('hydra_projection_%s',g.slot) FROM hydra.projection_state s
    JOIN hydra.projection_generation g ON g.generation=s.active_generation WHERE s.singleton)
 THEN RETURN NULL; END IF;
 s=COALESCE(to_jsonb(NEW)->>'state',to_jsonb(NEW)->>'phase');
 PERFORM hydra.management_command_terminal(NEW.id,s);
 RETURN NULL;
END $$;
CREATE TRIGGER management_terminal AFTER UPDATE OF phase ON hydra.recovery_operation
 FOR EACH ROW WHEN (NEW.phase IS DISTINCT FROM OLD.phase) EXECUTE FUNCTION hydra.management_outcome_capture();

CREATE FUNCTION hydra.management_command_accept() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s text;
BEGIN
 IF NEW.request_id IS NULL OR NEW.response_status<>202 OR NEW.operation_id IS NULL THEN RETURN NULL; END IF;
 IF TG_TABLE_SCHEMA IS DISTINCT FROM
   (SELECT format('hydra_projection_%s',g.slot) FROM hydra.projection_state p
    JOIN hydra.projection_generation g ON g.generation=p.active_generation WHERE p.singleton)
 THEN RETURN NULL; END IF;
 INSERT INTO hydra.management_command_outcome(operation_id,actor_id,request_id)
 VALUES(NEW.operation_id,NEW.actor_id,NEW.request_id) ON CONFLICT(operation_id) DO NOTHING;
 SELECT state INTO s FROM source_operation WHERE id=NEW.operation_id;
 IF NOT FOUND THEN SELECT state INTO s FROM credential_apply WHERE id=NEW.operation_id; END IF;
 IF NOT FOUND THEN SELECT phase INTO s FROM hydra.recovery_operation WHERE id=NEW.operation_id; END IF;
 PERFORM hydra.management_command_terminal(NEW.operation_id,s);
 RETURN NULL;
END $$;
CREATE FUNCTION hydra.management_receipt_context() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.request_id IS NULL THEN NEW.request_id=NULLIF(current_setting('hydra.management_request_id',true),'')::uuid; END IF;
 IF NEW.response_status=202 AND NEW.operation_id IS NULL THEN NEW.operation_id=(NEW.response->>'id')::uuid; END IF;
 RETURN NEW;
END $$;
DO $$
DECLARE bank text;
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  EXECUTE format($sql$ALTER TABLE %I.audit_event
   ADD COLUMN request_id uuid DEFAULT NULLIF(current_setting('hydra.management_request_id',true),'')::uuid,
   ADD COLUMN operation_id uuid$sql$,bank);
  EXECUTE format($sql$ALTER TABLE %I.management_idempotency
   ADD COLUMN request_id uuid, ADD COLUMN operation_id uuid$sql$,bank);
  EXECUTE format('CREATE TRIGGER management_receipt_context BEFORE INSERT ON %I.management_idempotency FOR EACH ROW EXECUTE FUNCTION hydra.management_receipt_context()',bank);
  EXECUTE format('CREATE TRIGGER management_command_accept AFTER INSERT ON %I.management_idempotency FOR EACH ROW EXECUTE FUNCTION hydra.management_command_accept()',bank);
  EXECUTE format('CREATE TRIGGER management_terminal AFTER UPDATE OF state ON %I.source_operation FOR EACH ROW WHEN (NEW.state IS DISTINCT FROM OLD.state) EXECUTE FUNCTION hydra.management_outcome_capture()',bank);
  EXECUTE format('CREATE TRIGGER management_terminal AFTER UPDATE OF state ON %I.credential_apply FOR EACH ROW WHEN (NEW.state IS DISTINCT FROM OLD.state) EXECUTE FUNCTION hydra.management_outcome_capture()',bank);
 END LOOP;
END $$;
