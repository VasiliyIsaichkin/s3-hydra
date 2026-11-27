CREATE TABLE hydra.projection_fork (
 generation bigint PRIMARY KEY REFERENCES hydra.projection_generation,
 source_generation bigint NOT NULL REFERENCES hydra.projection_generation,
 local_snapshot pg_snapshot,
 phase text NOT NULL DEFAULT 'cloning' CHECK(phase IN ('cloning','copied','overlay','ready','complete','failed')),
 copied_rows bigint NOT NULL DEFAULT 0 CHECK(copied_rows>=0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION hydra.hydra_begin_projection(expected bigint,operation_id uuid,worker uuid) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=hydra,pg_catalog AS $$
DECLARE active bigint; bank smallint; next_generation bigint; existing projection_generation; relations text;
BEGIN
 IF operation_id IS NULL OR worker IS NULL THEN RAISE EXCEPTION 'projection_identity_required' USING ERRCODE='22023'; END IF;
 PERFORM pg_advisory_xact_lock(3829910790);
 SELECT active_generation INTO active FROM projection_state WHERE singleton;
 IF active IS DISTINCT FROM expected THEN RAISE EXCEPTION 'projection_generation_changed' USING ERRCODE='40001'; END IF;
 SELECT * INTO existing FROM projection_generation WHERE recovery_operation_id=operation_id ORDER BY generation DESC LIMIT 1;
 IF FOUND THEN
  IF existing.owner_instance IS DISTINCT FROM worker OR existing.state NOT IN ('building','verified')
   OR existing.lease_until<=clock_timestamp() THEN
   RAISE EXCEPTION 'projection_owner_changed' USING ERRCODE='40001';
  END IF;
  RETURN existing.generation;
 END IF;
 IF EXISTS(SELECT 1 FROM projection_generation WHERE state IN ('building','verified')) THEN
  RAISE EXCEPTION 'projection_busy' USING ERRCODE='55000';
 END IF;
 SELECT (3-slot)::smallint INTO bank FROM projection_generation WHERE generation=active;
 IF NOT pg_try_advisory_xact_lock(3829910800::bigint+bank) THEN
  RAISE EXCEPTION 'projection_bank_pinned' USING ERRCODE='55000';
 END IF;
 SELECT string_agg(format('hydra_projection_%s.%I',bank,name),',') INTO relations FROM projection_relation;
 EXECUTE 'TRUNCATE TABLE '||relations;
 SELECT max(generation)+1 INTO next_generation FROM projection_generation;
 INSERT INTO projection_generation(generation,slot,state,recovery_operation_id,owner_instance,lease_token,lease_until)
  VALUES(next_generation,bank,'building',operation_id,worker,1,clock_timestamp()+interval '30 seconds');
 INSERT INTO projection_fork(generation,source_generation) VALUES(next_generation,active);
 UPDATE projection_state SET capture_generation=next_generation,changed_at=clock_timestamp() WHERE singleton;
 RETURN next_generation;
END $$;
GRANT EXECUTE ON FUNCTION hydra.hydra_begin_projection(bigint,uuid,uuid) TO hydra_runtime;
