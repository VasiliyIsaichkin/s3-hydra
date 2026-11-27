-- A lost MVCC export/clone is not resumable. Only a finished local fork can be
-- adopted; an incomplete copy is emptied under the bank pin before a new RR.
CREATE OR REPLACE FUNCTION hydra.hydra_begin_projection(expected bigint,operation_id uuid,worker uuid) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=hydra,pg_catalog AS $$
DECLARE active bigint; bank smallint; next_generation bigint; existing projection_generation; relations text; cloning boolean;
BEGIN
 IF operation_id IS NULL OR worker IS NULL THEN RAISE EXCEPTION 'projection_identity_required' USING ERRCODE='22023'; END IF;
 PERFORM pg_advisory_xact_lock(3829910790);
 SELECT active_generation INTO active FROM projection_state WHERE singleton;
 IF active IS DISTINCT FROM expected THEN RAISE EXCEPTION 'projection_generation_changed' USING ERRCODE='40001'; END IF;
 SELECT * INTO existing FROM projection_generation WHERE recovery_operation_id=operation_id ORDER BY generation DESC LIMIT 1 FOR UPDATE;
 IF FOUND THEN
  IF existing.state NOT IN ('building','verified') THEN RAISE EXCEPTION 'projection_owner_changed' USING ERRCODE='40001'; END IF;
  IF existing.lease_until>clock_timestamp() THEN
   IF existing.owner_instance IS DISTINCT FROM worker THEN RAISE EXCEPTION 'projection_owner_changed' USING ERRCODE='40001'; END IF;
   RETURN existing.generation;
  END IF;
  SELECT phase='cloning' INTO cloning FROM projection_fork WHERE generation=existing.generation;
  IF cloning THEN
   bank=existing.slot;
   IF NOT pg_try_advisory_xact_lock(3829910800::bigint+bank) THEN RAISE EXCEPTION 'projection_bank_pinned' USING ERRCODE='55000'; END IF;
   SELECT string_agg(format('hydra_projection_%s.%I',bank,name),',') INTO relations FROM projection_relation;
   EXECUTE 'TRUNCATE TABLE '||relations;
   DELETE FROM projection_delta WHERE target_generation=existing.generation;
   DELETE FROM snapshot_projection_record WHERE generation=existing.generation;
   UPDATE projection_fork SET local_snapshot=NULL,copied_rows=0,semantic_overlay=false WHERE generation=existing.generation;
  END IF;
  UPDATE projection_generation SET owner_instance=worker,lease_token=lease_token+1,lease_until=clock_timestamp()+interval '30 seconds' WHERE generation=existing.generation;
  RETURN existing.generation;
 END IF;
 IF EXISTS(SELECT 1 FROM projection_generation WHERE state IN ('building','verified')) THEN RAISE EXCEPTION 'projection_busy' USING ERRCODE='55000'; END IF;
 SELECT (3-slot)::smallint INTO bank FROM projection_generation WHERE generation=active;
 IF NOT pg_try_advisory_xact_lock(3829910800::bigint+bank) THEN RAISE EXCEPTION 'projection_bank_pinned' USING ERRCODE='55000'; END IF;
 SELECT string_agg(format('hydra_projection_%s.%I',bank,name),',') INTO relations FROM projection_relation;
 EXECUTE 'TRUNCATE TABLE '||relations;
 SELECT max(generation)+1 INTO next_generation FROM projection_generation;
 INSERT INTO projection_generation(generation,slot,state,recovery_operation_id,owner_instance,lease_token,lease_until)
  VALUES(next_generation,bank,'building',operation_id,worker,1,clock_timestamp()+interval '30 seconds');
 INSERT INTO projection_fork(generation,source_generation) VALUES(next_generation,active);
 UPDATE projection_state SET capture_generation=next_generation,changed_at=clock_timestamp() WHERE singleton;
 RETURN next_generation;
END $$;

ALTER TABLE hydra.snapshot_import_state
 ADD COLUMN received_records bigint NOT NULL DEFAULT 0 CHECK(received_records>=0),
 ADD COLUMN received_metadata_bytes bigint NOT NULL DEFAULT 0 CHECK(received_metadata_bytes>=0);
UPDATE hydra.snapshot_import_state s SET received_records=t.n,received_metadata_bytes=t.bytes FROM
 (SELECT snapshot_id,count(*)::bigint AS n,sum(octet_length(header)+octet_length(payload))::bigint AS bytes
  FROM hydra.snapshot_staging_record GROUP BY snapshot_id) t WHERE s.id=t.snapshot_id;
