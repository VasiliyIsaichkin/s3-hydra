-- 066 binds the migration session to bank 1. Repair installations where the
-- unqualified 067 CREATE statements consequently landed in that bank.
DO $$
DECLARE bank text;
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  IF to_regprocedure(format('%I.hydra_bind_projection(bigint,uuid,uuid,bigint)',bank)) IS NOT NULL THEN
   IF to_regprocedure('hydra.hydra_bind_projection(bigint,uuid,uuid,bigint)') IS NOT NULL THEN
    RAISE EXCEPTION 'ambiguous_projection_binding_function';
   END IF;
   EXECUTE format('ALTER FUNCTION %I.hydra_bind_projection(bigint,uuid,uuid,bigint) SET SCHEMA hydra',bank);
  END IF;
  IF to_regprocedure(format('%I.projection_write_guard()',bank)) IS NOT NULL THEN
   EXECUTE format('DROP FUNCTION %I.projection_write_guard()',bank);
  END IF;
 END LOOP;
END $$;
CREATE OR REPLACE FUNCTION hydra.projection_write_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE bound bigint; active bigint; bank smallint; life text; permit uuid;
 worker uuid; fence bigint; until_time timestamptz;
BEGIN
 bound=NULLIF(current_setting('hydra.projection_generation',true),'')::bigint;
 IF bound IS NULL THEN RAISE EXCEPTION 'projection_generation_required' USING ERRCODE='40001'; END IF;
 SELECT g.slot,g.state,g.recovery_operation_id,g.owner_instance,g.lease_token,g.lease_until
  INTO bank,life,permit,worker,fence,until_time
  FROM hydra.projection_generation g WHERE g.generation=bound FOR SHARE;
 IF TG_TABLE_SCHEMA<>format('hydra_projection_%s',bank) THEN
  RAISE EXCEPTION 'projection_bank_mismatch' USING ERRCODE='40001';
 END IF;
 IF life IN ('building','verified') THEN
  IF permit IS NULL OR permit::text IS DISTINCT FROM current_setting('hydra.projection_permit',true)
   OR worker::text IS DISTINCT FROM current_setting('hydra.projection_owner',true)
   OR fence::text IS DISTINCT FROM current_setting('hydra.projection_fence',true)
   OR until_time IS NULL OR until_time<=clock_timestamp() THEN
   RAISE EXCEPTION 'projection_owner_changed' USING ERRCODE='40001';
  END IF;
 ELSE
  PERFORM pg_advisory_xact_lock_shared(3829910790);
  SELECT active_generation INTO active FROM hydra.projection_state WHERE singleton FOR SHARE;
  IF bound<>active OR life<>'active' THEN
   RAISE EXCEPTION 'projection_generation_changed' USING ERRCODE='40001';
  END IF;
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
GRANT EXECUTE ON FUNCTION hydra.hydra_bind_projection(bigint,uuid,uuid,bigint) TO hydra_runtime;
