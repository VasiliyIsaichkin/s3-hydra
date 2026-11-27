-- A staging grant never turns into permission to mutate the active projection.
CREATE OR REPLACE FUNCTION hydra.hydra_bind_projection(wanted bigint,permit uuid,worker uuid,fence bigint) RETURNS smallint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=hydra,pg_catalog AS $$
DECLARE active bigint; chosen bigint; bank smallint; allowed boolean;
BEGIN
 PERFORM pg_advisory_xact_lock_shared(3829910790);
 SELECT active_generation INTO active FROM projection_state WHERE singleton;
 chosen=COALESCE(wanted,active);
 SELECT slot,CASE WHEN wanted IS NULL THEN generation=active AND state='active'
  ELSE state IN ('building','verified') AND permit IS NOT NULL AND permit=recovery_operation_id
   AND worker IS NOT NULL AND worker=owner_instance AND fence=lease_token
   AND lease_until>clock_timestamp() END INTO bank,allowed
  FROM projection_generation WHERE generation=chosen;
 IF bank IS NULL OR allowed IS DISTINCT FROM true THEN
  RAISE EXCEPTION 'projection_not_authorized' USING ERRCODE='42501';
 END IF;
 PERFORM pg_advisory_lock_shared(3829910800::bigint+bank);
 PERFORM set_config('hydra.projection_generation',chosen::text,false);
 PERFORM set_config('hydra.projection_permit',COALESCE(permit::text,''),false);
 PERFORM set_config('hydra.projection_owner',COALESCE(worker::text,''),false);
 PERFORM set_config('hydra.projection_fence',COALESCE(fence::text,''),false);
 PERFORM set_config('search_path',format('hydra_projection_%s,hydra,pg_catalog',bank),false);
 RETURN bank;
END $$;
CREATE OR REPLACE FUNCTION hydra.projection_write_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE bound bigint; active bigint; bank smallint; life text; permit uuid;
 worker uuid; fence bigint; until_time timestamptz;
BEGIN
 bound=NULLIF(current_setting('hydra.projection_generation',true),'')::bigint;
 IF bound IS NULL THEN RAISE EXCEPTION 'projection_generation_required' USING ERRCODE='40001'; END IF;
 PERFORM pg_advisory_xact_lock_shared(3829910790);
 SELECT g.slot,g.state,g.recovery_operation_id,g.owner_instance,g.lease_token,g.lease_until
  INTO bank,life,permit,worker,fence,until_time FROM hydra.projection_generation g WHERE g.generation=bound;
 IF TG_TABLE_SCHEMA<>format('hydra_projection_%s',bank) THEN
  RAISE EXCEPTION 'projection_bank_mismatch' USING ERRCODE='40001';
 END IF;
 IF life IN ('building','verified') THEN
  SELECT g.recovery_operation_id,g.owner_instance,g.lease_token,g.lease_until
   INTO permit,worker,fence,until_time FROM hydra.projection_generation g WHERE g.generation=bound FOR SHARE;
  IF permit IS NULL OR permit::text IS DISTINCT FROM current_setting('hydra.projection_permit',true)
   OR worker::text IS DISTINCT FROM current_setting('hydra.projection_owner',true)
   OR fence::text IS DISTINCT FROM current_setting('hydra.projection_fence',true)
   OR until_time IS NULL OR until_time<=clock_timestamp() THEN
   RAISE EXCEPTION 'projection_owner_changed' USING ERRCODE='40001';
  END IF;
 ELSE
  SELECT active_generation INTO active FROM hydra.projection_state WHERE singleton;
  IF bound<>active OR life<>'active' OR NULLIF(current_setting('hydra.projection_permit',true),'') IS NOT NULL THEN
   RAISE EXCEPTION 'projection_generation_changed' USING ERRCODE='40001';
  END IF;
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
