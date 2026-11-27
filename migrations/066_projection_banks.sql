-- Preallocate both banks under the migration owner. Runtime performs no DDL.
CREATE SCHEMA hydra_projection_1 AUTHORIZATION hydra_migration;
CREATE SCHEMA hydra_projection_2 AUTHORIZATION hydra_migration;
REVOKE ALL ON SCHEMA hydra_projection_1,hydra_projection_2 FROM PUBLIC;
GRANT USAGE ON SCHEMA hydra_projection_1,hydra_projection_2 TO hydra_runtime;
CREATE TABLE projection_relation (
 name text PRIMARY KEY,
 key_columns text[] NOT NULL CHECK(cardinality(key_columns)>0),
 local_only boolean NOT NULL
);
DO $$
DECLARE t record; c record; definition text;
BEGIN
 FOR t IN SELECT r.oid,r.relname FROM pg_class r JOIN pg_namespace n ON n.oid=r.relnamespace
  WHERE n.nspname='hydra' AND r.relkind='r' AND r.relname NOT IN
  ('schema_migration','installation','site','instance_runtime','database_recovery',
   'snapshot_manifest','projection_state','projection_generation','projection_delta',
   'projection_relation','native_response_receipt') ORDER BY r.oid
 LOOP
  INSERT INTO projection_relation(name,key_columns,local_only)
   SELECT t.relname,array_agg(a.attname::text ORDER BY k.position),t.relname=ANY(ARRAY[
    'operation','object_lease','mutation_attempt','repair_job','outbox_event',
    'published_event','publication_state','inbox_event','peer_dependency','peer_state',
    'peer_local_state','captured_local_event','peer_inflight','ui_session','audit_event',
    'management_idempotency','failed_login','source_backpressure','site_foreground_pressure'])
   FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,position)
   JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum
   WHERE i.indexrelid=(SELECT x.indexrelid FROM pg_index x
    WHERE x.indrelid=t.oid AND x.indisunique AND x.indpred IS NULL AND x.indexprs IS NULL
     AND (x.indnullsnotdistinct OR NOT EXISTS(
      SELECT 1 FROM unnest(x.indkey) colnum JOIN pg_attribute a2
       ON a2.attrelid=x.indrelid AND a2.attnum=colnum WHERE NOT a2.attnotnull))
    ORDER BY x.indisprimary DESC,x.indexrelid LIMIT 1);
  EXECUTE format('ALTER TABLE hydra.%I SET SCHEMA hydra_projection_1',t.relname);
  EXECUTE format('CREATE TABLE hydra_projection_2.%I (LIKE hydra_projection_1.%I INCLUDING ALL)',t.relname,t.relname);
 END LOOP;
 FOR c IN SELECT r.relname,fk.conname,pg_get_constraintdef(fk.oid,true) AS definition
  FROM pg_constraint fk JOIN pg_class r ON r.oid=fk.conrelid JOIN pg_namespace n ON n.oid=r.relnamespace
  WHERE n.nspname='hydra_projection_1' AND fk.contype='f'
 LOOP
  definition=replace(c.definition,'hydra_projection_1.','hydra_projection_2.');
  IF position('NOT DEFERRABLE' IN definition)>0 THEN definition=replace(definition,'NOT DEFERRABLE',''); END IF;
  IF position('DEFERRABLE' IN definition)=0 THEN definition=definition||' DEFERRABLE INITIALLY DEFERRED'; END IF;
  EXECUTE format('ALTER TABLE hydra_projection_2.%I ADD CONSTRAINT %I %s',c.relname,c.conname,definition);
 END LOOP;
 FOR c IN SELECT pg_get_triggerdef(g.oid,true) AS definition
  FROM pg_trigger g JOIN pg_class r ON r.oid=g.tgrelid JOIN pg_namespace n ON n.oid=r.relnamespace
  WHERE n.nspname='hydra_projection_1' AND NOT g.tgisinternal
 LOOP
  definition=replace(c.definition,' ON hydra_projection_1.',' ON hydra_projection_2.');
  EXECUTE definition;
 END LOOP;
END $$;

-- The shared session lock pins a bank until the checked-out client is returned.
-- It never blocks ordinary writers; only recycling that retired bank needs it.
CREATE FUNCTION hydra_bind_projection(wanted bigint,permit uuid) RETURNS smallint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=hydra,pg_catalog AS $$
DECLARE active bigint; chosen bigint; bank smallint; operation_id uuid; life text;
BEGIN
 SELECT active_generation INTO active FROM projection_state WHERE singleton FOR SHARE;
 chosen=COALESCE(wanted,active);
 SELECT slot,state,recovery_operation_id INTO bank,life,operation_id
  FROM projection_generation WHERE generation=chosen;
 IF bank IS NULL OR (chosen<>active AND
   (life NOT IN ('building','verified') OR permit IS NULL OR permit IS DISTINCT FROM operation_id))
 THEN RAISE EXCEPTION 'projection_not_authorized' USING ERRCODE='42501'; END IF;
 PERFORM pg_advisory_lock_shared(3829910800::bigint+bank);
 PERFORM set_config('hydra.projection_generation',chosen::text,false);
 PERFORM set_config('hydra.projection_permit',COALESCE(permit::text,''),false);
 PERFORM set_config('search_path',format('hydra_projection_%s,hydra,pg_catalog',bank),false);
 RETURN bank;
END $$;

CREATE FUNCTION projection_write_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE bound bigint; active bigint; bank smallint; life text; permit uuid;
BEGIN
 bound=NULLIF(current_setting('hydra.projection_generation',true),'')::bigint;
 IF bound IS NULL THEN RAISE EXCEPTION 'projection_generation_required' USING ERRCODE='40001'; END IF;
 SELECT g.slot,g.state,g.recovery_operation_id INTO bank,life,permit
  FROM hydra.projection_generation g WHERE g.generation=bound;
 IF TG_TABLE_SCHEMA<>format('hydra_projection_%s',bank) THEN
  RAISE EXCEPTION 'projection_bank_mismatch' USING ERRCODE='40001';
 END IF;
 IF life IN ('building','verified') THEN
  IF permit IS NULL OR permit::text IS DISTINCT FROM current_setting('hydra.projection_permit',true) THEN
   RAISE EXCEPTION 'projection_staging_denied' USING ERRCODE='42501';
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

CREATE FUNCTION projection_capture_change() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE target bigint; old_key jsonb; new_row jsonb; old_row jsonb;
BEGIN
 SELECT s.capture_generation INTO target FROM hydra.projection_state s
  JOIN hydra.projection_generation g ON g.generation=s.capture_generation
  WHERE s.singleton AND g.state='building'
   AND TG_TABLE_SCHEMA=format('hydra_projection_%s',(SELECT slot FROM hydra.projection_generation WHERE generation=s.active_generation));
 IF target IS NULL THEN RETURN NULL; END IF;
 IF TG_OP<>'INSERT' THEN
  old_row=to_jsonb(OLD);
  SELECT jsonb_object_agg(k,old_row->k) INTO old_key
   FROM hydra.projection_relation r CROSS JOIN LATERAL unnest(r.key_columns) k
   WHERE r.name=TG_TABLE_NAME;
 END IF;
 IF TG_OP<>'DELETE' THEN new_row=to_jsonb(NEW); END IF;
 INSERT INTO hydra.projection_delta(target_generation,relation_name,operation,old_key,row_value)
  VALUES(target,TG_TABLE_NAME,TG_OP,old_key,new_row);
 RETURN NULL;
END $$;
DO $$
DECLARE t record; bank int;
BEGIN
 FOR t IN SELECT name FROM projection_relation LOOP
  FOR bank IN 1..2 LOOP
   EXECUTE format('CREATE TRIGGER "000_projection_write" BEFORE INSERT OR UPDATE OR DELETE ON hydra_projection_%s.%I FOR EACH ROW EXECUTE FUNCTION hydra.projection_write_guard()',bank,t.name);
   EXECUTE format('CREATE TRIGGER projection_capture AFTER INSERT OR UPDATE OR DELETE ON hydra_projection_%s.%I FOR EACH ROW EXECUTE FUNCTION hydra.projection_capture_change()',bank,t.name);
  END LOOP;
 END LOOP;
END $$;
GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA hydra_projection_1,hydra_projection_2 TO hydra_runtime;
GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA hydra_projection_1,hydra_projection_2 TO hydra_runtime;
GRANT EXECUTE ON FUNCTION hydra_bind_projection(bigint,uuid) TO hydra_runtime;
SELECT hydra_bind_projection(NULL,NULL);
