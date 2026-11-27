-- Local fork replay only. Donor facts are merged separately by the P12 projectors.
CREATE FUNCTION hydra.hydra_apply_projection_delta(wanted bigint,permit uuid,worker uuid,fence bigint,row_limit integer) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE g hydra.projection_generation; f hydra.projection_fork; batch xid8;
 d hydra.projection_delta; rel hydra.projection_relation; columns text; values_sql text;
 updates text; keys text; changed bigint=0; previous_generation text;
BEGIN
 IF row_limit NOT BETWEEN 1 AND 4096 THEN RAISE EXCEPTION 'overlay_limit' USING ERRCODE='22023'; END IF;
 PERFORM pg_advisory_xact_lock_shared(3829910790);
 SELECT * INTO g FROM hydra.projection_generation WHERE generation=wanted FOR SHARE;
 IF g.state<>'building' OR g.recovery_operation_id IS DISTINCT FROM permit OR g.owner_instance IS DISTINCT FROM worker
  OR g.lease_token IS DISTINCT FROM fence OR g.lease_until<=clock_timestamp()
  OR current_setting('hydra.projection_generation',true) IS DISTINCT FROM wanted::text THEN
  RAISE EXCEPTION 'projection_owner_changed' USING ERRCODE='40001';
 END IF;
 SELECT * INTO f FROM hydra.projection_fork WHERE generation=wanted FOR UPDATE;
 IF f.local_snapshot IS NULL OR f.phase NOT IN ('copied','overlay','ready') THEN
  RAISE EXCEPTION 'projection_clone_incomplete' USING ERRCODE='55000';
 END IF;
 SELECT transaction_id INTO batch FROM hydra.projection_delta
  WHERE target_generation=wanted AND NOT applied GROUP BY transaction_id ORDER BY min(id) LIMIT 1;
 IF batch IS NULL THEN RETURN 0; END IF;
 IF (SELECT count(*) FROM hydra.projection_delta WHERE target_generation=wanted AND transaction_id=batch AND NOT applied)>row_limit THEN
  RAISE EXCEPTION 'overlay_transaction_too_large' USING ERRCODE='55000';
 END IF;
 FOR d IN SELECT * FROM hydra.projection_delta WHERE target_generation=wanted AND transaction_id=batch AND NOT applied ORDER BY id FOR UPDATE LOOP
  IF NOT pg_visible_in_snapshot(d.transaction_id,f.local_snapshot) THEN
   SELECT * INTO STRICT rel FROM hydra.projection_relation WHERE name=d.relation_name;
   IF d.operation='DELETE' THEN
    EXECUTE format('DELETE FROM hydra_projection_%s.%I t WHERE to_jsonb(t) @> $1',g.slot,rel.name) USING d.old_key;
   ELSE
    SELECT string_agg(format('%I',a.attname),',' ORDER BY a.attnum),
     string_agg(format('r.%I',a.attname),',' ORDER BY a.attnum),
     string_agg(format('%I=EXCLUDED.%I',a.attname,a.attname),',' ORDER BY a.attnum) FILTER(WHERE a.attname<>ALL(rel.key_columns))
     INTO columns,values_sql,updates FROM pg_attribute a
     WHERE a.attrelid=to_regclass(format('hydra_projection_%s.%I',g.slot,rel.name)) AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated='';
    SELECT string_agg(format('%I',k),',') INTO keys FROM unnest(rel.key_columns) k;
    EXECUTE format('INSERT INTO hydra_projection_%s.%I (%s) OVERRIDING SYSTEM VALUE SELECT %s FROM jsonb_populate_record(NULL::hydra_projection_%s.%I,$1) r ON CONFLICT (%s) %s',
     g.slot,rel.name,columns,values_sql,g.slot,rel.name,keys,CASE WHEN updates IS NULL THEN 'DO NOTHING' ELSE 'DO UPDATE SET '||updates END) USING d.row_value;
   END IF;
  END IF;
  UPDATE hydra.projection_delta SET applied=true WHERE id=d.id;
  changed=changed+1;
 END LOOP;
 UPDATE hydra.projection_fork SET phase='overlay' WHERE generation=wanted;
 RETURN changed;
END $$;
CREATE FUNCTION hydra.hydra_activate_projection(wanted bigint,permit uuid,worker uuid,fence bigint) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE before_generation bigint; remaining bigint;
BEGIN
 PERFORM pg_advisory_xact_lock(3829910790);
 SELECT source_generation INTO before_generation FROM hydra.projection_fork WHERE generation=wanted FOR UPDATE;
 IF before_generation IS DISTINCT FROM (SELECT active_generation FROM hydra.projection_state WHERE singleton) THEN
  RAISE EXCEPTION 'projection_generation_changed' USING ERRCODE='40001';
 END IF;
 SELECT count(*) INTO remaining FROM hydra.projection_delta WHERE target_generation=wanted AND NOT applied;
 IF remaining>4096 THEN RAISE EXCEPTION 'overlay_catchup_required' USING ERRCODE='55000'; END IF;
 LOOP
  EXIT WHEN hydra.hydra_apply_projection_delta(wanted,permit,worker,fence,4096)=0;
 END LOOP;
 UPDATE hydra.projection_generation SET state='retired' WHERE generation=before_generation;
 UPDATE hydra.projection_generation SET state='active' WHERE generation=wanted AND state='building';
 IF NOT FOUND THEN RAISE EXCEPTION 'projection_not_ready' USING ERRCODE='40001'; END IF;
 UPDATE hydra.projection_state SET active_generation=wanted,capture_generation=NULL,changed_at=clock_timestamp() WHERE singleton;
 UPDATE hydra.projection_fork SET phase='complete' WHERE generation=wanted;
END $$;
GRANT EXECUTE ON FUNCTION hydra.hydra_apply_projection_delta(bigint,uuid,uuid,bigint,integer),
 hydra.hydra_activate_projection(bigint,uuid,uuid,bigint) TO hydra_runtime;
