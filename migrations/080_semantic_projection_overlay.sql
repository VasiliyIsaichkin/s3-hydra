ALTER TABLE hydra.projection_fork ADD COLUMN semantic_overlay boolean NOT NULL DEFAULT false;
ALTER TABLE hydra.projection_delta ADD COLUMN semantic_ready boolean NOT NULL DEFAULT false;
CREATE TABLE hydra.snapshot_projection_record (
 generation bigint NOT NULL REFERENCES hydra.projection_generation,
 snapshot_id uuid NOT NULL REFERENCES hydra.snapshot_manifest,
 producer_site uuid NOT NULL, event_id uuid NOT NULL, epoch uuid NOT NULL, sequence bigint NOT NULL,
 action_group uuid, group_index integer, group_count integer,
 source_applied boolean NOT NULL, state text NOT NULL DEFAULT 'ready' CHECK(state IN ('ready','pending','applied')),
 attempts integer NOT NULL DEFAULT 0, reason text,
 PRIMARY KEY(generation,snapshot_id,event_id)
);
CREATE INDEX snapshot_projection_work ON hydra.snapshot_projection_record(generation,snapshot_id,state,attempts,event_id);
CREATE FUNCTION hydra.hydra_projection_semantic_relation(name text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT name=ANY(ARRAY['virtual_bucket','bucket_policy','source_connection','bucket_source','capability_evidence','required_capability',
 'ui_user','local_credential','key_material','encrypted_secret','backend_credential','s3_principal','key_grant','bucket_grant','client_key_binding','auth_settings',
 'object_revision','object_head','object_version','replica_state','native_version_alias','delete_record','revision_origin_operation',
 'head_resolution','head_resolution_receipt','head_resolution_proposal','head_resolution_emission',
 'config_register','config_capture_baseline','control_action','control_proposal','management_frontier','primary_assignment','primary_change_history',
 'effective_projection_fact','applied_projection_fact','peer_catalog_barrier','peer_source_readiness','bucket_policy_barrier','bucket_barrier_slot','bucket_barrier_ready']);
$$;
GRANT EXECUTE ON FUNCTION hydra.hydra_projection_semantic_relation(text) TO hydra_runtime;
CREATE OR REPLACE FUNCTION hydra.hydra_apply_projection_delta_rows(wanted bigint,permit uuid,worker uuid,fence bigint,row_limit integer) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE g hydra.projection_generation; f hydra.projection_fork; batch xid8;
 d hydra.projection_delta; rel hydra.projection_relation; columns text; values_sql text;
 updates text; keys text; changed bigint=0;
BEGIN
 IF row_limit NOT BETWEEN 1 AND 4096 THEN RAISE EXCEPTION 'overlay_limit' USING ERRCODE='22023'; END IF;
 PERFORM pg_advisory_xact_lock_shared(3829910790);
 SELECT * INTO g FROM hydra.projection_generation WHERE generation=wanted FOR SHARE;
 IF g.state<>'building' OR g.recovery_operation_id IS DISTINCT FROM permit OR g.owner_instance IS DISTINCT FROM worker
  OR g.lease_token IS DISTINCT FROM fence OR g.lease_until<=clock_timestamp()
  OR current_setting('hydra.projection_generation',true) IS DISTINCT FROM wanted::text THEN
  RAISE EXCEPTION 'projection_owner_changed' USING ERRCODE='40001'; END IF;
 SELECT * INTO f FROM hydra.projection_fork WHERE generation=wanted FOR UPDATE;
 IF f.local_snapshot IS NULL OR f.phase NOT IN ('copied','overlay','ready') THEN
  RAISE EXCEPTION 'projection_clone_incomplete' USING ERRCODE='55000'; END IF;
 SELECT transaction_id INTO batch FROM hydra.projection_delta
  WHERE target_generation=wanted AND NOT applied GROUP BY transaction_id ORDER BY min(id) LIMIT 1;
 IF batch IS NULL THEN RETURN 0; END IF;
 IF (SELECT count(*) FROM hydra.projection_delta WHERE target_generation=wanted AND transaction_id=batch AND NOT applied)>row_limit THEN
  RAISE EXCEPTION 'overlay_transaction_too_large' USING ERRCODE='55000'; END IF;
 IF f.semantic_overlay AND EXISTS(SELECT 1 FROM hydra.projection_delta WHERE target_generation=wanted AND transaction_id=batch AND NOT applied AND NOT semantic_ready) THEN
  RAISE EXCEPTION 'semantic_overlay_required' USING ERRCODE='55000'; END IF;
 FOR d IN SELECT * FROM hydra.projection_delta WHERE target_generation=wanted AND transaction_id=batch AND NOT applied ORDER BY id FOR UPDATE LOOP
  IF NOT pg_visible_in_snapshot(d.transaction_id,f.local_snapshot)
   AND NOT(f.semantic_overlay AND hydra.hydra_projection_semantic_relation(d.relation_name)) THEN
   SELECT * INTO STRICT rel FROM hydra.projection_relation WHERE name=d.relation_name;
   IF d.operation='DELETE' THEN
    EXECUTE format('DELETE FROM hydra_projection_%s.%I t WHERE to_jsonb(t) @> $1',g.slot,rel.name) USING d.old_key;
   ELSE
    SELECT string_agg(format('%I',a.attname),',' ORDER BY a.attnum),string_agg(format('r.%I',a.attname),',' ORDER BY a.attnum),
     string_agg(format('%I=EXCLUDED.%I',a.attname,a.attname),',' ORDER BY a.attnum) FILTER(WHERE a.attname<>ALL(rel.key_columns))
     INTO columns,values_sql,updates FROM pg_attribute a
     WHERE a.attrelid=to_regclass(format('hydra_projection_%s.%I',g.slot,rel.name)) AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated='';
    SELECT string_agg(format('%I',k),',') INTO keys FROM unnest(rel.key_columns) k;
    EXECUTE format('INSERT INTO hydra_projection_%s.%I (%s) OVERRIDING SYSTEM VALUE SELECT %s FROM jsonb_populate_record(NULL::hydra_projection_%s.%I,$1) r ON CONFLICT (%s) %s',
     g.slot,rel.name,columns,values_sql,g.slot,rel.name,keys,CASE WHEN updates IS NULL THEN 'DO NOTHING' ELSE 'DO UPDATE SET '||updates END) USING d.row_value;
   END IF;
  END IF;
  UPDATE hydra.projection_delta SET applied=true WHERE id=d.id;changed=changed+1;
 END LOOP;
 UPDATE hydra.projection_fork SET phase='overlay' WHERE generation=wanted;RETURN changed;
END $$;
