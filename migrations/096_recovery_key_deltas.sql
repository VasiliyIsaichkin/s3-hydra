CREATE SEQUENCE hydra.recovery_key_change_order;
GRANT USAGE,SELECT ON SEQUENCE hydra.recovery_key_change_order TO hydra_runtime;
CREATE TABLE hydra.recovery_key_delta (
 operation_id uuid NOT NULL REFERENCES hydra.recovery_operation,
 bucket_id uuid NOT NULL,key_bytes bytea NOT NULL CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024),
 generation bigint NOT NULL CHECK(generation>0),
 change_order bigint NOT NULL DEFAULT nextval('hydra.recovery_key_change_order'),
 accounted boolean NOT NULL DEFAULT false,accounted_revision uuid,accounted_reason text,
 PRIMARY KEY(operation_id,bucket_id,key_bytes)
);
CREATE INDEX recovery_key_pending ON hydra.recovery_key_delta(operation_id,change_order) WHERE NOT accounted;
CREATE INDEX recovery_scan_bucket ON hydra.recovery_binding_scan(bucket_id,generation,operation_id);

-- Piggyback the existing projection capture. No extra foreground PG round trip.
CREATE OR REPLACE FUNCTION hydra.projection_capture_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE target bigint; active_bank smallint; target_state text;
 old_key jsonb;new_row jsonb;old_row jsonb;body jsonb;
BEGIN
 SELECT s.capture_generation,g.slot,t.state INTO target,active_bank,target_state
 FROM hydra.projection_state s JOIN hydra.projection_generation g ON g.generation=s.active_generation
 LEFT JOIN hydra.projection_generation t ON t.generation=s.capture_generation WHERE s.singleton;
 IF TG_TABLE_SCHEMA<>format('hydra_projection_%s',active_bank) THEN RETURN NULL;END IF;
 IF TG_TABLE_NAME='object_head' THEN
  IF TG_OP='DELETE' THEN body=to_jsonb(OLD);ELSE body=to_jsonb(NEW);END IF;
  INSERT INTO hydra.recovery_key_delta(operation_id,bucket_id,key_bytes,generation)
  SELECT DISTINCT p.id,(body->>'bucket_id')::uuid,decode(substr(body->>'key_bytes',3),'hex'),
   current_setting('hydra.projection_generation')::bigint
  FROM hydra.recovery_operation p JOIN hydra.recovery_binding_scan r ON r.operation_id=p.id
  WHERE p.kind IN ('rejoin_journal','rejoin_snapshot') AND p.phase='reconcile'
   AND NOT(p.progress ? 'dirtyCutoff') AND r.bucket_id=(body->>'bucket_id')::uuid
   AND r.generation=current_setting('hydra.projection_generation')::bigint
  ON CONFLICT(operation_id,bucket_id,key_bytes) DO UPDATE SET
   change_order=nextval('hydra.recovery_key_change_order'),accounted=false,
   accounted_revision=NULL,accounted_reason=NULL,generation=excluded.generation;
 END IF;
 IF target IS NULL OR target_state<>'building' THEN RETURN NULL;END IF;
 IF TG_OP<>'INSERT' THEN
  old_row=to_jsonb(OLD);
  SELECT jsonb_object_agg(k,old_row->k) INTO old_key FROM hydra.projection_relation r
   CROSS JOIN LATERAL unnest(r.key_columns) k WHERE r.name=TG_TABLE_NAME;
 END IF;
 IF TG_OP<>'DELETE' THEN new_row=to_jsonb(NEW);END IF;
 INSERT INTO hydra.projection_delta(target_generation,relation_name,operation,old_key,row_value)
  VALUES(target,TG_TABLE_NAME,TG_OP,old_key,new_row);
 RETURN NULL;
END $$;
