-- Independent site-local journal. Projection restoration and peer compaction do not copy this history.
CREATE TABLE hydra.ui_feed_state (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 epoch uuid NOT NULL DEFAULT gen_random_uuid(),
 projection bigint NOT NULL,
 recovery_epoch bigint NOT NULL,
 recovery_declared_at timestamptz NOT NULL,
 head bigint NOT NULL DEFAULT 0 CHECK(head>=0),
 floor bigint NOT NULL DEFAULT 0 CHECK(floor>=0 AND floor<=head),
 sampled_at timestamptz NOT NULL DEFAULT '-infinity',
 last_status jsonb,
 published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO hydra.ui_feed_state(projection,recovery_epoch,recovery_declared_at)
 SELECT p.active_generation,r.epoch,r.declared_at FROM hydra.projection_state p CROSS JOIN hydra.database_recovery r;

CREATE TABLE hydra.ui_feed_dirty (
 generation bigint NOT NULL,
 transaction_id bigint NOT NULL,
 resource text NOT NULL CHECK(resource IN ('status','settings','bucket','source','site','operation','capability','principal','key','credential','user','audit')),
 item_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
 PRIMARY KEY(generation,transaction_id,resource,item_id)
);
CREATE TABLE hydra.ui_feed_event (
 sequence bigint PRIMARY KEY CHECK(sequence>0),
 published_at timestamptz NOT NULL,
 kind text NOT NULL CHECK(kind IN ('status','invalidation','progress')),
 resource text NOT NULL,
 item_id uuid,
 revision text,
 data jsonb NOT NULL CHECK(octet_length(data::text)<=1024)
);
CREATE INDEX ui_feed_by_age ON hydra.ui_feed_event(published_at,sequence);

CREATE FUNCTION hydra.ui_feed_mark(p_resource text,p_item uuid DEFAULT NULL) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO hydra.ui_feed_dirty(generation,transaction_id,resource,item_id)
 SELECT active_generation,txid_current(),p_resource,COALESCE(p_item,'00000000-0000-0000-0000-000000000000')
 FROM hydra.projection_state WHERE singleton ON CONFLICT DO NOTHING;
 IF FOUND THEN PERFORM pg_notify('hydra_ui_dirty',''); END IF;
END $$;

CREATE FUNCTION hydra.ui_feed_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE item uuid;
BEGIN
 IF TG_TABLE_SCHEMA<>'hydra' AND TG_TABLE_SCHEMA IS DISTINCT FROM
   (SELECT format('hydra_projection_%s',g.slot) FROM hydra.projection_state s
    JOIN hydra.projection_generation g ON g.generation=s.active_generation WHERE s.singleton)
 THEN RETURN NULL; END IF;
 IF TG_OP='UPDATE' AND to_jsonb(OLD) IS NOT DISTINCT FROM to_jsonb(NEW) THEN RETURN NULL; END IF;
 IF TG_ARGV[0]='operation' AND TG_OP<>'DELETE' AND TG_TABLE_NAME<>'credential_apply' THEN
   IF TG_OP='UPDATE' AND
     COALESCE(to_jsonb(OLD)->>'public_revision',to_jsonb(OLD)->>'revision')
         IS NOT DISTINCT FROM COALESCE(to_jsonb(NEW)->>'public_revision',to_jsonb(NEW)->>'revision')
   THEN RETURN NULL; END IF;
   item=NEW.id;
 END IF;
 IF TG_TABLE_NAME='credential_apply' AND TG_ARGV[0]='operation' AND TG_OP='UPDATE' AND
   to_jsonb(NEW)->>'state' IS NOT DISTINCT FROM to_jsonb(OLD)->>'state'
 THEN RETURN NULL; END IF;
 PERFORM hydra.ui_feed_mark(TG_ARGV[0],item);
 IF TG_NARGS>1 THEN PERFORM hydra.ui_feed_mark(TG_ARGV[1]); END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER management_feed_site AFTER INSERT OR UPDATE OR DELETE ON hydra.site
 FOR EACH ROW EXECUTE FUNCTION hydra.ui_feed_capture('site','status');
CREATE TRIGGER management_feed_recovery AFTER INSERT OR UPDATE OR DELETE ON hydra.recovery_operation
 FOR EACH ROW EXECUTE FUNCTION hydra.ui_feed_capture('operation','status');
CREATE TRIGGER management_feed_terminal AFTER UPDATE OF completed_at ON hydra.management_command_outcome
 FOR EACH ROW WHEN (NEW.completed_at IS DISTINCT FROM OLD.completed_at) EXECUTE FUNCTION hydra.ui_feed_capture('audit');
DO $$
DECLARE bank text; mapping text[];
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  FOREACH mapping SLICE 1 IN ARRAY ARRAY[
   ARRAY['auth_settings','settings',''],ARRAY['virtual_bucket','bucket','capability'],
   ARRAY['bucket_source','bucket','capability'],ARRAY['source_connection','source','capability'],
   ARRAY['capability_evidence','capability','source'],ARRAY['required_capability','capability',''],
   ARRAY['source_operation','operation',''],ARRAY['credential_apply','operation','credential'],
   ARRAY['ui_user','user',''],ARRAY['s3_principal','principal',''],ARRAY['key_material','key',''],
   ARRAY['backend_credential','credential',''],ARRAY['audit_event','audit',''],
   ARRAY['site_metadata','site',''],ARRAY['source_backpressure','source','']
  ] LOOP
   IF to_regclass(format('%I.%I',bank,mapping[1])) IS NULL THEN CONTINUE; END IF;
   EXECUTE format('CREATE TRIGGER management_feed_capture AFTER INSERT OR UPDATE OR DELETE ON %I.%I FOR EACH ROW EXECUTE FUNCTION hydra.ui_feed_capture(%L%s)',
     bank,mapping[1],mapping[2],CASE WHEN mapping[3]='' THEN '' ELSE format(',%L',mapping[3]) END);
  END LOOP;
 END LOOP;
END $$;
GRANT SELECT,UPDATE ON hydra.ui_feed_state TO hydra_runtime;
GRANT SELECT,INSERT,DELETE ON hydra.ui_feed_dirty TO hydra_runtime;
GRANT SELECT,INSERT,DELETE ON hydra.ui_feed_event TO hydra_runtime;
