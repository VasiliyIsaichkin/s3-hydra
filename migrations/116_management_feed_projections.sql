-- P14: correlate progress from all published operation stores.
CREATE OR REPLACE FUNCTION hydra.ui_feed_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE item uuid;
BEGIN
 IF TG_TABLE_SCHEMA<>'hydra' AND TG_TABLE_SCHEMA IS DISTINCT FROM
   (SELECT format('hydra_projection_%s',g.slot) FROM hydra.projection_state s
    JOIN hydra.projection_generation g ON g.generation=s.active_generation WHERE s.singleton)
 THEN RETURN NULL; END IF;
 IF TG_OP='UPDATE' AND to_jsonb(OLD) IS NOT DISTINCT FROM to_jsonb(NEW) THEN RETURN NULL; END IF;
 IF TG_ARGV[0]='operation' AND TG_OP<>'DELETE' THEN
   IF TG_OP='UPDATE' AND
     COALESCE(to_jsonb(OLD)->>'public_revision',to_jsonb(OLD)->>'revision')
         IS NOT DISTINCT FROM COALESCE(to_jsonb(NEW)->>'public_revision',to_jsonb(NEW)->>'revision')
   THEN RETURN NULL; END IF;
   item=NEW.id;
 END IF;
 PERFORM hydra.ui_feed_mark(TG_ARGV[0],item);
 IF TG_NARGS>1 THEN PERFORM hydra.ui_feed_mark(TG_ARGV[1]); END IF;
 RETURN NULL;
END $$;

DO $$
DECLARE bank text;
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  EXECUTE format('CREATE TRIGGER management_feed_primary AFTER INSERT OR UPDATE OR DELETE ON %I.primary_assignment
    FOR EACH ROW EXECUTE FUNCTION hydra.ui_feed_capture(''site'',''status'')', bank);
 END LOOP;
END $$;
