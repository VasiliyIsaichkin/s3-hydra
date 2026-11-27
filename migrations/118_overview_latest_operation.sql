-- A repeatable diagnostic or apply is superseded by the next operation on the source.
DO $$
DECLARE bank text;
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  EXECUTE format('CREATE INDEX overview_source_latest_operation ON %I.source_operation(source_id,created_at DESC,id DESC)
    WHERE kind IN (''source_create'',''source_update'',''source_diagnostics'')',bank);
 END LOOP;
END $$;
