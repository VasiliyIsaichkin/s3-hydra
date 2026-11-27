-- Limit attention reads before joining the accumulated operation history.
CREATE INDEX overview_recovery_attention ON hydra.recovery_operation
 (((phase NOT IN ('blocked','failed'))::integer),updated_at DESC,id)
 WHERE phase IN ('blocked','failed') OR (phase NOT IN ('complete','blocked','failed') AND safe_error IS NOT NULL);

DO $$
DECLARE bank text;
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  EXECUTE format('CREATE INDEX overview_source_backpressure ON %I.source_backpressure(updated_at DESC,source_id)
    WHERE strikes>0',bank);
  EXECUTE format('CREATE INDEX overview_source_cleanup ON %I.probe_run(source_id)
    WHERE cleanup_status<>''clean''',bank);
  EXECUTE format('CREATE INDEX overview_source_operation ON %I.source_operation(((state=''running'')::integer),updated_at DESC,id)
    WHERE state IN (''blocked'',''failed'',''partial'') OR (state=''running'' AND last_error_code IS NOT NULL)',bank);
  EXECUTE format('CREATE INDEX overview_credential_apply ON %I.credential_apply(updated_at DESC,id)
    WHERE state IN (''blocked'',''failed'',''partial'')',bank);
 END LOOP;
END $$;
