-- Management pagination is local to the active projection and site.
-- Only collection membership/configuration advances the keyset revision.
CREATE TABLE hydra.management_index_revision (
 name text PRIMARY KEY,
 revision uuid NOT NULL DEFAULT gen_random_uuid()
);
INSERT INTO hydra.management_index_revision(name) VALUES ('sites'),('operations'),('audit');
GRANT SELECT,UPDATE ON hydra.management_index_revision TO hydra_runtime;

CREATE FUNCTION hydra.bump_management_index_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
 IF TG_TABLE_SCHEMA='hydra' OR TG_TABLE_SCHEMA=(
  SELECT format('hydra_projection_%s',g.slot)
  FROM hydra.projection_state p JOIN hydra.projection_generation g ON g.generation=p.active_generation
  WHERE p.singleton
 ) THEN
  UPDATE hydra.management_index_revision SET revision=gen_random_uuid() WHERE name=TG_ARGV[0];
 END IF;
 RETURN NULL;
END
$$;
REVOKE EXECUTE ON FUNCTION hydra.bump_management_index_revision() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION hydra.bump_management_index_revision() TO hydra_runtime;

CREATE TRIGGER management_site_revision AFTER INSERT OR DELETE OR UPDATE OF name,deleted ON hydra.site
 FOR EACH ROW EXECUTE FUNCTION hydra.bump_management_index_revision('sites');
CREATE TRIGGER management_recovery_revision AFTER INSERT OR DELETE ON hydra.recovery_operation
 FOR EACH ROW EXECUTE FUNCTION hydra.bump_management_index_revision('operations');
CREATE TRIGGER management_terminal_audit_revision AFTER UPDATE OF completed_at ON hydra.management_command_outcome
 FOR EACH ROW WHEN(NEW.completed_at IS DISTINCT FROM OLD.completed_at)
 EXECUTE FUNCTION hydra.bump_management_index_revision('audit');

DO $$
DECLARE bank text;
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  EXECUTE format('CREATE TRIGGER management_site_metadata_revision AFTER INSERT OR UPDATE OR DELETE ON %I.site_metadata
   FOR EACH ROW EXECUTE FUNCTION hydra.bump_management_index_revision(''sites'')',bank);
  EXECUTE format('CREATE TRIGGER management_source_operation_revision AFTER INSERT OR DELETE ON %I.source_operation
   FOR EACH ROW EXECUTE FUNCTION hydra.bump_management_index_revision(''operations'')',bank);
  EXECUTE format('CREATE TRIGGER management_credential_apply_revision AFTER INSERT OR DELETE ON %I.credential_apply
   FOR EACH ROW EXECUTE FUNCTION hydra.bump_management_index_revision(''operations'')',bank);
  EXECUTE format('CREATE TRIGGER management_audit_revision AFTER INSERT OR DELETE ON %I.audit_event
   FOR EACH ROW EXECUTE FUNCTION hydra.bump_management_index_revision(''audit'')',bank);
  EXECUTE format('CREATE INDEX management_source_probe ON %I.probe_run(source_id,id)',bank);
  EXECUTE format('CREATE INDEX management_pending_inbox ON %I.inbox_event(sender_site,sequence) WHERE state<>''applied'' AND pending_reason IS NOT NULL',bank);
 END LOOP;
END $$;
