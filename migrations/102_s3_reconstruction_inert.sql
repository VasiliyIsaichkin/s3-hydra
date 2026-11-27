-- Explicit fresh-installation recovery. Configuration remains writable; native
-- mutation intents and automatic workers stay disabled until verified apply.
CREATE TABLE hydra.s3_reconstruction (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 installation_id uuid NOT NULL, site_id uuid NOT NULL,
 state text NOT NULL CHECK(state IN ('inert','applied')),
 revision uuid NOT NULL DEFAULT gen_random_uuid(),
 armed_at timestamptz NOT NULL DEFAULT clock_timestamp(), applied_at timestamptz
);
CREATE FUNCTION hydra.native_work_enabled() RETURNS boolean LANGUAGE sql STABLE
 SET search_path=pg_catalog AS $$
 SELECT NOT EXISTS(SELECT 1 FROM hydra.s3_reconstruction WHERE state<>'applied')
$$;
CREATE FUNCTION hydra.native_reconstruction_guard() RETURNS trigger LANGUAGE plpgsql
 SET search_path=pg_catalog AS $$
BEGIN
 IF NOT hydra.native_work_enabled() THEN
  RAISE EXCEPTION 'S3_RECONSTRUCTION_INERT' USING ERRCODE='55000';
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
DO $$ DECLARE bank integer; t text; relation regclass; BEGIN
 FOR bank IN 1..2 LOOP
  FOREACH t IN ARRAY ARRAY['mutation_attempt','multipart_source','multipart_part_native','native_policy_attempt','probe_run'] LOOP
   relation:=to_regclass(format('hydra_projection_%s.%I',bank,t));
   IF relation IS NOT NULL THEN
    EXECUTE format('CREATE TRIGGER "001_native_reconstruction_guard" BEFORE INSERT OR UPDATE OR DELETE ON %s FOR EACH ROW EXECUTE FUNCTION hydra.native_reconstruction_guard()',relation);
   END IF;
  END LOOP;
 END LOOP;
END $$;
GRANT EXECUTE ON FUNCTION hydra.native_work_enabled() TO hydra_runtime;
