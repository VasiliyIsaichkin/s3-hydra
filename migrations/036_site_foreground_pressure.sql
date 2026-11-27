-- Expiring local-site workload hints, never an object journal or WAN grant.
CREATE TABLE site_foreground_pressure (
 site_id uuid NOT NULL REFERENCES site(id),
 instance_id uuid NOT NULL,
 until_at timestamptz NOT NULL,
 PRIMARY KEY(site_id,instance_id)
);
CREATE INDEX site_foreground_pressure_deadline ON site_foreground_pressure(site_id,until_at DESC);
GRANT SELECT,INSERT,UPDATE ON site_foreground_pressure TO hydra_runtime;
CREATE FUNCTION notify_foreground_pressure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pg_notify('hydra_foreground_pressure',NEW.site_id::text);
 RETURN NEW;
END;
$$;
CREATE TRIGGER site_foreground_pressure_wake AFTER INSERT OR UPDATE ON site_foreground_pressure
 FOR EACH ROW EXECUTE FUNCTION notify_foreground_pressure();
