-- Logical deletion and a temporarily hidden mutable null slot are different facts.
ALTER TABLE object_version ADD COLUMN logical_removed_at timestamptz,
 ADD COLUMN selection_hidden boolean NOT NULL DEFAULT false;
UPDATE object_version SET logical_removed_at=removed_at WHERE removed_at IS NOT NULL;
CREATE FUNCTION version_removal_fact() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT NEW.selection_hidden AND NEW.removed_at IS NOT NULL THEN
  NEW.logical_removed_at=COALESCE(NEW.logical_removed_at,NEW.removed_at);
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER version_removal_fact BEFORE INSERT OR UPDATE ON object_version
 FOR EACH ROW EXECUTE FUNCTION version_removal_fact();
