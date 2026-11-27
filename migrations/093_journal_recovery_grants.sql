ALTER TABLE hydra.recovery_operation DROP CONSTRAINT recovery_operation_kind_check;
ALTER TABLE hydra.recovery_operation ADD CHECK(kind IN ('snapshot_export','journal_export','rejoin_journal','rejoin_snapshot','bootstrap','replacement','s3_preview','s3_apply','compaction'));
CREATE TABLE hydra.journal_recovery_grant (
 id uuid PRIMARY KEY,operation_id uuid NOT NULL UNIQUE REFERENCES hydra.recovery_operation,
 installation_id uuid NOT NULL,source_site uuid NOT NULL,recipient_site uuid NOT NULL,
 decision_generation bigint NOT NULL CHECK(decision_generation>0),
 source_epoch uuid NOT NULL,recipient_epoch uuid NOT NULL,
 after_sequence bigint NOT NULL CHECK(after_sequence>=0),
 published_through bigint NOT NULL CHECK(published_through>=after_sequence),
 retained_floor bigint NOT NULL CHECK(retained_floor>=1 AND retained_floor-1<=published_through),
 recipient_received bigint NOT NULL CHECK(recipient_received>=0),
 recipient_applied bigint NOT NULL CHECK(recipient_applied>=0 AND recipient_applied<=recipient_received),
 expires_at timestamptz NOT NULL,revoked boolean NOT NULL DEFAULT false,
 checkpoint_durable boolean NOT NULL DEFAULT false,completed boolean NOT NULL DEFAULT false,
 recipient_generation bigint CHECK(recipient_generation>0)
);
CREATE FUNCTION hydra.protect_journal_recovery_grant() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.id,NEW.operation_id,NEW.installation_id,NEW.source_site,NEW.recipient_site,NEW.decision_generation,
 NEW.source_epoch,NEW.recipient_epoch,NEW.after_sequence,NEW.published_through,NEW.retained_floor,NEW.recipient_received,NEW.recipient_applied)
 IS DISTINCT FROM (OLD.id,OLD.operation_id,OLD.installation_id,OLD.source_site,OLD.recipient_site,OLD.decision_generation,
 OLD.source_epoch,OLD.recipient_epoch,OLD.after_sequence,OLD.published_through,OLD.retained_floor,OLD.recipient_received,OLD.recipient_applied)
 THEN RAISE EXCEPTION 'immutable_journal_recovery_grant'; END IF;RETURN NEW;
END $$;
CREATE TRIGGER immutable_journal_recovery_grant BEFORE UPDATE ON hydra.journal_recovery_grant FOR EACH ROW EXECUTE FUNCTION hydra.protect_journal_recovery_grant();
