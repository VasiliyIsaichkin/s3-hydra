-- One local projection transition at a time, even when the donor differs.
CREATE UNIQUE INDEX recovery_single_rejoin ON hydra.recovery_operation(local_site)
 WHERE kind IN ('rejoin_journal','rejoin_snapshot') AND phase NOT IN ('complete','failed');
CREATE INDEX recovery_decision_order ON hydra.recovery_operation(local_site,decision_generation DESC);
ALTER TABLE hydra_projection_1.peer_state ADD COLUMN gate_revision bigint NOT NULL DEFAULT 0 CHECK(gate_revision>=0);
ALTER TABLE hydra_projection_2.peer_state ADD COLUMN gate_revision bigint NOT NULL DEFAULT 0 CHECK(gate_revision>=0);
CREATE FUNCTION hydra.peer_gate_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.mode='manual_rejoin_required' AND (OLD.mode<>NEW.mode OR OLD.gate_reason IS DISTINCT FROM NEW.gate_reason) THEN
  NEW.gate_revision=GREATEST(OLD.gate_revision+1,NEW.gate_revision);
 ELSE NEW.gate_revision=GREATEST(OLD.gate_revision,NEW.gate_revision); END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER peer_gate_revision BEFORE UPDATE OF mode,gate_reason,gate_revision ON hydra_projection_1.peer_state FOR EACH ROW EXECUTE FUNCTION hydra.peer_gate_revision();
CREATE TRIGGER peer_gate_revision BEFORE UPDATE OF mode,gate_reason,gate_revision ON hydra_projection_2.peer_state FOR EACH ROW EXECUTE FUNCTION hydra.peer_gate_revision();
CREATE TABLE hydra.recovery_decision_scope (
 operation_id uuid PRIMARY KEY REFERENCES hydra.recovery_operation,
 remote_site uuid NOT NULL,remote_epoch uuid,gate_revision bigint NOT NULL CHECK(gate_revision>=0)
);
CREATE TRIGGER immutable_recovery_scope BEFORE UPDATE ON hydra.recovery_decision_scope FOR EACH ROW EXECUTE FUNCTION hydra.reject_record_update();
