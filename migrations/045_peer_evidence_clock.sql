-- Preserve causally newer evidence while an older readiness barrier catches up.
ALTER TABLE capability_evidence ADD COLUMN peer_event_clock action_clock;
