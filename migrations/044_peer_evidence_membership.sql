-- A readiness fact describes an exact generation-bound evidence set. Retain its
-- clock/membership so late facts cannot resurrect superseded configuration flags.
ALTER TABLE peer_source_readiness
 ADD COLUMN evidence_members jsonb NOT NULL DEFAULT '{}',
 ADD COLUMN event_clock action_clock;
