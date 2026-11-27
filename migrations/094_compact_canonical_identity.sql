-- Old compact facts cannot reconstruct bytes that were already removed.
-- A NULL canonical hash stays conservative on a late duplicate; no invented backfill.
ALTER TABLE hydra.compact_event_identity ADD COLUMN canonical_hash bytea
 CHECK(canonical_hash IS NULL OR octet_length(canonical_hash)=32);
CREATE UNIQUE INDEX compact_global_event_id ON hydra.compact_event_identity(event_id);
CREATE INDEX journal_grant_replay_pin ON hydra.journal_recovery_grant(source_site,source_epoch,after_sequence)
 WHERE NOT completed AND NOT revoked;
