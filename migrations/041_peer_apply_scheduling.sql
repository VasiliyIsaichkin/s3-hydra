-- Received work has priority; unresolved dependencies rotate by a bounded retry
-- deadline instead of pinning the first 100 sequence positions forever.
CREATE INDEX peer_apply_ready ON inbox_event(sender_site,(state='received') DESC,lease_until,sequence)
 WHERE state IN ('received','pending_dependency','pending_feature');
CREATE INDEX peer_apply_retry ON inbox_event(lease_until)
 WHERE state IN ('pending_dependency','pending_feature') AND lease_until IS NOT NULL;
