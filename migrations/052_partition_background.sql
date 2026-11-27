ALTER TABLE repair_job DROP CONSTRAINT repair_job_work_origin_check;
ALTER TABLE repair_job ADD CONSTRAINT repair_job_work_origin_check
 CHECK(work_origin IN ('incoming','external_accepted','authoritative_restore','peer_resolution'));
CREATE FUNCTION hydra_background_allowed(target uuid) RETURNS boolean
LANGUAGE sql STABLE AS $$
 SELECT NOT EXISTS(SELECT 1 FROM peer_local_state WHERE enabled)
 OR EXISTS(
 SELECT 1 FROM peer_local_state l JOIN bucket_policy b ON b.bucket_id=target
 WHERE l.enabled AND l.site_id=l.primary_site_id AND
 (b.partition_background='local_primary' OR NOT EXISTS(
 SELECT 1 FROM peer_state p CROSS JOIN publication_state s
 WHERE p.mode<>'connected' OR p.last_seen IS NULL
 OR p.last_seen<clock_timestamp()-interval '15 seconds'
 OR p.applied_seq<p.received_seq OR p.remote_applied_seq<s.last_sequence
 )))
$$;
CREATE INDEX peer_inflight_key ON peer_inflight(bucket_id,key_bytes,expires_at);
