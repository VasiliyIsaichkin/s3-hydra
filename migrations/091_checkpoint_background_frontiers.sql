-- Semantic coverage closes replay debt without inventing raw ACKs.
CREATE OR REPLACE FUNCTION hydra.hydra_background_allowed(target uuid) RETURNS boolean
LANGUAGE plpgsql STABLE AS $$
BEGIN
 RETURN NOT EXISTS(SELECT 1 FROM peer_local_state WHERE enabled)
 OR EXISTS(
 SELECT 1 FROM peer_local_state l JOIN bucket_policy b ON b.bucket_id=target
 WHERE l.enabled AND l.site_id=l.primary_site_id AND
 (b.partition_background='local_primary' OR NOT EXISTS(
 SELECT 1 FROM peer_state p CROSS JOIN publication_state s
 LEFT JOIN hydra.peer_transport_segment t ON t.producer_site=p.remote_site_id
 AND t.epoch=p.remote_epoch AND t.generation=current_setting('hydra.projection_generation')::bigint
 WHERE p.mode<>'connected' OR p.last_seen IS NULL
 OR p.last_seen<clock_timestamp()-interval '15 seconds'
 OR GREATEST(p.applied_seq,COALESCE(t.applied_through,0))<GREATEST(p.received_seq,COALESCE(t.received_through,0))
 OR GREATEST(p.remote_applied_seq,COALESCE((
 SELECT max(a.segment_applied_through) FROM hydra.snapshot_checkpoint_ack a
 JOIN hydra.snapshot_grant g ON g.id=a.grant_id JOIN hydra.snapshot_manifest m ON m.id=g.snapshot_id
 WHERE g.recipient_site=p.remote_site_id AND g.source_site=l.site_id AND m.epoch=s.epoch
 AND a.completed AND a.s3_reconciled),0))<s.last_sequence
 ))) ;
END
$$;
