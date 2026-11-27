-- Replacement retires an identity, never fabricates its raw delivery ACK.
CREATE FUNCTION hydra.delivery_applied_through(origin uuid,journal_epoch uuid)
RETURNS TABLE(remote_site_id uuid,applied_through bigint)
-- The checked-out client pins its projection bank in search_path.
-- Deferred planning resolves peer_state in that bank, without SECURITY DEFINER.
LANGUAGE plpgsql STABLE AS $$ BEGIN RETURN QUERY
 SELECT p.remote_site_id,GREATEST(p.remote_applied_seq,
  COALESCE((SELECT max(GREATEST(m.barrier,a.segment_applied_through))
   FROM snapshot_checkpoint_ack a JOIN snapshot_grant g ON g.id=a.grant_id
   JOIN snapshot_manifest m ON m.id=g.snapshot_id
   WHERE g.recipient_site=p.remote_site_id AND g.source_site=origin AND m.epoch=journal_epoch
    AND a.completed AND a.s3_reconciled AND a.recipient_epoch IS NOT NULL
    AND (p.remote_epoch IS NULL OR p.remote_epoch=a.recipient_epoch)
    AND a.manifest_hash=g.manifest_hash AND NOT g.revoked),0),
  COALESCE((SELECT LEAST(r.covered_through,GREATEST(m.barrier,a.segment_applied_through))
   FROM site_replacement r JOIN site old ON old.id=r.retired_site AND old.deleted
   JOIN snapshot_grant g ON g.id=r.checkpoint_grant AND g.recipient_site=r.replacement_site AND g.source_site=r.donor_site
   JOIN snapshot_manifest m ON m.id=g.snapshot_id AND m.epoch=r.donor_epoch
   JOIN snapshot_checkpoint_ack a ON a.grant_id=g.id
   WHERE r.retired_site=p.remote_site_id AND r.donor_site=origin AND r.donor_epoch=journal_epoch
    AND r.verified_at IS NOT NULL AND r.covered_through>=r.required_through
    AND a.completed AND a.s3_reconciled AND a.recipient_epoch IS NOT NULL
    AND a.manifest_hash=g.manifest_hash AND NOT g.revoked),0))
 FROM peer_state p;
END
$$;
GRANT EXECUTE ON FUNCTION hydra.delivery_applied_through(uuid,uuid) TO hydra_runtime;
