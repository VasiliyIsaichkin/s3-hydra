-- A running child keeps its own lease between short coordinator claims.
-- Decision, generation and phase still revoke its authority immediately.
CREATE OR REPLACE FUNCTION hydra.hydra_observation_allowed(bucket uuid,binding uuid) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
BEGIN
 RETURN hydra_background_allowed(bucket) OR EXISTS(
 SELECT 1 FROM hydra.recovery_binding_scan r
 JOIN hydra.recovery_operation p ON p.id=r.operation_id
 JOIN hydra.recovery_decision_scope d ON d.operation_id=p.id
 JOIN peer_state ps ON ps.remote_site_id=d.remote_site AND ps.gate_revision=d.gate_revision
 JOIN observation_checkpoint c ON c.binding_id=r.binding_id AND c.requested_operation=r.child_operation
 JOIN bucket_source b ON b.id=r.binding_id
 JOIN source_connection s ON s.id=r.source_id
 JOIN backend_credential k ON k.profile_id=s.credential_id
 WHERE r.bucket_id=bucket AND r.binding_id=binding AND r.state='running'
 AND r.generation=current_setting('hydra.projection_generation')::bigint
 AND (d.remote_epoch IS NULL OR d.remote_epoch=ps.remote_epoch)
 AND p.phase='reconcile' AND p.kind IN ('rejoin_journal','rejoin_snapshot')
 AND b.mode_epoch=r.mode_epoch
 AND s.config_generation=r.config_generation AND k.generation=r.credential_generation
 AND b.desired_enabled AND b.applied_state='active' AND NOT s.deleted AND NOT k.deleted);
END
$$;
