-- Global ownership of a full walk; object/observer state stays in the selected bank.
CREATE TABLE hydra.recovery_binding_scan (
 operation_id uuid NOT NULL REFERENCES hydra.recovery_operation,
 binding_id uuid NOT NULL, bucket_id uuid NOT NULL, source_id uuid NOT NULL,
 generation bigint NOT NULL CHECK(generation>0), config_generation bigint NOT NULL,
 credential_generation bigint NOT NULL, mode_epoch bigint NOT NULL,
 child_operation uuid NOT NULL UNIQUE, state text NOT NULL DEFAULT 'pending'
 CHECK(state IN ('pending','running','complete')),
 native_mode text CHECK(native_mode IN ('never_enabled','enabled','suspended')),
 next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(), safe_error text,
 PRIMARY KEY(operation_id,binding_id)
);
CREATE FUNCTION hydra.hydra_observation_allowed(bucket uuid,binding uuid) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
BEGIN
 RETURN hydra_background_allowed(bucket) OR EXISTS(
 SELECT 1 FROM hydra.recovery_binding_scan r
 JOIN hydra.recovery_operation p ON p.id=r.operation_id
 JOIN observation_checkpoint c ON c.binding_id=r.binding_id AND c.requested_operation=r.child_operation
 JOIN bucket_source b ON b.id=r.binding_id
 JOIN source_connection s ON s.id=r.source_id
 JOIN backend_credential k ON k.profile_id=s.credential_id
 WHERE r.bucket_id=bucket AND r.binding_id=binding AND r.state='running'
 AND r.generation=current_setting('hydra.projection_generation')::bigint
 AND p.phase='reconcile' AND p.kind IN ('rejoin_journal','rejoin_snapshot')
 AND p.lease_until>clock_timestamp() AND b.mode_epoch=r.mode_epoch
 AND s.config_generation=r.config_generation AND k.generation=r.credential_generation
 AND b.desired_enabled AND b.applied_state='active' AND NOT s.deleted AND NOT k.deleted);
END
$$;
GRANT EXECUTE ON FUNCTION hydra.hydra_observation_allowed(uuid,uuid) TO hydra_runtime;
