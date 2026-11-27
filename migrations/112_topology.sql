-- Operator-visible aliases are configuration, portable across the two banks.
-- Runtime identities, their endpoint and certificate trust remain in the roster.
CREATE TABLE hydra_projection_1.site_metadata (
 id uuid PRIMARY KEY, name text NOT NULL CHECK(char_length(name) BETWEEN 1 AND 200),
 public_revision uuid NOT NULL DEFAULT gen_random_uuid(), deleted boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX site_metadata_name ON hydra_projection_1.site_metadata(name) WHERE NOT deleted;
CREATE TABLE hydra_projection_2.site_metadata (LIKE hydra_projection_1.site_metadata INCLUDING ALL);
INSERT INTO hydra.projection_relation(name,key_columns,local_only) VALUES('site_metadata',ARRAY['id'],false);

DO $$
DECLARE bank text;
BEGIN
 FOREACH bank IN ARRAY ARRAY['hydra_projection_1','hydra_projection_2'] LOOP
  EXECUTE format('GRANT SELECT,INSERT,UPDATE,DELETE ON %I.site_metadata TO hydra_runtime',bank);
  EXECUTE format('CREATE TRIGGER "000_projection_write" BEFORE INSERT OR UPDATE OR DELETE ON %I.site_metadata FOR EACH ROW EXECUTE FUNCTION hydra.projection_write_guard()',bank);
  EXECUTE format('CREATE TRIGGER "zzz_projection_capture" AFTER INSERT OR UPDATE OR DELETE ON %I.site_metadata FOR EACH ROW EXECUTE FUNCTION hydra.projection_capture_change()',bank);
  EXECUTE format('CREATE INDEX unresolved_topology_operation ON %I.operation(bucket_id,id) WHERE state IN (''prepared'',''indeterminate'',''metadata_committed'',''replicating'')',bank);
  EXECUTE format('CREATE INDEX unresolved_topology_attempt ON %I.mutation_attempt(operation_id,source_id) WHERE request_phase NOT IN (''completed'',''aborted'',''rejected'')',bank);
  EXECUTE format('CREATE INDEX unresolved_topology_repair ON %I.repair_job(revision_id) WHERE state<>''complete''',bank);
  EXECUTE format('CREATE INDEX unresolved_topology_upload ON %I.multipart_upload(bucket_id) WHERE state NOT IN (''aborted'',''completed'') OR cleanup_state<>''clean''',bank);
  EXECUTE format('CREATE INDEX unresolved_topology_source_operation ON %I.source_operation(bucket_id,source_id) WHERE state IN (''pending'',''running'')',bank);
  EXECUTE format('CREATE INDEX unresolved_topology_resolution ON %I.head_resolution(bucket_id) WHERE NOT settled AND NOT superseded',bank);
  EXECUTE format('CREATE INDEX confirmed_topology_source_copy ON %I.replica_state(source_id,revision_id) WHERE state=''verified''',bank);
 END LOOP;
END $$;

-- Caller owns the bucket row FOR UPDATE. Check durable dispatch/debt, including
-- expired attempts. An elapsed worker lease says nothing about the S3 outcome.
CREATE FUNCTION hydra.topology_retirement_blocker(p_bucket uuid,p_source uuid) RETURNS text
LANGUAGE plpgsql STABLE AS $$
BEGIN
 IF p_source IS NOT NULL AND EXISTS(
  SELECT 1 FROM bucket_source WHERE bucket_id=p_bucket AND source_id=p_source AND desired_enabled AND read_priority=0
 ) THEN RETURN 'primary'; END IF;
 IF EXISTS(SELECT 1 FROM bucket_barrier_slot WHERE bucket_id=p_bucket)
 OR EXISTS(SELECT 1 FROM peer_inflight WHERE bucket_id=p_bucket AND expires_at>statement_timestamp())
 OR EXISTS(SELECT 1 FROM peer_pending_conflict WHERE bucket_id=p_bucket)
 OR EXISTS(SELECT 1 FROM head_resolution WHERE bucket_id=p_bucket AND NOT settled AND NOT superseded)
 OR EXISTS(SELECT 1 FROM operation WHERE bucket_id=p_bucket AND state IN ('prepared','indeterminate','metadata_committed','replicating'))
 OR EXISTS(
  SELECT 1 FROM mutation_attempt a JOIN operation o ON o.id=a.operation_id
  WHERE o.bucket_id=p_bucket AND a.request_phase NOT IN ('completed','aborted','rejected')
 )
 OR EXISTS(
  SELECT 1 FROM hydra.native_response_receipt x JOIN operation o ON o.id=x.operation_id
  WHERE o.bucket_id=p_bucket AND x.restored_generation IS NULL
 )
 OR EXISTS(
  SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id
  WHERE r.bucket_id=p_bucket AND j.state<>'complete'
 )
 OR EXISTS(
  SELECT 1 FROM multipart_upload u WHERE u.bucket_id=p_bucket AND (u.state NOT IN ('aborted','completed') OR u.cleanup_state<>'clean')
 )
 OR EXISTS(
  SELECT 1 FROM native_policy_attempt a WHERE a.bucket_id=p_bucket AND (p_source IS NULL OR a.source_id=p_source) AND a.state IN ('dispatched','unknown')
 )
 OR EXISTS(
  SELECT 1 FROM hydra.recovery_binding_scan s JOIN hydra.recovery_operation o ON o.id=s.operation_id
  WHERE s.bucket_id=p_bucket AND (p_source IS NULL OR s.source_id=p_source) AND s.state<>'complete'
  AND o.phase NOT IN ('failed','complete') AND s.generation=current_setting('hydra.projection_generation')::bigint
 )
 OR EXISTS(
  SELECT 1 FROM inventory_job j JOIN bucket_source b ON b.id=j.binding_id
  WHERE b.bucket_id=p_bucket AND b.desired_enabled AND (p_source IS NULL OR b.source_id=p_source) AND j.state<>'complete'
 )
 OR EXISTS(
  SELECT 1 FROM source_operation a WHERE a.bucket_id=p_bucket AND (p_source IS NULL OR a.source_id IS NULL OR a.source_id=p_source)
  AND a.state IN ('pending','running')
 ) THEN RETURN 'pending'; END IF;

 IF p_source IS NOT NULL AND EXISTS(
  SELECT 1 FROM replica_state own
  JOIN object_revision r ON r.id=own.revision_id AND r.bucket_id=p_bucket
  WHERE own.source_id=p_source AND own.state='verified' AND r.kind IN ('put','delete')
  AND (
   EXISTS(SELECT 1 FROM object_head h WHERE h.bucket_id=r.bucket_id AND h.key_bytes=r.key_bytes
      AND h.head_revision_id=r.id AND h.state IN ('live','conflict','payload_lost'))
   OR EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=r.id AND v.removed_at IS NULL)
  )
  AND NOT EXISTS(
   SELECT 1 FROM replica_state p
   JOIN bucket_source b ON b.bucket_id=p_bucket AND b.source_id=p.source_id
   JOIN source_connection s ON s.id=p.source_id
   JOIN backend_credential c ON c.profile_id=s.credential_id
   JOIN key_material k ON k.id=c.key_material_id
   WHERE p.revision_id=r.id AND p.source_id<>p_source AND p.state='verified'
   AND b.desired_enabled AND b.applied_state='active' AND NOT b.configuration_blocked AND NOT b.compatibility_blocked
   AND NOT s.deleted AND NOT c.deleted AND NOT k.deleted AND k.revoked_at IS NULL
   AND (k.expires_at IS NULL OR k.expires_at>statement_timestamp())
   AND s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation
   AND (
    (r.kind='put' AND p.native_etag IS NOT NULL AND p.verified_size=r.bytes_count AND p.verified_hash=r.sha256)
    OR (r.kind='delete' AND p.native_version_id IS NOT NULL AND p.delete_outcome='marker')
   )
  )
 ) THEN RETURN 'last_copy'; END IF;
 RETURN NULL;
END $$;

-- After semantic replay, local deltas can add obligations absent from the
-- donor's snapshot. Run under the switch fence, in the candidate bank, before
-- committing the new generation. Only new retirements are checked here.
CREATE FUNCTION hydra.topology_candidate_safe() RETURNS boolean
LANGUAGE plpgsql STABLE AS $$
DECLARE old_bank smallint; blocked boolean;
BEGIN
 SELECT g.slot INTO old_bank FROM hydra.projection_state s JOIN hydra.projection_generation g ON g.generation=s.active_generation;
 IF old_bank NOT IN (1,2) OR old_bank IS NULL THEN RETURN false; END IF;
 EXECUTE format(
  'SELECT EXISTS(SELECT 1 FROM virtual_bucket n JOIN hydra_projection_%s.virtual_bucket o USING(id)
   WHERE n.deleted AND n.state=''deleted'' AND NOT o.deleted AND hydra.topology_retirement_blocker(n.id,NULL) IS NOT NULL)
   OR EXISTS(SELECT 1 FROM bucket_source n JOIN hydra_projection_%s.bucket_source o USING(id) JOIN virtual_bucket b ON b.id=n.bucket_id
   WHERE NOT b.deleted AND n.applied_state=''disabled'' AND NOT n.desired_enabled AND o.desired_enabled
   AND hydra.topology_retirement_blocker(n.bucket_id,n.source_id) IS NOT NULL)',old_bank,old_bank
 ) INTO blocked;
 RETURN NOT blocked;
END $$;

GRANT EXECUTE ON FUNCTION hydra.topology_retirement_blocker(uuid,uuid),hydra.topology_candidate_safe() TO hydra_runtime;
