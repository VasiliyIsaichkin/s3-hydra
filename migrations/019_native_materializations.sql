CREATE TABLE native_version_alias (
 id uuid PRIMARY KEY,
 revision_id uuid NOT NULL REFERENCES object_revision,
 source_id uuid NOT NULL REFERENCES source_connection,
 native_version_id text NOT NULL,
 native_etag text,
 state text NOT NULL DEFAULT 'verified' CHECK(state IN ('verified','stale','deleted')),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX native_alias_revision ON native_version_alias(revision_id,source_id,state);
-- Full opaque IDs are compared under the per-Key guard; no hash-only identity
-- and no unbounded native text in a btree key.
INSERT INTO native_version_alias(id,revision_id,source_id,native_version_id,native_etag)
 SELECT gen_random_uuid(),revision_id,source_id,native_version_id,native_etag FROM replica_state
 WHERE state='verified' AND native_version_id IS NOT NULL;

ALTER TABLE repair_job DROP CONSTRAINT repair_job_kind_check;
ALTER TABLE repair_job ADD CONSTRAINT repair_job_kind_check CHECK(kind IN ('repair','verify','delete','delete_version','select_current'));
