ALTER TABLE bucket_policy ADD COLUMN effective_versioning text NOT NULL DEFAULT 'unknown'
 CHECK (effective_versioning IN ('unknown','never_enabled','enabled','suspended'));

-- Mutable visibility is separate from immutable object revisions.
CREATE TABLE object_version (
 revision_id uuid PRIMARY KEY REFERENCES object_revision,
 bucket_id uuid NOT NULL REFERENCES virtual_bucket,
 key_bytes bytea NOT NULL,
 wire_version_id text NOT NULL CHECK (wire_version_id='null' OR wire_version_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
 removed_at timestamptz,
 FOREIGN KEY(revision_id,bucket_id,key_bytes) REFERENCES object_revision(id,bucket_id,key_bytes)
);
CREATE UNIQUE INDEX visible_object_version ON object_version(bucket_id,key_bytes,wire_version_id) WHERE removed_at IS NULL;
CREATE INDEX version_revision_lookup ON object_version(bucket_id,key_bytes,revision_id) WHERE removed_at IS NULL;

INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id)
 SELECT r.id,r.bucket_id,r.key_bytes,r.logical_version_id::text FROM object_revision r
 WHERE r.kind='put' AND r.policy_context->>'versioningMode'='on';
INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id)
 SELECT r.id,r.bucket_id,r.key_bytes,'null' FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id
 WHERE h.state='live' AND r.kind='put' AND COALESCE(r.policy_context->>'versioningMode','off')<>'on';
