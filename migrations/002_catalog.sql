CREATE TABLE virtual_bucket (
 id uuid PRIMARY KEY, client_name text NOT NULL UNIQUE, desired_revision bigint CHECK(desired_revision >= 0) NOT NULL DEFAULT 0,
 applied_revision bigint CHECK(applied_revision >= 0) NOT NULL DEFAULT 0, capability_generation bigint CHECK(capability_generation >= 0) NOT NULL DEFAULT 0,
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','active','blocked','deleted')),
 schema_version integer NOT NULL DEFAULT 1, clock action_clock, origin_site uuid REFERENCES site,
 deleted boolean NOT NULL DEFAULT false
);
CREATE TABLE bucket_policy (
 bucket_id uuid PRIMARY KEY REFERENCES virtual_bucket, conflict_mode text NOT NULL CHECK(conflict_mode IN ('primary_site','time_order')),
 versioning_mode text NOT NULL CHECK(versioning_mode IN ('off','on')), import_existing_versions boolean NOT NULL DEFAULT false,
 native_settings jsonb NOT NULL DEFAULT '{"schemaVersion":1}', clock action_clock
);
CREATE TABLE source_connection (
 id uuid PRIMARY KEY, endpoint text NOT NULL CHECK(endpoint LIKE 'https://%'), normalized_endpoint text NOT NULL,
 bucket_name text NOT NULL, region text NOT NULL, addressing_style text NOT NULL CHECK(addressing_style IN ('path','virtual_host')),
 credential_id uuid, config_generation bigint CHECK(config_generation >= 0) NOT NULL DEFAULT 0, schema_version integer NOT NULL DEFAULT 1,
 clock action_clock, origin_site uuid REFERENCES site, desired_revision bigint CHECK(desired_revision >= 0) NOT NULL DEFAULT 0, deleted boolean NOT NULL DEFAULT false,
 UNIQUE(normalized_endpoint,bucket_name)
);
CREATE TABLE bucket_source (
 id uuid PRIMARY KEY, bucket_id uuid NOT NULL REFERENCES virtual_bucket, source_id uuid NOT NULL REFERENCES source_connection,
 observe_external boolean NOT NULL DEFAULT true, read_priority integer NOT NULL DEFAULT 0,
 desired_enabled boolean NOT NULL DEFAULT true, applied_state text NOT NULL DEFAULT 'pending'
 CHECK(applied_state IN ('pending','active','blocked','disabled')), admitted_capability_revision bigint CHECK(admitted_capability_revision >= 0),
 UNIQUE(bucket_id,source_id)
);
CREATE UNIQUE INDEX exclusive_active_source ON bucket_source(source_id) WHERE applied_state='active';
CREATE TABLE capability_evidence (
 source_id uuid NOT NULL REFERENCES source_connection, config_generation bigint CHECK(config_generation >= 0) NOT NULL, credential_generation bigint CHECK(credential_generation >= 0) NOT NULL,
 operation text NOT NULL, feature text NOT NULL, state text NOT NULL CHECK(state IN ('supported','unsupported','forbidden','unknown')),
 limits jsonb NOT NULL DEFAULT '{"schemaVersion":1}', evidence_level text NOT NULL, verified_at timestamptz NOT NULL,
 probe_version text NOT NULL, reason text NOT NULL,
 PRIMARY KEY(source_id,config_generation,credential_generation,feature,operation,evidence_level)
);
CREATE TABLE required_capability (
 bucket_id uuid NOT NULL REFERENCES virtual_bucket, feature text NOT NULL, operation text NOT NULL,
 required_evidence text[] NOT NULL, reason text NOT NULL CHECK(reason IN ('policy','data','first_use','history')),
 first_seen_revision bigint CHECK(first_seen_revision >= 0) NOT NULL, clock action_clock, PRIMARY KEY(bucket_id,feature,operation,reason)
);
CREATE TABLE object_revision (
 id uuid PRIMARY KEY, bucket_id uuid NOT NULL REFERENCES virtual_bucket, key_bytes bytea CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024) NOT NULL, key_hash bytea CHECK(octet_length(key_hash) = 32) NOT NULL,
 parent_revision_ids uuid[] NOT NULL DEFAULT '{}', logical_version_id uuid NOT NULL,
 kind text NOT NULL CHECK(kind IN ('put','delete','delete_version','metadata')), bytes_count bigint CHECK(bytes_count >= 0),
 sha256 bytea CHECK(octet_length(sha256)=32), logical_etag text, logical_last_modified timestamptz, metadata jsonb NOT NULL DEFAULT '{"schemaVersion":1}',
 origin_site uuid NOT NULL REFERENCES site, clock action_clock, policy_context jsonb NOT NULL DEFAULT '{"schemaVersion":1}',
 logical_order bigint CHECK(logical_order >= 0) NOT NULL DEFAULT 0, schema_version integer NOT NULL DEFAULT 1, UNIQUE(id,bucket_id,key_bytes), UNIQUE(id,logical_version_id)
);
CREATE INDEX revision_key_order ON object_revision(bucket_id,key_bytes,logical_order,id);
CREATE TABLE object_head (
 bucket_id uuid NOT NULL REFERENCES virtual_bucket, key_bytes bytea CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024) NOT NULL, key_hash bytea CHECK(octet_length(key_hash) = 32) NOT NULL,
 head_revision_id uuid, causal_frontier uuid[] NOT NULL DEFAULT '{}', selection_revision_id uuid, clock action_clock,
 catalog_generation bigint CHECK(catalog_generation >= 0) NOT NULL DEFAULT 0, state text NOT NULL CHECK(state IN ('live','deleted','conflict','payload_lost')),
 PRIMARY KEY(bucket_id,key_bytes), FOREIGN KEY(head_revision_id,bucket_id,key_bytes) REFERENCES object_revision(id,bucket_id,key_bytes)
);
CREATE INDEX head_hash ON object_head(bucket_id,key_hash);
CREATE TABLE replica_state (
 revision_id uuid NOT NULL REFERENCES object_revision, source_id uuid NOT NULL REFERENCES source_connection,
 logical_version_id uuid NOT NULL, native_version_id text, native_etag text, native_mtime timestamptz,
 verified_size bigint CHECK(verified_size >= 0), verified_hash bytea CHECK(octet_length(verified_hash) = 32), generation bigint CHECK(generation >= 0) NOT NULL DEFAULT 0,
 state text NOT NULL CHECK(state IN ('verified','missing','stale','indeterminate')), last_verified timestamptz,
 PRIMARY KEY(revision_id,source_id), FOREIGN KEY(revision_id,logical_version_id) REFERENCES object_revision(id,logical_version_id)
);
CREATE INDEX replica_unresolved ON replica_state(source_id,state) WHERE state!='verified';
CREATE TABLE delete_record (
 delete_revision uuid PRIMARY KEY REFERENCES object_revision, bucket_id uuid NOT NULL REFERENCES virtual_bucket,
 key_bytes bytea CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024) NOT NULL, targeted_logical_version uuid, causal_frontier uuid[] NOT NULL,
 required_sources uuid[] NOT NULL, required_sites uuid[] NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(delete_revision,bucket_id,key_bytes) REFERENCES object_revision(id,bucket_id,key_bytes)
);
CREATE TABLE head_resolution (
 resolution_id uuid PRIMARY KEY, covered_heads uuid[] NOT NULL, selected_payload_revision uuid REFERENCES object_revision,
 selection_revision uuid NOT NULL REFERENCES object_revision, clock action_clock, policy_context jsonb NOT NULL,
 receipt_frontiers jsonb NOT NULL, settled boolean NOT NULL DEFAULT false
);
CREATE TABLE observation_checkpoint (
 source_id uuid PRIMARY KEY REFERENCES source_connection, config_generation bigint CHECK(config_generation >= 0) NOT NULL, scan_id uuid NOT NULL,
 cursor text, completed_scan_id uuid, baseline jsonb NOT NULL, last_success timestamptz
);
CREATE TABLE observed_object (
 source_id uuid NOT NULL REFERENCES source_connection, key_bytes bytea CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024) NOT NULL, native_version_id text,
 observation_generation bigint CHECK(observation_generation >= 0) NOT NULL, verified_digest bytea CHECK(octet_length(verified_digest) = 32), observed_from timestamptz NOT NULL,
 observed_until timestamptz NOT NULL, mapped_revision uuid REFERENCES object_revision,
 origin_time_kind text NOT NULL CHECK(origin_time_kind IN ('native','observed')),
 UNIQUE NULLS NOT DISTINCT(source_id,key_bytes,native_version_id,observation_generation)
);
CREATE TABLE probe_run (
 id uuid PRIMARY KEY, source_id uuid NOT NULL REFERENCES source_connection, generation bigint CHECK(generation >= 0) NOT NULL,
 state text NOT NULL, temporary_keys bytea[] NOT NULL, upload_ids text[] NOT NULL, version_ids text[] NOT NULL,
 cleanup_status text NOT NULL, retry_at timestamptz
);
