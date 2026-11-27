CREATE TABLE hydra.s3_recovery_preview (
 id uuid PRIMARY KEY REFERENCES hydra.recovery_operation,
 generation bigint NOT NULL CHECK(generation>0),
 state text NOT NULL CHECK(state IN ('scanning','verifying','choosing','ready','conflicts','applying','applied','stale')),
 revision uuid NOT NULL DEFAULT gen_random_uuid(), safe_error text,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE UNIQUE INDEX one_inert_preview ON hydra.s3_recovery_preview((true)) WHERE state NOT IN ('applied','stale');
CREATE TABLE hydra.s3_recovery_bucket (
 preview_id uuid REFERENCES hydra.s3_recovery_preview NOT NULL, bucket_id uuid NOT NULL,
 policy text NOT NULL CHECK(policy IN ('source_priority','native_last_modified','manual')),
 source_order uuid[] NOT NULL, import_history boolean NOT NULL,
 config_hash bytea NOT NULL CHECK(octet_length(config_hash)=32),
 choice_cursor bytea, choices_complete boolean NOT NULL DEFAULT false,
 PRIMARY KEY(preview_id,bucket_id)
);
CREATE TABLE hydra.s3_recovery_source (
 preview_id uuid REFERENCES hydra.s3_recovery_preview NOT NULL, bucket_id uuid NOT NULL,source_id uuid NOT NULL,
 config_generation bigint NOT NULL, credential_generation bigint NOT NULL,
 native_mode text, phase text NOT NULL DEFAULT 'mode' CHECK(phase IN ('mode','objects','versions','mpu','complete')),
 cursor text, version_cursor text, key_cursor bytea, pages bigint NOT NULL DEFAULT 0,
 PRIMARY KEY(preview_id,source_id)
);
CREATE TABLE hydra.s3_recovery_candidate (
 id uuid PRIMARY KEY,preview_id uuid REFERENCES hydra.s3_recovery_preview NOT NULL,bucket_id uuid NOT NULL,source_id uuid NOT NULL,
 key_bytes bytea NOT NULL CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024),
 native_version text NOT NULL DEFAULT '',delete_marker boolean NOT NULL,native_latest boolean NOT NULL,
 native_etag text,native_mtime_us bigint,bytes_count bigint NOT NULL CHECK(bytes_count>=0),
 state text NOT NULL DEFAULT 'listed' CHECK(state IN ('listed','verified','ignored','stale','applied')),
 payload_sha256 bytea CHECK(octet_length(payload_sha256)=32),logical_etag text,properties jsonb,
 revision_id uuid NOT NULL DEFAULT gen_random_uuid(),logical_version_id uuid NOT NULL DEFAULT gen_random_uuid(),
 UNIQUE(preview_id,source_id,key_bytes,native_version)
);
CREATE INDEX s3_recovery_candidate_work ON hydra.s3_recovery_candidate(preview_id,state,id);
CREATE INDEX s3_recovery_candidate_key ON hydra.s3_recovery_candidate(preview_id,bucket_id,key_bytes,source_id);
CREATE TABLE hydra.s3_recovery_unknown_mpu (
 preview_id uuid REFERENCES hydra.s3_recovery_preview NOT NULL,source_id uuid NOT NULL,key_bytes bytea NOT NULL,native_upload_id text NOT NULL,
 PRIMARY KEY(preview_id,source_id,key_bytes,native_upload_id)
);
CREATE TABLE hydra.s3_recovery_choice (
 preview_id uuid REFERENCES hydra.s3_recovery_preview NOT NULL,bucket_id uuid NOT NULL,key_bytes bytea NOT NULL,
 candidate_id uuid REFERENCES hydra.s3_recovery_candidate,loss_required boolean NOT NULL DEFAULT false,
 PRIMARY KEY(preview_id,bucket_id,key_bytes)
);
CREATE TABLE hydra.s3_recovery_rate (
 source_id uuid PRIMARY KEY,list_after timestamptz NOT NULL DEFAULT clock_timestamp(),head_after timestamptz NOT NULL DEFAULT clock_timestamp()
);
