ALTER TABLE bucket_policy ADD COLUMN native_audit_interval_seconds bigint NOT NULL DEFAULT 86400
 CHECK(native_audit_interval_seconds BETWEEN 1 AND 31536000);
CREATE TABLE native_policy_attempt (
 id uuid PRIMARY KEY, bucket_id uuid NOT NULL REFERENCES virtual_bucket, source_id uuid NOT NULL REFERENCES source_connection,
 desired_revision uuid NOT NULL, field text NOT NULL, desired_value jsonb NOT NULL,
 config_generation bigint NOT NULL, credential_generation bigint NOT NULL,
 state text NOT NULL CHECK(state IN ('dispatched','succeeded','rejected','unknown')),
 outcome jsonb, started_at timestamptz NOT NULL DEFAULT clock_timestamp(), finished_at timestamptz
);
CREATE INDEX native_policy_unresolved ON native_policy_attempt(bucket_id,source_id,desired_revision,field)
 WHERE state IN ('dispatched','unknown');
