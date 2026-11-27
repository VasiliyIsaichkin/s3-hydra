-- Desired policy is separate from per-source application and readback.
CREATE TABLE native_policy_application (
 bucket_id uuid NOT NULL REFERENCES virtual_bucket, source_id uuid NOT NULL REFERENCES source_connection,
 desired_revision uuid NOT NULL, applied_revision uuid, desired jsonb NOT NULL DEFAULT '{}', actual jsonb,
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','applied','partial','blocked')),
 operation_id uuid REFERENCES source_operation, config_generation bigint NOT NULL, credential_generation bigint NOT NULL,
 lease_owner uuid, lease_token bigint NOT NULL DEFAULT 0, lease_until timestamptz,
 request_phase text NOT NULL DEFAULT 'unused' CHECK(request_phase IN ('unused','dispatched','readback','complete','unknown')),
 last_error text, applied_at timestamptz, next_attempt_at timestamptz NOT NULL DEFAULT now(),
 next_audit_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
 PRIMARY KEY(bucket_id,source_id)
);
CREATE INDEX native_policy_due ON native_policy_application(next_attempt_at,bucket_id,source_id) WHERE state='pending';
CREATE INDEX native_policy_audit_due ON native_policy_application(next_audit_at,bucket_id,source_id);
