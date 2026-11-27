CREATE TABLE bucket_policy_barrier (
 id uuid PRIMARY KEY, bucket_id uuid REFERENCES virtual_bucket NOT NULL,
 coordinator uuid REFERENCES site NOT NULL, policy_revision uuid NOT NULL,
 source_hash bytea NOT NULL CHECK(octet_length(source_hash)=32),
 roster_hash bytea NOT NULL CHECK(octet_length(roster_hash)=32),
 desired_hash bytea NOT NULL CHECK(octet_length(desired_hash)=32),
 state text NOT NULL CHECK(state IN ('preparing','applying','released','aborted')),
 reason text, created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE bucket_barrier_slot (
 bucket_id uuid PRIMARY KEY REFERENCES virtual_bucket,
 barrier_id uuid UNIQUE NOT NULL REFERENCES bucket_policy_barrier
);
CREATE TABLE bucket_barrier_ready (
 barrier_id uuid REFERENCES bucket_policy_barrier NOT NULL, site_id uuid REFERENCES site NOT NULL,
 state text CHECK(state IN ('ready','busy')) NOT NULL, reason text,
 PRIMARY KEY(barrier_id,site_id)
);
ALTER TABLE native_policy_attempt ADD COLUMN barrier_id uuid REFERENCES bucket_policy_barrier;
CREATE INDEX policy_barrier_active ON bucket_policy_barrier(bucket_id,policy_revision)
 WHERE state IN ('preparing','applying');
