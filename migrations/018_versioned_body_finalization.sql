CREATE TABLE object_body_lease (
 operation_id uuid PRIMARY KEY REFERENCES operation,
 owner_instance uuid NOT NULL,
 token bigint NOT NULL CHECK(token>0),
 state text NOT NULL CHECK(state IN ('uploading','finalized','failed')),
 expires_at timestamptz NOT NULL
);
CREATE INDEX expired_object_body ON object_body_lease(expires_at) WHERE state='uploading';

-- Original causal parents remain immutable in operation. The finalized local
-- selection is a separate immutable fact; no row lock spans a request body.
CREATE TABLE object_finalization (
 operation_id uuid PRIMARY KEY REFERENCES operation,
 lease_token bigint NOT NULL CHECK(lease_token>0),
 parent_revision_ids uuid[] NOT NULL,
 finalized_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER immutable_finalization BEFORE UPDATE ON object_finalization FOR EACH ROW EXECUTE FUNCTION reject_record_update();
