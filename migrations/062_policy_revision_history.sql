CREATE TABLE policy_revision_seen (
 bucket_id uuid NOT NULL, revision uuid NOT NULL,
 PRIMARY KEY(bucket_id,revision)
);
INSERT INTO policy_revision_seen(bucket_id,revision) SELECT id,policy_revision FROM virtual_bucket;
CREATE TRIGGER immutable_policy_revision_seen BEFORE UPDATE ON policy_revision_seen
 FOR EACH ROW EXECUTE FUNCTION reject_record_update();
