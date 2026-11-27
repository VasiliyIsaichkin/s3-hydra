CREATE TABLE hydra.snapshot_checkpoint_ack (
 grant_id uuid PRIMARY KEY REFERENCES hydra.snapshot_grant,
 recipient_generation bigint NOT NULL CHECK(recipient_generation>0),
 manifest_hash bytea NOT NULL CHECK(octet_length(manifest_hash)=32),
 s3_reconciled boolean NOT NULL, completed boolean NOT NULL,
 acknowledged_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
