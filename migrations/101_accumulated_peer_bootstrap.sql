CREATE TABLE hydra.peer_bootstrap_state (
 installation_id uuid PRIMARY KEY REFERENCES hydra.installation(id),
 operation_id uuid NOT NULL UNIQUE REFERENCES hydra.recovery_operation,
 config_hash bytea NOT NULL CHECK(octet_length(config_hash)=32),
 old_epoch uuid NOT NULL,new_epoch uuid NOT NULL,runtime_epoch bigint NOT NULL CHECK(runtime_epoch>0),
 phase text NOT NULL CHECK(phase IN ('capture_enabled','baseline','complete')),
 snapshot_id uuid REFERENCES hydra.snapshot_manifest,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),completed_at timestamptz
);
