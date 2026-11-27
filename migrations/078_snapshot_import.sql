CREATE UNIQUE INDEX snapshot_import_operation ON hydra.snapshot_manifest(recovery_operation_id) WHERE direction='import';
CREATE TABLE hydra.snapshot_import_state (
 id uuid PRIMARY KEY REFERENCES hydra.snapshot_manifest ON DELETE CASCADE,
 donor_snapshot uuid NOT NULL, installation_id uuid NOT NULL, recipient_site uuid NOT NULL,
 next_chunk integer NOT NULL DEFAULT 0 CHECK(next_chunk>=0),
 previous_chain bytea NOT NULL DEFAULT decode(repeat('00',32),'hex') CHECK(octet_length(previous_chain)=32),
 capacity_bytes bigint NOT NULL CHECK(capacity_bytes>0), verified_at timestamptz
);
CREATE TABLE hydra.snapshot_grant (
 id uuid PRIMARY KEY, snapshot_id uuid NOT NULL REFERENCES hydra.snapshot_manifest,
 operation_id uuid NOT NULL, installation_id uuid NOT NULL, source_site uuid NOT NULL,
 recipient_site uuid NOT NULL, decision_generation bigint NOT NULL CHECK(decision_generation>0),
 manifest_hash bytea NOT NULL CHECK(octet_length(manifest_hash)=32),
 expires_at timestamptz NOT NULL, revoked boolean NOT NULL DEFAULT false,
 UNIQUE(operation_id,snapshot_id,recipient_site,decision_generation)
);
