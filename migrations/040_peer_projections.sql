-- No body data and no mass backfill of old generations/identities.
ALTER TABLE multipart_upload ADD COLUMN origin_site_id uuid REFERENCES site;
ALTER TABLE native_version_alias ADD COLUMN materialization_id uuid;
CREATE UNIQUE INDEX alias_materialization_identity ON native_version_alias(materialization_id) WHERE materialization_id IS NOT NULL;
CREATE TABLE peer_catalog_barrier (
 bucket_id uuid PRIMARY KEY REFERENCES virtual_bucket,
 producer_site uuid NOT NULL REFERENCES site, fact_revision bigint NOT NULL,
 marker_epoch uuid NOT NULL, marker_sequence bigint NOT NULL,
 binding_set_hash bytea NOT NULL CHECK(octet_length(binding_set_hash)=32), inventory_complete boolean NOT NULL
);
CREATE TABLE peer_source_readiness (
 source_id uuid PRIMARY KEY REFERENCES source_connection,
 config_generation bigint NOT NULL, credential_generation bigint NOT NULL,
 evidence_hash bytea NOT NULL CHECK(octet_length(evidence_hash)=32),
 cleanup_state text NOT NULL, fact_revision bigint NOT NULL
);
CREATE TABLE peer_config_group (
 producer_site uuid NOT NULL REFERENCES site, action_id uuid NOT NULL,
 expected_count integer NOT NULL CHECK(expected_count BETWEEN 1 AND 64),
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','applied','blocked')),
 PRIMARY KEY(producer_site,action_id)
);
