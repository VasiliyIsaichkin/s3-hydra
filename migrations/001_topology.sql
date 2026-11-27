CREATE TYPE action_clock AS (utc_ms bigint, logical_counter bigint, site_id uuid, action_id uuid);
CREATE TABLE installation (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), id uuid NOT NULL UNIQUE,
 schema_version integer NOT NULL CHECK(schema_version > 0), active_key_id uuid
);
CREATE TABLE site (
 id uuid PRIMARY KEY, name text NOT NULL, peer_address text, desired_revision bigint CHECK(desired_revision >= 0) NOT NULL DEFAULT 0,
 schema_version integer NOT NULL DEFAULT 1, clock action_clock, origin_site uuid,
 deleted boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX site_name ON site(name) WHERE NOT deleted;
CREATE TABLE primary_assignment (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), site_id uuid NOT NULL REFERENCES site,
 clock action_clock NOT NULL, record_version bigint CHECK(record_version >= 0) NOT NULL DEFAULT 0
);
CREATE TABLE instance_runtime (
 instance_id uuid PRIMARY KEY, site_id uuid NOT NULL REFERENCES site,
 started_at timestamptz NOT NULL DEFAULT now(), heartbeat_until timestamptz NOT NULL
);
CREATE INDEX instance_heartbeat ON instance_runtime(site_id,heartbeat_until);
CREATE TABLE peer_state (
 remote_site_id uuid PRIMARY KEY REFERENCES site, remote_epoch uuid, received_seq bigint CHECK(received_seq >= 0) NOT NULL DEFAULT 0,
 acked_seq bigint CHECK(acked_seq >= 0) NOT NULL DEFAULT 0, last_seen timestamptz, mode text NOT NULL
 CHECK(mode IN ('connected','autonomous','manual_rejoin_required')), gate_reason text
);
CREATE TABLE config_register (
 entity_type text NOT NULL, entity_id uuid NOT NULL, field_path text NOT NULL,
 value jsonb, cipher_ref uuid, clock action_clock NOT NULL, schema_version integer NOT NULL DEFAULT 1,
 origin_site uuid NOT NULL REFERENCES site, desired_revision bigint CHECK(desired_revision >= 0) NOT NULL DEFAULT 0,
 tombstone boolean NOT NULL DEFAULT false, PRIMARY KEY(entity_type,entity_id,field_path)
);
CREATE TABLE snapshot_manifest (
 id uuid PRIMARY KEY, site_id uuid NOT NULL REFERENCES site, epoch uuid NOT NULL, barrier bigint CHECK(barrier >= 0) NOT NULL,
 schema_version integer NOT NULL, chunks jsonb NOT NULL, protected_frontier jsonb NOT NULL,
 lifecycle text NOT NULL CHECK(lifecycle IN ('building','complete','retired'))
);
