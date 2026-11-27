ALTER TABLE object_version ADD COLUMN history_order bigint CHECK(history_order<0);
ALTER TABLE inventory_job ADD COLUMN import_history boolean NOT NULL DEFAULT false,
 ADD COLUMN scan_complete boolean NOT NULL DEFAULT false,
 ADD COLUMN version_key_marker text, ADD COLUMN version_id_marker text,
 ADD COLUMN history_ordinal bigint NOT NULL DEFAULT 0 CHECK(history_ordinal>=0);

-- Only metadata and opaque native identities are staged. No object bodies.
CREATE TABLE inventory_history_item (
 id uuid PRIMARY KEY,
 binding_id uuid NOT NULL REFERENCES inventory_job(binding_id) ON DELETE CASCADE,
 key_bytes bytea NOT NULL CHECK(octet_length(key_bytes) BETWEEN 1 AND 1024),
 native_version_id text NOT NULL,
 kind text NOT NULL CHECK(kind IN ('put','delete')),
 native_modified timestamptz NOT NULL,
 native_latest boolean NOT NULL,
 scan_ordinal bigint NOT NULL CHECK(scan_ordinal>0),
 revision_id uuid REFERENCES object_revision
);
CREATE INDEX history_inventory_pending ON inventory_history_item(binding_id,key_bytes,scan_ordinal);
