ALTER TABLE head_resolution ADD COLUMN policy_bytes bytea NOT NULL DEFAULT '',
 ADD COLUMN covered_hash bytea, ADD COLUMN recheck_at timestamptz NOT NULL DEFAULT now();
CREATE TABLE head_resolution_receipt (
 resolution_id uuid REFERENCES head_resolution NOT NULL, site_id uuid REFERENCES site NOT NULL,
 frontiers bytea NOT NULL DEFAULT '', PRIMARY KEY(resolution_id,site_id)
);
CREATE TABLE head_resolution_emission (
 resolution_id uuid REFERENCES head_resolution NOT NULL, site_id uuid REFERENCES site NOT NULL,
 kind text CHECK(kind IN ('selection','receipt')) NOT NULL, PRIMARY KEY(resolution_id,site_id,kind)
);
ALTER TABLE mutation_attempt ADD COLUMN peer_background_guard boolean NOT NULL DEFAULT false,
 ADD COLUMN selection_guard uuid REFERENCES object_revision;
