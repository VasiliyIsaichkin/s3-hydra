ALTER TABLE head_resolution ADD COLUMN superseded boolean NOT NULL DEFAULT false;
ALTER TABLE head_resolution_emission ADD COLUMN payload_hash bytea;
CREATE TABLE head_resolution_proposal (
 resolution_id uuid REFERENCES head_resolution NOT NULL, site_id uuid REFERENCES site NOT NULL,
 inputs bytea NOT NULL, PRIMARY KEY(resolution_id,site_id)
);
CREATE INDEX resolution_pending_due ON head_resolution(recheck_at,resolution_id)
 WHERE NOT settled AND NOT superseded;
