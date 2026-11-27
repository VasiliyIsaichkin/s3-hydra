-- Stored v1 payloads/envelopes remain immutable. V2 facts are producer-qualified.
ALTER TABLE applied_projection_fact ADD COLUMN event_clock action_clock, ADD COLUMN payload_bytes bytea;
CREATE TABLE effective_projection_fact (
 kind text NOT NULL, identity text NOT NULL, producer_site uuid NOT NULL REFERENCES site,
 revision bigint NOT NULL CHECK(revision>0), event_clock action_clock NOT NULL,
 PRIMARY KEY(kind,identity)
);
ALTER TABLE peer_dependency ADD COLUMN producer_site uuid REFERENCES site;
ALTER TABLE peer_dependency DROP CONSTRAINT peer_dependency_pkey;
CREATE UNIQUE INDEX peer_dependency_identity ON peer_dependency(event_id,kind,identity,producer_site) NULLS NOT DISTINCT;
CREATE INDEX peer_dependency_producer ON peer_dependency(producer_site,kind,identity,required_revision);
