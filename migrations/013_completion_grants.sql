ALTER TABLE mutation_attempt ADD COLUMN completion_authorized boolean NOT NULL DEFAULT false,
 ADD COLUMN worker_owner uuid, ADD COLUMN worker_lease_until timestamptz;
CREATE INDEX staged_completion_expiry ON mutation_attempt(worker_lease_until)
 WHERE completion_authorized AND request_phase IN ('create_dispatched','staging');
