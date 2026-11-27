-- A verified historical copy is not a proof of current native selection.
ALTER TABLE repair_job ADD COLUMN recheck_requested boolean NOT NULL DEFAULT false;
ALTER TABLE mutation_attempt ADD COLUMN repair_job_id uuid REFERENCES repair_job, ADD COLUMN repair_job_token bigint CHECK(repair_job_token>0);
ALTER TABLE mutation_attempt ADD CONSTRAINT repair_attempt_owner_pair CHECK((repair_job_id IS NULL)=(repair_job_token IS NULL));
