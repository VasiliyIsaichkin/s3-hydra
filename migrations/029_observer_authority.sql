ALTER TABLE mutation_attempt ADD COLUMN observation_binding uuid REFERENCES bucket_source,
 ADD COLUMN observation_epoch bigint;
