ALTER TABLE observed_object ADD COLUMN native_latest boolean NOT NULL DEFAULT true;
ALTER TABLE observation_checkpoint ADD COLUMN candidate_cursor uuid,
 ADD COLUMN candidate_mtime timestamptz;
