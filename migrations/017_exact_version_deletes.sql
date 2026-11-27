ALTER TABLE repair_job DROP CONSTRAINT repair_job_kind_check;
ALTER TABLE repair_job ADD CONSTRAINT repair_job_kind_check CHECK(kind IN ('repair','verify','delete','delete_version'));
