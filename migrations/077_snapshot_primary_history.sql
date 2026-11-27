ALTER TABLE hydra.snapshot_staging_record DROP CONSTRAINT snapshot_staging_record_record_type_check;
ALTER TABLE hydra.snapshot_staging_record ADD CHECK(record_type BETWEEN 1 AND 12);
