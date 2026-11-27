ALTER TABLE hydra.snapshot_staging_record DROP CONSTRAINT snapshot_staging_record_record_type_check;
ALTER TABLE hydra.snapshot_staging_record ADD CHECK(record_type BETWEEN 1 AND 16);
CREATE INDEX native_aux_recovery_order ON hydra.native_aux_receipt(next_restore_at,recorded_at);
