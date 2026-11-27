ALTER TABLE hydra.snapshot_staging_record DROP CONSTRAINT snapshot_staging_record_record_type_check;
ALTER TABLE hydra.snapshot_staging_record ADD CHECK(record_type BETWEEN 1 AND 14);
CREATE TABLE hydra.snapshot_observer_projection (
 generation bigint NOT NULL REFERENCES hydra.projection_generation,
 snapshot_id uuid NOT NULL REFERENCES hydra.snapshot_manifest,
 source_id uuid NOT NULL,mode_epoch bigint NOT NULL CHECK(mode_epoch>=0),
 adopted boolean NOT NULL,PRIMARY KEY(generation,source_id)
);
