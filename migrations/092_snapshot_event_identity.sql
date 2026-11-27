-- inbox_event uses a global EventId. A snapshot must enforce the same invariant.
CREATE UNIQUE INDEX snapshot_staging_global_event ON hydra.snapshot_staging_record(snapshot_id,identity) WHERE record_type=1;
CREATE UNIQUE INDEX snapshot_index_global_event ON hydra.snapshot_record_index(snapshot_id,identity) WHERE record_type=1;
