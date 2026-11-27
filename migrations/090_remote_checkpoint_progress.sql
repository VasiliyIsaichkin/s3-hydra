-- A verified checkpoint is not a raw envelope ACK. Keep both histories separate.
ALTER TABLE hydra.snapshot_checkpoint_ack
 ADD COLUMN snapshot_received_through bigint NOT NULL DEFAULT 0 CHECK(snapshot_received_through>=0),
 ADD COLUMN snapshot_applied_through bigint NOT NULL DEFAULT 0 CHECK(snapshot_applied_through>=0),
 ADD COLUMN segment_received_through bigint NOT NULL DEFAULT 0 CHECK(segment_received_through>=0),
 ADD COLUMN segment_applied_through bigint NOT NULL DEFAULT 0 CHECK(segment_applied_through>=0),
 ADD CHECK(snapshot_applied_through<=snapshot_received_through),
 ADD CHECK(snapshot_received_through<=segment_received_through),
 ADD CHECK(segment_applied_through<=segment_received_through),
 ADD CHECK(snapshot_applied_through<=segment_applied_through);
