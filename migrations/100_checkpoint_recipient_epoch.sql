-- Historical ACKs have no invented recipient epoch. A new scoped proof is
-- required before they can resolve a retry after transport retirement.
ALTER TABLE hydra.snapshot_checkpoint_ack ADD COLUMN recipient_epoch uuid;
