CREATE TABLE hydra.peer_snapshot_frontier (
 generation bigint NOT NULL REFERENCES hydra.projection_generation,
 producer_site uuid NOT NULL, epoch uuid NOT NULL,
 covered_through bigint NOT NULL CHECK(covered_through>=0),
 applied_through bigint NOT NULL CHECK(applied_through>=0 AND applied_through<=covered_through),
 snapshot_id uuid NOT NULL REFERENCES hydra.snapshot_manifest, operation_id uuid NOT NULL,
 PRIMARY KEY(generation,producer_site,epoch)
);
CREATE TABLE hydra.peer_transport_segment (
 generation bigint NOT NULL REFERENCES hydra.projection_generation,
 producer_site uuid NOT NULL, epoch uuid NOT NULL,
 checkpoint_base bigint NOT NULL CHECK(checkpoint_base>=0),
 received_through bigint NOT NULL, applied_through bigint NOT NULL,
 CHECK(received_through>=checkpoint_base AND applied_through>=0 AND applied_through<=received_through),
 PRIMARY KEY(generation,producer_site,epoch),
 FOREIGN KEY(generation,producer_site,epoch) REFERENCES hydra.peer_snapshot_frontier
);
CREATE TABLE hydra.raw_peer_frontier_history (
 generation bigint NOT NULL REFERENCES hydra.projection_generation,
 producer_site uuid NOT NULL, epoch uuid NOT NULL, received_through bigint NOT NULL,
 applied_through bigint NOT NULL, PRIMARY KEY(generation,producer_site,epoch)
);
CREATE TRIGGER immutable_raw_frontier BEFORE UPDATE ON hydra.raw_peer_frontier_history FOR EACH ROW EXECUTE FUNCTION hydra.reject_record_update();
