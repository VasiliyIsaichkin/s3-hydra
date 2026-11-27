-- Provenance is an additional immutable fact, never an update to object bytes/history.
-- Dropping the unused column first also removes its same-named old index.
ALTER TABLE object_revision DROP COLUMN origin_operation_id;
CREATE TABLE revision_origin_operation (
 revision_id uuid PRIMARY KEY REFERENCES object_revision,
 producer_site uuid NOT NULL REFERENCES site, operation_id uuid NOT NULL
);
CREATE INDEX revision_origin_operation_lookup ON revision_origin_operation(producer_site,operation_id);
CREATE TRIGGER immutable_revision_origin_operation BEFORE UPDATE ON revision_origin_operation
 FOR EACH ROW EXECUTE FUNCTION reject_record_update();
