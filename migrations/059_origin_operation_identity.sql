ALTER TABLE object_revision ADD COLUMN origin_operation_id uuid;
CREATE INDEX revision_origin_operation ON object_revision(origin_site,origin_operation_id)
 WHERE origin_operation_id IS NOT NULL;
