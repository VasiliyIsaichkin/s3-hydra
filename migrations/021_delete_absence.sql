-- NULL native identity remains unknown unless a distinct absence receipt exists.
ALTER TABLE replica_state ADD COLUMN delete_outcome text CHECK(delete_outcome IN ('marker','absent'));
UPDATE replica_state s SET delete_outcome='marker' FROM object_revision r
 WHERE r.id=s.revision_id AND r.kind='delete' AND s.state='verified' AND s.native_version_id IS NOT NULL;
