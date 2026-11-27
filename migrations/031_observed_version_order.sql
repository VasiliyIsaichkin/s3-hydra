-- Negative positions describe pre-attachment history; positive positions allow
-- chronological ordering of accepted external versions without changing revision IDs.
ALTER TABLE object_version DROP CONSTRAINT object_version_history_order_check;
ALTER TABLE object_version ADD CONSTRAINT object_version_history_order_check CHECK(history_order<>0);
