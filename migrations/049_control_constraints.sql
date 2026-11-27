-- Blocked namespace proposals keep their UUIDs/history but reserve no active name.
ALTER TABLE ui_user DROP CONSTRAINT ui_user_normalized_login_key;
CREATE UNIQUE INDEX ui_user_live_login ON ui_user(normalized_login) WHERE NOT deleted;
ALTER TABLE key_material DROP CONSTRAINT key_material_access_key_id_key;
CREATE UNIQUE INDEX key_material_live_access_id ON key_material(access_key_id) WHERE NOT deleted;
ALTER TABLE virtual_bucket DROP CONSTRAINT virtual_bucket_client_name_key;
CREATE UNIQUE INDEX virtual_bucket_live_name ON virtual_bucket(client_name) WHERE NOT deleted;
ALTER TABLE source_connection DROP CONSTRAINT source_connection_normalized_endpoint_bucket_name_key;
CREATE UNIQUE INDEX source_live_identity ON source_connection(normalized_endpoint,bucket_name) WHERE NOT deleted;
ALTER TABLE bucket_source ADD COLUMN configuration_blocked boolean NOT NULL DEFAULT false;
ALTER TABLE bucket_source DROP CONSTRAINT bucket_source_bucket_id_source_id_key;
CREATE UNIQUE INDEX binding_live_identity ON bucket_source(bucket_id,source_id) WHERE NOT configuration_blocked;
ALTER TABLE peer_local_state ADD COLUMN control_baseline_initialized boolean NOT NULL DEFAULT false;
