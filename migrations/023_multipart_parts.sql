ALTER TABLE multipart_part ADD COLUMN accepted_at timestamptz NOT NULL DEFAULT clock_timestamp();
CREATE TABLE multipart_part_write (
 id uuid PRIMARY KEY, upload_id uuid NOT NULL REFERENCES multipart_upload,
 part_number integer NOT NULL CHECK(part_number BETWEEN 1 AND 10000),
 generation bigint NOT NULL CHECK(generation>0), session_generation bigint NOT NULL CHECK(session_generation>=0),
 owner_instance uuid NOT NULL, material_id uuid NOT NULL REFERENCES key_material,
 expected_length bigint NOT NULL CHECK(expected_length BETWEEN 0 AND 5368709120),
 state text NOT NULL CHECK(state IN ('receiving','validated','accepted','failed','indeterminate')),
 lease_until timestamptz NOT NULL, logical_etag text, md5 bytea CHECK(md5 IS NULL OR octet_length(md5)=16),
 sha256 bytea CHECK(sha256 IS NULL OR octet_length(sha256)=32), created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(upload_id,part_number,generation)
);
CREATE UNIQUE INDEX multipart_active_number ON multipart_part_write(upload_id,part_number)
 WHERE state IN ('receiving','validated');
CREATE INDEX multipart_part_expired ON multipart_part_write(lease_until);
CREATE TABLE multipart_part_native (
 write_id uuid NOT NULL REFERENCES multipart_part_write, source_id uuid NOT NULL REFERENCES source_connection,
 upload_generation bigint NOT NULL, native_upload_id text NOT NULL,
 config_generation bigint NOT NULL, credential_generation bigint NOT NULL,
 state text NOT NULL CHECK(state IN ('prepared','dispatched','received','rejected','indeterminate')),
 native_etag text, previous_mapping jsonb, last_error text, updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(write_id,source_id)
);
