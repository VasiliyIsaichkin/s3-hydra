CREATE TABLE ui_user (
 id uuid PRIMARY KEY, normalized_login text NOT NULL UNIQUE, role text NOT NULL CHECK(role IN ('full_access','read_only')),
 state text NOT NULL CHECK(state IN ('active','blocked','deleted')), auth_generation bigint CHECK(auth_generation >= 0) NOT NULL DEFAULT 0,
 clock action_clock, schema_version integer NOT NULL DEFAULT 1, origin_site uuid REFERENCES site,
 desired_revision bigint CHECK(desired_revision >= 0) NOT NULL DEFAULT 0, deleted boolean NOT NULL DEFAULT false
);
CREATE TABLE local_credential (user_id uuid PRIMARY KEY REFERENCES ui_user, password_hash text NOT NULL, changed_clock action_clock);
CREATE TABLE external_identity (user_id uuid NOT NULL REFERENCES ui_user, issuer text NOT NULL, subject text NOT NULL, PRIMARY KEY(issuer,subject));
CREATE TABLE ui_session (
 token_hash bytea CHECK(octet_length(token_hash) = 32) PRIMARY KEY, user_id uuid NOT NULL REFERENCES ui_user, auth_generation bigint CHECK(auth_generation >= 0) NOT NULL,
 csrf_hash bytea CHECK(octet_length(csrf_hash) = 32) NOT NULL, expires_at timestamptz NOT NULL, revoked_at timestamptz
);
CREATE INDEX session_by_user ON ui_session(user_id);
CREATE TABLE s3_principal (
 id uuid PRIMARY KEY, label text NOT NULL, state text NOT NULL CHECK(state IN ('active','blocked','deleted')),
 schema_version integer NOT NULL DEFAULT 1, origin_site uuid REFERENCES site, clock action_clock,
 desired_revision bigint CHECK(desired_revision >= 0) NOT NULL DEFAULT 0, deleted boolean NOT NULL DEFAULT false
);
CREATE TABLE encrypted_secret (
 id uuid PRIMARY KEY, purpose text NOT NULL, owner_id uuid NOT NULL, algorithm text NOT NULL,
 key_id uuid NOT NULL, nonce bytea NOT NULL, ciphertext bytea NOT NULL, schema_version integer NOT NULL DEFAULT 1
);
CREATE TABLE key_material (
 id uuid PRIMARY KEY, access_key_id text NOT NULL UNIQUE, encrypted_secret_id uuid NOT NULL REFERENCES encrypted_secret,
 kind text NOT NULL CHECK(kind IN ('own','provider')), generation bigint CHECK(generation >= 0) NOT NULL DEFAULT 0,
 expires_at timestamptz, revoked_at timestamptz, clock action_clock, origin_site uuid REFERENCES site,
 schema_version integer NOT NULL DEFAULT 1, desired_revision bigint CHECK(desired_revision >= 0) NOT NULL DEFAULT 0, deleted boolean NOT NULL DEFAULT false
);
CREATE TABLE client_key_binding (key_material_id uuid PRIMARY KEY REFERENCES key_material, principal_id uuid NOT NULL REFERENCES s3_principal, enabled boolean NOT NULL DEFAULT true);
CREATE TABLE backend_credential (
 profile_id uuid PRIMARY KEY, key_material_id uuid NOT NULL REFERENCES key_material, label text NOT NULL, generation bigint CHECK(generation >= 0) NOT NULL DEFAULT 0
);
ALTER TABLE source_connection ADD FOREIGN KEY(credential_id) REFERENCES backend_credential(profile_id);
ALTER TABLE config_register ADD FOREIGN KEY(cipher_ref) REFERENCES encrypted_secret(id);
CREATE TABLE bucket_grant (
 principal_id uuid NOT NULL REFERENCES s3_principal, bucket_id uuid NOT NULL REFERENCES virtual_bucket,
 mode text NOT NULL CHECK(mode IN ('simple','advanced')), simple_access text CHECK(simple_access IN ('read_only','read_write')),
 operations text[] NOT NULL DEFAULT '{}', CHECK((mode='simple')=(simple_access IS NOT NULL)), PRIMARY KEY(principal_id,bucket_id)
);
CREATE TABLE key_grant (
 key_material_id uuid NOT NULL REFERENCES key_material, bucket_id uuid NOT NULL REFERENCES virtual_bucket,
 mode text NOT NULL CHECK(mode IN ('simple','advanced')), simple_access text CHECK(simple_access IN ('read_only','read_write')),
 operations text[] NOT NULL DEFAULT '{}', CHECK((mode='simple')=(simple_access IS NOT NULL)), PRIMARY KEY(key_material_id,bucket_id)
);
CREATE TABLE management_idempotency (
 actor_id uuid NOT NULL REFERENCES ui_user, endpoint_scope text NOT NULL, idempotency_key text NOT NULL,
 request_hash bytea CHECK(octet_length(request_hash) = 32) NOT NULL, result_ref uuid NOT NULL, expires_at timestamptz NOT NULL,
 PRIMARY KEY(actor_id,endpoint_scope,idempotency_key)
);
CREATE TABLE audit_event (
 id uuid PRIMARY KEY, actor_kind text NOT NULL, actor_id uuid, action text NOT NULL,
 resource_refs uuid[] NOT NULL, occurred_at timestamptz NOT NULL DEFAULT now(), result text NOT NULL
);
