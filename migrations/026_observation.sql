-- P09: forward-only observer state. Payload remains in the original S3 Key.
ALTER TABLE bucket_source ALTER COLUMN read_priority DROP NOT NULL;
ALTER TABLE bucket_source ALTER COLUMN read_priority DROP DEFAULT;
ALTER TABLE bucket_source ADD CONSTRAINT binding_read_priority CHECK(read_priority IS NULL OR read_priority>=0);
-- Preserve a unique legacy primary. Ambiguous configurations need an explicit choice.
UPDATE bucket_source b SET read_priority=NULL WHERE read_priority=0 AND
 (SELECT count(*) FROM bucket_source x WHERE x.bucket_id=b.bucket_id AND x.read_priority=0 AND x.desired_enabled)<>1;
CREATE UNIQUE INDEX binding_primary ON bucket_source(bucket_id) WHERE read_priority=0 AND desired_enabled;
ALTER TABLE bucket_source ADD COLUMN public_revision uuid NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN mode_epoch bigint NOT NULL DEFAULT 0 CHECK(mode_epoch>=0),
 ADD COLUMN scan_interval_seconds bigint NOT NULL DEFAULT 86400 CHECK(scan_interval_seconds BETWEEN 1 AND 31536000);

ALTER TABLE observation_checkpoint ADD COLUMN binding_id uuid UNIQUE REFERENCES bucket_source,
 ADD COLUMN credential_generation bigint NOT NULL DEFAULT 0,
 ADD COLUMN mode_epoch bigint NOT NULL DEFAULT 0,
 ADD COLUMN baseline_epoch bigint,
 ADD COLUMN phase text NOT NULL DEFAULT 'idle' CHECK(phase IN ('idle','baseline','scan','failed')),
 ADD COLUMN next_run_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
 ADD COLUMN requested_operation uuid REFERENCES source_operation,
 ADD COLUMN lease_owner uuid,
 ADD COLUMN lease_token bigint NOT NULL DEFAULT 0,
 ADD COLUMN lease_until timestamptz,
 ADD COLUMN started_at timestamptz,
 ADD COLUMN key_cursor bytea,
 ADD COLUMN version_cursor text,
 ADD COLUMN stage text NOT NULL DEFAULT 'current',
 ADD COLUMN last_error text,
 ADD COLUMN pages bigint NOT NULL DEFAULT 0,
 ADD COLUMN objects_listed bigint NOT NULL DEFAULT 0,
 ADD COLUMN changes_confirmed bigint NOT NULL DEFAULT 0,
 ADD COLUMN list_after timestamptz NOT NULL DEFAULT now(),
 ADD COLUMN head_after timestamptz NOT NULL DEFAULT now();
CREATE INDEX observer_due ON observation_checkpoint(next_run_at,source_id);
CREATE INDEX observer_lease ON observation_checkpoint(lease_until) WHERE lease_owner IS NOT NULL;

ALTER TABLE observed_object ADD COLUMN id uuid NOT NULL DEFAULT gen_random_uuid(),
 ADD PRIMARY KEY(id),
 ADD COLUMN native_etag text,
 ADD COLUMN native_mtime timestamptz,
 ADD COLUMN bytes_count bigint CHECK(bytes_count>=0),
 ADD COLUMN delete_marker boolean NOT NULL DEFAULT false,
 ADD COLUMN present boolean NOT NULL DEFAULT true,
 ADD COLUMN fingerprint bytea,
 ADD COLUMN candidate_id uuid,
 ADD COLUMN candidate_state text NOT NULL DEFAULT 'baseline'
 CHECK(candidate_state IN ('baseline','pending','accepted','ignored','blocked')),
 ADD COLUMN last_error text;
CREATE INDEX observation_ordered ON observed_object(source_id,observation_generation,key_bytes,native_version_id);
CREATE INDEX observation_pending ON observed_object(source_id,observation_generation,key_bytes) WHERE candidate_state='pending';

ALTER TABLE repair_job ADD COLUMN work_origin text NOT NULL DEFAULT 'incoming'
 CHECK(work_origin IN ('incoming','external_accepted','authoritative_restore')),
 ADD COLUMN observation_binding uuid REFERENCES bucket_source,
 ADD COLUMN observation_epoch bigint;

-- Lazily added bindings are initialized by the scheduler, never by a GET path.
INSERT INTO observation_checkpoint(source_id,binding_id,config_generation,credential_generation,scan_id,baseline,mode_epoch)
 SELECT b.source_id,b.id,s.config_generation,COALESCE(c.generation,0),gen_random_uuid(),'{"schemaVersion":1}',b.mode_epoch
 FROM bucket_source b JOIN source_connection s ON s.id=b.source_id
 LEFT JOIN backend_credential c ON c.profile_id=s.credential_id
 WHERE b.desired_enabled AND b.applied_state IN ('active','initializing')
 ON CONFLICT(source_id) DO NOTHING;
