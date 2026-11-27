ALTER TABLE bucket_source ADD COLUMN compatibility_blocked boolean NOT NULL DEFAULT false,
 ADD COLUMN compatibility_state text,
 ADD COLUMN compatibility_reasons jsonb NOT NULL DEFAULT '[]';
ALTER TABLE bucket_source ADD CONSTRAINT binding_compatibility_state
 CHECK(compatibility_state IS NULL OR compatibility_state IN ('pending','initializing','active','blocked','disabled'));
CREATE INDEX resolution_pending_status ON head_resolution(settled,superseded,resolution_id);
CREATE INDEX control_blocked_status ON control_action(producer_site,action_id) WHERE state='blocked';
CREATE INDEX peer_repair_pending_status ON repair_job(id) WHERE work_origin='peer_resolution' AND state<>'complete';
CREATE INDEX policy_barrier_pending_status ON bucket_policy_barrier(created_at,id) WHERE state IN ('preparing','applying');
