-- A failed point verification must not hold the completed LIST or force another full walk.
ALTER TABLE observation_checkpoint ADD COLUMN next_scan_at timestamptz;
UPDATE observation_checkpoint SET next_scan_at=next_run_at;
ALTER TABLE observation_checkpoint ALTER COLUMN next_scan_at SET NOT NULL,
 ALTER COLUMN next_scan_at SET DEFAULT now()+interval '24 hours';
ALTER TABLE observed_object ADD COLUMN next_verify_at timestamptz NOT NULL DEFAULT now(),
 ADD COLUMN verify_attempts integer NOT NULL DEFAULT 0 CHECK(verify_attempts>=0);
CREATE INDEX observation_verification_due ON observed_object(source_id,observation_generation,next_verify_at,key_bytes)
 WHERE candidate_state='pending';
