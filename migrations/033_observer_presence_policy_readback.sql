-- Failed exact-version presence checks are independent durable candidates.
ALTER TABLE observed_object ADD COLUMN verification_kind text NOT NULL DEFAULT 'change'
 CHECK(verification_kind IN ('change','version_presence'));
ALTER TABLE native_policy_application ADD COLUMN actual_checked_at timestamptz;
