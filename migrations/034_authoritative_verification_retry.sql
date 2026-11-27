-- OFF verification failures remain in the existing bounded observer queue.
ALTER TABLE observed_object DROP CONSTRAINT observed_object_verification_kind_check;
ALTER TABLE observed_object ADD CONSTRAINT observed_object_verification_kind_check
 CHECK(verification_kind IN ('change','version_presence','authority'));
