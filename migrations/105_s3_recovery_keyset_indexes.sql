-- Polling and late pages must not scan millions of already settled entries.
CREATE INDEX s3_recovery_candidate_page ON hydra.s3_recovery_candidate(preview_id,id);
CREATE INDEX s3_recovery_current_candidates ON hydra.s3_recovery_candidate(preview_id,bucket_id,key_bytes,source_id)
 WHERE native_latest AND state='verified';
CREATE INDEX s3_recovery_pending_choices ON hydra.s3_recovery_choice(preview_id,bucket_id,key_bytes)
 WHERE candidate_id IS NULL;
CREATE INDEX s3_recovery_conflict_page ON hydra.s3_recovery_choice(preview_id,bucket_id,key_bytes)
 WHERE candidate_id IS NULL OR loss_required;
CREATE INDEX s3_recovery_unapplied_choices ON hydra.s3_recovery_choice(preview_id,bucket_id,key_bytes)
 WHERE NOT applied;
