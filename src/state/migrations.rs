use super::{Result, StateError, database};
use crate::runtime::config::ValidatedConfig;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const MIGRATIONS: &[&str] = &[
	include_str!("../../migrations/001_topology.sql"),
	include_str!("../../migrations/002_catalog.sql"),
	include_str!("../../migrations/003_accounts.sql"),
	include_str!("../../migrations/004_operations.sql"),
	include_str!("../../migrations/005_management.sql"),
	include_str!("../../migrations/006_sources.sql"),
	include_str!("../../migrations/007_source_recovery.sql"),
	include_str!("../../migrations/008_source_retry.sql"),
	include_str!("../../migrations/009_final_apply.sql"),
	include_str!("../../migrations/010_data_path.sql"),
	include_str!("../../migrations/011_inventory_repair.sql"),
	include_str!("../../migrations/012_parallel_publish.sql"),
	include_str!("../../migrations/013_completion_grants.sql"),
	include_str!("../../migrations/014_prepublish_cleanup.sql"),
	include_str!("../../migrations/015_repair_permissions.sql"),
	include_str!("../../migrations/016_version_catalog.sql"),
	include_str!("../../migrations/017_exact_version_deletes.sql"),
	include_str!("../../migrations/018_versioned_body_finalization.sql"),
	include_str!("../../migrations/019_native_materializations.sql"),
	include_str!("../../migrations/020_initial_history.sql"),
	include_str!("../../migrations/021_delete_absence.sql"),
	include_str!("../../migrations/022_client_multipart_sessions.sql"),
	include_str!("../../migrations/023_multipart_parts.sql"),
	include_str!("../../migrations/024_multipart_completion.sql"),
	include_str!("../../migrations/025_multipart_integrity.sql"),
	include_str!("../../migrations/026_observation.sql"),
	include_str!("../../migrations/027_native_policy.sql"),
	include_str!("../../migrations/028_observer_retries.sql"),
	include_str!("../../migrations/029_observer_authority.sql"),
	include_str!("../../migrations/030_observer_versions.sql"),
	include_str!("../../migrations/031_observed_version_order.sql"),
	include_str!("../../migrations/032_native_policy_attempts.sql"),
	include_str!("../../migrations/033_observer_presence_policy_readback.sql"),
	include_str!("../../migrations/034_authoritative_verification_retry.sql"),
	include_str!("../../migrations/035_source_backpressure.sql"),
	include_str!("../../migrations/036_site_foreground_pressure.sql"),
	include_str!("../../migrations/037_database_recovery.sql"),
	include_str!("../../migrations/038_source_modeled_error.sql"),
	include_str!("../../migrations/039_peer_journal.sql"),
	include_str!("../../migrations/040_peer_projections.sql"),
	include_str!("../../migrations/041_peer_apply_scheduling.sql"),
	include_str!("../../migrations/042_peer_multipart.sql"),
	include_str!("../../migrations/043_peer_fact_lookup.sql"),
	include_str!("../../migrations/044_peer_evidence_membership.sql"),
	include_str!("../../migrations/045_peer_evidence_clock.sql"),
	include_str!("../../migrations/046_multi_origin.sql"),
	include_str!("../../migrations/047_autonomous_control.sql"),
	include_str!("../../migrations/048_head_selection.sql"),
	include_str!("../../migrations/049_control_constraints.sql"),
	include_str!("../../migrations/050_local_projection_generations.sql"),
	include_str!("../../migrations/051_version_visibility.sql"),
	include_str!("../../migrations/052_partition_background.sql"),
	include_str!("../../migrations/053_background_function_grant.sql"),
	include_str!("../../migrations/054_resolution_receipts.sql"),
	include_str!("../../migrations/055_resolution_frontiers.sql"),
	include_str!("../../migrations/056_multipart_ownership.sql"),
	include_str!("../../migrations/057_handoff_verification.sql"),
	include_str!("../../migrations/058_policy_barriers.sql"),
	include_str!("../../migrations/059_origin_operation_identity.sql"),
	include_str!("../../migrations/060_origin_operation_mapping.sql"),
	include_str!("../../migrations/061_binding_compatibility.sql"),
	include_str!("../../migrations/062_policy_revision_history.sql"),
	include_str!("../../migrations/063_resolution_time.sql"),
	include_str!("../../migrations/064_repair_receipt_ownership.sql"),
	include_str!("../../migrations/065_projection_generations.sql"),
	include_str!("../../migrations/066_projection_banks.sql"),
	include_str!("../../migrations/067_projection_owner_fencing.sql"),
	include_str!("../../migrations/068_projection_control_namespace.sql"),
	include_str!("../../migrations/069_projection_lock_order.sql"),
	include_str!("../../migrations/070_projection_staging_lifecycle.sql"),
	include_str!("../../migrations/071_projection_allocation.sql"),
	include_str!("../../migrations/072_projection_default_grant.sql"),
	include_str!("../../migrations/073_projection_overlay.sql"),
	include_str!("../../migrations/074_projection_replay_counters.sql"),
	include_str!("../../migrations/075_native_receipt_stages.sql"),
	include_str!("../../migrations/076_snapshot_storage.sql"),
	include_str!("../../migrations/077_snapshot_primary_history.sql"),
	include_str!("../../migrations/078_snapshot_import.sql"),
	include_str!("../../migrations/079_snapshot_checkpoint.sql"),
	include_str!("../../migrations/080_semantic_projection_overlay.sql"),
	include_str!("../../migrations/081_journal_compaction.sql"),
	include_str!("../../migrations/082_snapshot_frontiers.sql"),
	include_str!("../../migrations/083_recovery_operations.sql"),
	include_str!("../../migrations/084_projection_lock_order.sql"),
	include_str!("../../migrations/085_recovery_resume.sql"),
	include_str!("../../migrations/086_recovery_public_revisions.sql"),
	include_str!("../../migrations/087_recovery_reconciliation.sql"),
	include_str!("../../migrations/088_recovery_decisions.sql"),
	include_str!("../../migrations/089_recovery_observation_scope.sql"),
	include_str!("../../migrations/090_remote_checkpoint_progress.sql"),
	include_str!("../../migrations/091_checkpoint_background_frontiers.sql"),
	include_str!("../../migrations/092_snapshot_event_identity.sql"),
	include_str!("../../migrations/093_journal_recovery_grants.sql"),
	include_str!("../../migrations/094_compact_canonical_identity.sql"),
	include_str!("../../migrations/095_recovery_schedule.sql"),
	include_str!("../../migrations/096_recovery_key_deltas.sql"),
	include_str!("../../migrations/097_snapshot_observation_reference.sql"),
	include_str!("../../migrations/098_auxiliary_native_receipts.sql"),
	include_str!("../../migrations/099_auxiliary_snapshot_obligations.sql"),
	include_str!("../../migrations/100_checkpoint_recipient_epoch.sql"),
	include_str!("../../migrations/101_accumulated_peer_bootstrap.sql"),
	include_str!("../../migrations/102_s3_reconstruction_inert.sql"),
	include_str!("../../migrations/103_s3_recovery_preview.sql"),
	include_str!("../../migrations/104_s3_recovery_apply.sql"),
	include_str!("../../migrations/105_s3_recovery_keyset_indexes.sql"),
	include_str!("../../migrations/106_empty_peer_join.sql"),
	include_str!("../../migrations/107_site_replacement.sql"),
	include_str!("../../migrations/108_delivery_checkpoint.sql"),
	include_str!("../../migrations/109_snapshot_pending_retry.sql"),
	include_str!("../../migrations/110_recovery_observer_scope.sql"),
	include_str!("../../migrations/111_management_audit.sql"),
	include_str!("../../migrations/112_topology.sql"),
	include_str!("../../migrations/113_management_views.sql"),
	include_str!("../../migrations/114_ui_feed.sql"),
	include_str!("../../migrations/115_management_function_grants.sql"),
	include_str!("../../migrations/116_management_feed_projections.sql"),
	include_str!("../../migrations/117_overview_attention.sql"),
	include_str!("../../migrations/118_overview_latest_operation.sql"),
];

pub async fn migrate(config: &ValidatedConfig) -> Result<()> {
	let dsn = config.migration_dsn.as_ref().ok_or(StateError::Configuration)?;
	let pool = database::pool(&config.config.database, dsn, 1)?;
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	// Transaction-scoped migration lock also covers ledger bootstrap.
	tx.query_one("SELECT pg_advisory_xact_lock(3829910762)", &[]).await?;
	let roles = tx.query_one("SELECT current_user='hydra_migration' AND NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname IN ('hydra_migration','hydra_runtime') AND (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)) AND NOT pg_has_role('hydra_runtime','hydra_migration','MEMBER')", &[]).await?;
	if !roles.get::<_, bool>(0) {
		return Err(StateError::Migration);
	}
	tx.batch_execute("CREATE SCHEMA IF NOT EXISTS hydra AUTHORIZATION hydra_migration; REVOKE ALL ON SCHEMA hydra FROM PUBLIC; SET LOCAL search_path=hydra,pg_catalog; CREATE TABLE IF NOT EXISTS schema_migration(version integer PRIMARY KEY, digest bytea NOT NULL, applied_at timestamptz NOT NULL DEFAULT now());").await?;
	let applied = tx.query("SELECT version,digest FROM schema_migration ORDER BY version", &[]).await?;
	for (index, row) in applied.iter().enumerate() {
		if row.get::<_, i32>(0) != (index + 1) as i32
			|| index >= MIGRATIONS.len()
			|| row.get::<_, Vec<u8>>(1) != Sha256::digest(MIGRATIONS[index].as_bytes()).to_vec()
		{
			return Err(StateError::Migration);
		}
	}
	for (index, sql) in MIGRATIONS.iter().enumerate().skip(applied.len()) {
		tx.batch_execute("SET LOCAL search_path=hydra,pg_catalog").await?;
		tx.batch_execute(sql).await.map_err(|error| StateError::MigrationSql {
			version: index + 1,
			position: match error.as_db_error().and_then(|e| e.position()) {
				Some(tokio_postgres::error::ErrorPosition::Original(p)) => *p,
				_ => 0,
			},
			code: error.code().map_or("unknown", |c| c.code()).to_owned(),
		})?;
		tx.batch_execute("SET LOCAL search_path=hydra,pg_catalog").await?;
		tx.execute(
			"INSERT INTO schema_migration(version,digest) VALUES($1,$2)",
			&[&((index + 1) as i32), &Sha256::digest(sql.as_bytes()).to_vec()],
		)
		.await?;
	}
	tx.query_one("SELECT hydra.hydra_bind_projection(NULL,NULL,NULL,NULL)", &[]).await?;
	tx.execute(
		"INSERT INTO installation(id,schema_version) VALUES($1,1) ON CONFLICT(singleton) DO NOTHING",
		&[&config.config.installation_id],
	)
	.await?;
	let installation: Uuid = tx.query_one("SELECT id FROM installation", &[]).await?.get(0);
	if installation != config.config.installation_id {
		return Err(StateError::Conflict);
	}
	if config.config.replication.enabled {
		crate::replication::bootstrap::initialize(&tx, &config.config).await?;
	} else {
		if tx
			.query_one("SELECT EXISTS(SELECT 1 FROM peer_local_state WHERE enabled)", &[])
			.await?
			.get::<_, bool>(0)
		{
			return Err(StateError::Configuration);
		}
		tx.execute(
			"INSERT INTO site(id,name) VALUES($1,'local') ON CONFLICT(id) DO NOTHING",
			&[&config.config.site_id],
		)
		.await?;
	}
	tx.execute(
		"INSERT INTO publication_state(epoch) VALUES($1) ON CONFLICT(singleton) DO NOTHING",
		&[&Uuid::new_v4()],
	)
	.await?;
	tx.batch_execute("REVOKE ALL ON ALL TABLES IN SCHEMA hydra FROM PUBLIC; REVOKE ALL ON ALL FUNCTIONS IN SCHEMA hydra FROM PUBLIC; GRANT USAGE ON SCHEMA hydra TO hydra_runtime; GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA hydra TO hydra_runtime; REVOKE INSERT,UPDATE,DELETE ON schema_migration FROM hydra_runtime;").await?;
	tx.commit().await.map_err(|_| StateError::CommitUnknown)
}
