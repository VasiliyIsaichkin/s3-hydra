//! Infrequent PG-only eligibility checks. No S3 calls and no catch-up loop.
use super::{
	operations::{self, Enqueue},
	worker::Worker,
};
use crate::state::Result;
use uuid::Uuid;

pub(super) async fn tick(worker: &Worker) -> Result<bool> {
	let Some(context) = worker.management.peer_context else { return Ok(false) };
	let options = &worker.management.recovery_options;
	let mut db = worker.management.recovery_pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	tx.execute(
		"INSERT INTO hydra.recovery_schedule(singleton,next_gc_at) VALUES(true,clock_timestamp()+($1::bigint*interval '1 second')) ON CONFLICT DO NOTHING",
		&[&(options.gc_interval.as_secs() as i64)],
	)
	.await?;
	let due=tx.query_opt("SELECT last_auto_snapshot_at IS NULL OR last_auto_snapshot_at<=clock_timestamp()-($1::bigint*interval '1 second') FROM hydra.recovery_schedule WHERE singleton AND next_gc_at<=clock_timestamp() FOR UPDATE SKIP LOCKED", &[&(options.automatic_snapshot_interval.as_secs() as i64)]).await?;
	let Some(due) = due else {
		tx.commit().await?;
		return Ok(false);
	};
	tx.query_one("SELECT pg_advisory_xact_lock(3829910792)", &[]).await?;
	let generation: i64 = tx
		.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
		.await?
		.get(0);
	tx.execute(
		"UPDATE hydra.recovery_schedule SET next_gc_at=clock_timestamp()+($1::bigint*interval '1 second'),last_gc_enqueued_at=clock_timestamp() WHERE singleton",
		&[&(options.gc_interval.as_secs() as i64)],
	)
	.await?;
	let busy: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.recovery_operation WHERE kind='compaction' AND phase NOT IN ('complete','failed'))",
			&[],
		)
		.await?
		.get(0);
	if !busy {
		operations::enqueue_in(
			&tx,
			&Enqueue {
				id: Uuid::new_v4(),
				local: context.site,
				remote: None,
				kind: "compaction".into(),
				expected_generation: generation,
				decision_generation: 1,
				body: serde_json::json!({"reason":"scheduled safe transport compaction"}),
			},
		)
		.await?;
	}
	if due.get::<_, bool>(0) {
		let eligible:i64=tx.query_one("SELECT COALESCE(sum(octet_length(p.canonical_bytes)::bigint+octet_length(o.payload)),0)::bigint FROM published_event p JOIN outbox_event o USING(event_id) WHERE p.payload_format='protobuf_event_v1' AND p.published_at<=clock_timestamp()-($1::bigint*interval '1 second') AND o.created_at<=clock_timestamp()-($1::bigint*interval '1 second') AND NOT EXISTS(SELECT 1 FROM peer_state r WHERE r.remote_applied_seq<p.sequence)", &[&(options.safe_replay_retention.as_secs() as i64)]).await?.get(0);
		let exporting:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.recovery_operation WHERE kind='snapshot_export' AND phase NOT IN ('complete','failed')) OR EXISTS(SELECT 1 FROM hydra.snapshot_manifest WHERE direction='export' AND lifecycle='building')", &[]).await?.get(0);
		if eligible >= options.automatic_snapshot_eligible_bytes && !exporting {
			operations::enqueue_in(
				&tx,
				&Enqueue {
					id: Uuid::new_v4(),
					local: context.site,
					remote: None,
					kind: "snapshot_export".into(),
					expected_generation: generation,
					decision_generation: 1,
					body: serde_json::json!({"reason":"scheduled retained transport threshold","eligibleBytes":eligible.to_string()}),
				},
			)
			.await?;
			tx.execute(
				"UPDATE hydra.recovery_schedule SET last_auto_snapshot_at=clock_timestamp() WHERE singleton",
				&[],
			)
			.await?;
		}
	}
	tx.commit().await?;
	Ok(true)
}
