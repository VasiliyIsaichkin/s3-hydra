use crate::{
	recovery::{
		operations::Lease,
		snapshot::{self, ExportRequest, Limits},
		worker::Worker,
	},
	replication::{self as p, journal::Context},
	state::{Result, StateError},
};
use prost::Message;
use serde_json::{Value, json};
use uuid::Uuid;

pub(in crate::recovery) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let context = worker.management.peer_context.ok_or(StateError::PeerBootstrapRequired)?;
	let stage = lease.progress["stage"].as_str().unwrap_or("sources");
	if stage == "snapshot" {
		return finish(worker, lease, context).await;
	}
	let (table, column, next, limit) = match stage {
		"sources" => ("source_connection", "id", "objects", 16i64),
		"objects" => ("object_revision", "id", "requirements", 4),
		"requirements" => ("virtual_bucket", "id", "sessions", 8),
		"sessions" => ("multipart_upload", "logical_upload_id", "parts", 4),
		"parts" => ("multipart_part_write", "id", "snapshot", 16),
		_ => return Err(StateError::Peer("RECOVERY_PROGRESS_FORMAT")),
	};
	let after = lease
		.progress
		.get("cursor")
		.map(|v| {
			v.as_str()
				.and_then(|s| Uuid::parse_str(s).ok())
				.ok_or(StateError::Peer("RECOVERY_PROGRESS_FORMAT"))
		})
		.transpose()?
		.unwrap_or(Uuid::nil());
	let mut db = pool.get().await?;
	if db.projection_generation() != Some(lease.expected_generation) {
		return Err(StateError::Peer("RECOVERY_PROJECTION_CHANGED"));
	}
	let tx = db.transaction().await?;
	let row = tx
		.query_opt(
			"SELECT runtime_epoch FROM hydra.peer_bootstrap_state WHERE operation_id=$1 AND phase IN ('capture_enabled','baseline') FOR UPDATE",
			&[&lease.id],
		)
		.await?
		.ok_or(StateError::Peer("PEER_BOOTSTRAP_STATE"))?;
	if row.get::<_, i64>(0) != worker.management.recovery.epoch {
		return Err(StateError::Peer("PEER_BOOTSTRAP_RUNTIME_EPOCH"));
	}
	let condition = if stage == "parts" {
		"AND state='accepted' AND EXISTS(SELECT 1 FROM multipart_part p WHERE p.part_revision_id=t.id)"
	} else {
		""
	};
	let rows = tx
		.query(
			&format!("SELECT {column} FROM {table} t WHERE {column}>$1 {condition} ORDER BY {column} LIMIT $2"),
			&[&after, &limit],
		)
		.await?;
	let mut progress = lease.progress.clone();
	if rows.is_empty() {
		progress["stage"] = json!(next);
		progress["cursor"] = json!(Uuid::nil());
	} else {
		for row in &rows {
			let id: Uuid = row.get(0);
			match stage {
				"sources" => {
					p::capture::source(&tx, context, id).await?;
					for binding in tx.query("SELECT id FROM bucket_source WHERE source_id=$1 ORDER BY id", &[&id]).await? {
						p::capture::binding(&tx, context, binding.get(0)).await?;
					}
				}
				"objects" => p::capture::bootstrap_object(&tx, context, id).await?,
				"requirements" => requirements(&tx, context, id).await?,
				"sessions" => p::capture_multipart::session(&tx, context, id).await?,
				"parts" => p::capture_multipart::part(&tx, context, id).await?,
				_ => return Err(StateError::Configuration),
			}
			progress["cursor"] = json!(id);
		}
		progress["stage"] = json!(stage);
		let count = progress["completedCount"]
			.as_str()
			.unwrap_or("0")
			.parse::<u64>()
			.map_err(|_| StateError::Configuration)?
			.checked_add(rows.len() as u64)
			.ok_or(StateError::Configuration)?;
		progress["completedCount"] = json!(count.to_string());
	}
	tx.execute("UPDATE hydra.peer_bootstrap_state SET phase='baseline' WHERE operation_id=$1", &[&lease.id])
		.await?;
	save(&tx, lease, "prepare", &progress).await?;
	crate::state::commit(tx).await
}

async fn requirements(tx: &tokio_postgres::Transaction<'_>, context: Context, bucket: Uuid) -> Result<()> {
	let rows = tx
		.query(
			"SELECT feature,operation,required_evidence,reason FROM required_capability WHERE bucket_id=$1 ORDER BY feature,operation,reason LIMIT 1025",
			&[&bucket],
		)
		.await?;
	if rows.len() > 1024 {
		return Err(StateError::Peer("PEER_BOOTSTRAP_REQUIREMENT_LIMIT"));
	}
	for row in rows {
		let action = Uuid::new_v4();
		let clock = p::clock::next(context.site, action, None).map_err(|_| StateError::Conflict)?;
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
				bucket_id: bucket.as_bytes().to_vec(),
				capability: row.get(0),
				operation: row.get(1),
				required_evidence: row.get(2),
				reason: row.get(3),
				first_seen_clock: Some(clock.clone()),
				evidence_revision_id: Vec::new(),
			})),
		};
		p::journal::append(tx, context, Uuid::new_v4(), bucket, "capability_requirement", &payload, &clock, None).await?;
	}
	Ok(())
}
async fn save(tx: &tokio_postgres::Transaction<'_>, lease: &Lease, phase: &str, progress: &Value) -> Result<()> {
	if serde_json::to_vec(progress).map_err(|_| StateError::Configuration)?.len() > 8192 {
		return Err(StateError::Configuration);
	}
	let n=tx.execute("UPDATE hydra.recovery_operation SET phase=$4,progress=$5,owner_instance=NULL,lease_until=NULL,safe_error=NULL,revision=gen_random_uuid(),updated_at=clock_timestamp() WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp()", &[&lease.id,&lease.worker,&lease.token,&phase,progress]).await?;
	if n != 1 {
		return Err(StateError::StaleLease);
	}
	Ok(())
}
async fn finish(worker: &Worker, lease: &Lease, context: Context) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let db = pool.get().await?;
	let known=db.query_opt("SELECT manifest_bytes FROM hydra.snapshot_manifest WHERE recovery_operation_id=$1 AND direction='export' AND lifecycle='complete' ORDER BY created_at DESC LIMIT 1", &[&lease.id]).await?;
	drop(db);
	let manifest = if let Some(row) = known {
		p::SnapshotManifest::decode(row.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Configuration)?
	} else {
		snapshot::export(
			pool,
			&ExportRequest {
				context,
				operation: lease.id,
				recipient: context.site,
				worker: lease.worker,
				limits: Limits {
					staging_bytes: worker.management.recovery_options.staging_bytes,
					export_timeout: worker.management.recovery_options.export_timeout,
					..Default::default()
				},
			},
		)
		.await?
	};
	let snapshot = Uuid::from_slice(&manifest.snapshot_id).map_err(|_| StateError::Configuration)?;
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.execute(
		"UPDATE hydra.peer_bootstrap_state SET phase='complete',snapshot_id=$2,completed_at=clock_timestamp() WHERE operation_id=$1 AND runtime_epoch=$3",
		&[&lease.id, &snapshot, &worker.management.recovery.epoch],
	)
	.await?;
	save(
		&tx,
		lease,
		"complete",
		&json!({"stage":"complete","snapshotId":snapshot,"completedCount":manifest.record_count.to_string(),"completedBytes":manifest.metadata_bytes.to_string()}),
	)
	.await?;
	crate::state::commit(tx).await
}
