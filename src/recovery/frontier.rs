//! A checkpoint is semantic coverage, never fictional receipt of raw envelopes.
use crate::{
	replication::{self as p, journal::Context},
	state::{Result, StateError, database::Pool, projection::Candidate},
};
use prost::Message;
use uuid::Uuid;
pub(crate) mod remote;
pub async fn install(pool: &Pool, context: Context, candidate: &Candidate, snapshot: Uuid) -> Result<()> {
	let mut db = candidate.pool(pool).get().await?;
	candidate.renew(&db).await?;
	let tx = db.transaction().await?;
	let row=tx.query_opt("SELECT m.manifest_bytes,m.recovery_operation_id FROM hydra.snapshot_manifest m JOIN hydra.snapshot_import_state s USING(id) WHERE m.id=$1 AND m.lifecycle='complete' AND s.verified_at IS NOT NULL AND s.recipient_site=$2",&[&snapshot,&context.site]).await?.ok_or(StateError::Peer("SNAPSHOT_NOT_VERIFIED"))?;
	if row.get::<_, Option<Uuid>>(1) != Some(candidate.operation) {
		return Err(StateError::Peer("SNAPSHOT_OPERATION_MISMATCH"));
	}
	let manifest = p::SnapshotManifest::decode(row.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Configuration)?;
	if manifest.installation_id != context.installation.as_bytes() {
		return Err(StateError::Peer("SNAPSHOT_INSTALLATION"));
	}
	let pending: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.snapshot_projection_record WHERE generation=$1 AND snapshot_id=$2 AND source_applied AND state<>'applied')",
			&[&candidate.generation, &snapshot],
		)
		.await?
		.get(0);
	if pending {
		return Err(StateError::Peer("SNAPSHOT_PENDING_FACTS"));
	}
	for origin in &manifest.origin_coverage {
		let producer = p::wire::uuid(&origin.producer_site_id).map_err(|e| StateError::Peer(e.0))?;
		if producer == context.site {
			continue;
		}
		let epoch = p::wire::uuid(&origin.journal_epoch).map_err(|e| StateError::Peer(e.0))?;
		let received = i64::try_from(
			origin
				.published_through
				.max(origin.received_through)
				.max(origin.snapshot_covered_through)
				.max(origin.segment_received_through),
		)
		.map_err(|_| StateError::Configuration)?;
		let applied = i64::try_from(origin.applied_through.max(origin.snapshot_applied_through).max(origin.segment_applied_through))
			.map_err(|_| StateError::Configuration)?;
		if applied > received {
			return Err(StateError::Peer("SNAPSHOT_COVERAGE_BOUNDS"));
		}
		tx.execute("INSERT INTO hydra.peer_snapshot_frontier(generation,producer_site,epoch,covered_through,applied_through,snapshot_id,operation_id) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",&[&candidate.generation,&producer,&epoch,&received,&applied,&snapshot,&candidate.operation]).await?;
		let exact:bool=tx.query_one("SELECT covered_through=$4 AND applied_through=$5 AND snapshot_id=$6 AND operation_id=$7 FROM hydra.peer_snapshot_frontier WHERE generation=$1 AND producer_site=$2 AND epoch=$3",&[&candidate.generation,&producer,&epoch,&received,&applied,&snapshot,&candidate.operation]).await?.get(0);
		if !exact {
			return Err(StateError::Peer("SNAPSHOT_COVERAGE_EQUIVOCATION"));
		}
		if let Some(raw) = tx
			.query_opt(
				"SELECT remote_epoch,received_seq,applied_seq FROM peer_state WHERE remote_site_id=$1 FOR UPDATE",
				&[&producer],
			)
			.await?
		{
			if let Some(old) = raw.get::<_, Option<Uuid>>(0)
				&& old != epoch
			{
				tx.execute("INSERT INTO hydra.raw_peer_frontier_history(generation,producer_site,epoch,received_through,applied_through) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",&[&candidate.generation,&producer,&old,&raw.get::<_,i64>(1),&raw.get::<_,i64>(2)]).await?;
				tx.execute(
					"UPDATE peer_state SET remote_epoch=$2,received_seq=0,applied_seq=0 WHERE remote_site_id=$1",
					&[&producer, &epoch],
				)
				.await?;
			} else if raw.get::<_, Option<Uuid>>(0).is_none() {
				tx.execute("UPDATE peer_state SET remote_epoch=$2 WHERE remote_site_id=$1", &[&producer, &epoch])
					.await?;
			}
		}
		tx.execute("INSERT INTO hydra.peer_transport_segment(generation,producer_site,epoch,checkpoint_base,received_through,applied_through) VALUES($1,$2,$3,$4,$4,$5) ON CONFLICT DO NOTHING",&[&candidate.generation,&producer,&epoch,&received,&applied]).await?;
	}
	tx.commit().await?;
	if let Some(clock) = manifest.hlc_watermark.as_ref() {
		p::clock::observe(clock)
	}
	Ok(())
}
pub async fn checkpoint<C: tokio_postgres::GenericClient + Sync>(db: &C, producer: Uuid, epoch: Uuid) -> Result<Option<p::CheckpointFrontier>> {
	let row=db.query_opt("SELECT f.covered_through,f.applied_through,t.received_through,t.applied_through,f.generation,m.manifest_bytes FROM hydra.peer_snapshot_frontier f JOIN hydra.peer_transport_segment t USING(generation,producer_site,epoch) JOIN hydra.snapshot_manifest m ON m.id=f.snapshot_id WHERE f.generation=current_setting('hydra.projection_generation')::bigint AND f.producer_site=$1 AND f.epoch=$2",&[&producer,&epoch]).await?;
	row.map(|r| {
		let manifest = p::SnapshotManifest::decode(r.get::<_, Vec<u8>>(5).as_slice()).map_err(|_| StateError::Configuration)?;
		Ok(p::CheckpointFrontier {
			snapshot_received_through: r.get::<_, i64>(0) as u64,
			snapshot_applied_through: r.get::<_, i64>(1) as u64,
			segment_received_through: r.get::<_, i64>(2) as u64,
			segment_applied_through: r.get::<_, i64>(3) as u64,
			projection_generation: r.get::<_, i64>(4) as u64,
			manifest_sha256: manifest.manifest_sha256,
		})
	})
	.transpose()
}
