use super::{ExportRequest, events, seal, store::Writer};
use crate::{
	replication::{SnapshotManifest, SnapshotOriginCoverage},
	state::{Result, StateError, database::Pool},
};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) async fn view(reader: &Transaction<'_>, pool: &Pool, request: &ExportRequest, generation: i64) -> Result<SnapshotManifest> {
	if request.limits.staging_bytes < 1 || request.limits.chunk_bytes < 1024 || request.limits.chunk_bytes > 524288 || request.limits.export_timeout.is_zero() {
		return Err(StateError::Configuration);
	}
	let r = reader
		.query_one(
			"SELECT epoch,last_sequence::bigint,(extract(epoch FROM transaction_timestamp())*1000000)::bigint FROM publication_state WHERE singleton",
			&[],
		)
		.await?;
	let epoch: Uuid = r.get(0);
	let barrier: i64 = r.get(1);
	let writer = Writer::begin(pool, request, epoch, barrier, generation).await?;
	let result=async {
		let mut coverage=vec![SnapshotOriginCoverage {producer_site_id:request.context.site.as_bytes().to_vec(),journal_epoch:epoch.as_bytes().to_vec(),published_through:barrier as u64,received_through:0,applied_through:barrier as u64,..Default::default()}];
		for row in reader.query("SELECT p.remote_site_id,p.remote_epoch,p.received_seq::bigint,p.applied_seq::bigint,COALESCE(f.covered_through,0),COALESCE(f.applied_through,0),COALESCE(t.received_through,0),COALESCE(t.applied_through,0) FROM peer_state p LEFT JOIN hydra.peer_snapshot_frontier f ON f.generation=$1 AND f.producer_site=p.remote_site_id AND f.epoch=p.remote_epoch LEFT JOIN hydra.peer_transport_segment t ON t.generation=f.generation AND t.producer_site=f.producer_site AND t.epoch=f.epoch WHERE p.remote_epoch IS NOT NULL ORDER BY p.remote_site_id LIMIT 33",&[&generation]).await? {
			coverage.push(SnapshotOriginCoverage {producer_site_id:row.get::<_,Uuid>(0).as_bytes().to_vec(),journal_epoch:row.get::<_,Uuid>(1).as_bytes().to_vec(),published_through:0,received_through:row.get::<_,i64>(2) as u64,applied_through:row.get::<_,i64>(3) as u64,snapshot_covered_through:row.get::<_,i64>(4) as u64,snapshot_applied_through:row.get::<_,i64>(5) as u64,segment_received_through:row.get::<_,i64>(6) as u64,segment_applied_through:row.get::<_,i64>(7) as u64});
		}
		let bases=events::bases(reader,&writer,request.context.site).await?;
		events::topology(reader,&writer,request,epoch).await?;
		events::journal(reader,&writer,epoch,false).await?;
		events::journal(reader,&writer,epoch,true).await?;
		super::control::capture(reader,&writer,request,epoch).await?;
		super::native::capture(reader,&writer,request,epoch).await?;
		let manifest=SnapshotManifest {snapshot_id:writer.id.as_bytes().to_vec(),source_site_id:request.context.site.as_bytes().to_vec(),installation_id:request.context.installation.as_bytes().to_vec(),journal_epoch:epoch.as_bytes().to_vec(),barrier_sequence:barrier as u64,schema_version:3,format_version:2,min_reader_version:3,source_generation:generation as u64,exported_at_us:r.get(2),origin_coverage:coverage,..Default::default()};
		seal::chunks(reader,&writer,request,manifest,&bases).await
	}.await;
	if let Err(error) = &result {
		let reason = match error {
			StateError::Peer(reason) => *reason,
			_ => "SNAPSHOT_EXPORT_FAILED",
		};
		let _ = writer.fail(reason).await;
	}
	result
}
