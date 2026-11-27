use s3_hydra::{
	recovery::{
		frontier, merge,
		snapshot::{
			self, ExportRequest, Limits,
			import::{Import, ImportRequest},
		},
	},
	replication::{self as p, journal},
	state::projection::Candidate,
};
use uuid::Uuid;
#[tokio::test]
async fn p13_snapshot_checkpoint_does_not_invent_raw_received_or_applied_bytes() {
	let (db, _, bucket, _, _) = super::cache::setup().await;
	let peer = super::pair::Peer::fresh(&db).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::config::capture(&tx, &db.keyring, "buckets", bucket, Uuid::new_v4()).await.unwrap();
	for _ in 0..100 {
		let id = Uuid::new_v4();
		let (mut payload, clock) = db.payload(id);
		if let Some(p::event_payload::Record::CapabilityRequirement(v)) = payload.record.as_mut() {
			v.bucket_id = bucket.as_bytes().to_vec();
		}
		journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	while !journal::publish(&db.pool, 100).await.unwrap().is_empty() {}
	let epoch: Uuid = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT epoch FROM publication_state", &[])
		.await
		.unwrap()
		.get(0);
	let first = journal::pull(&db.pool, epoch, 0, 2, p::wire::MAX_MESSAGE - 16).await.unwrap();
	let Some(p::journal_result::Result::Batch(first)) = first.result else {
		panic!()
	};
	p::receive::accept(&peer.pool, peer.context, db.context.site, &first, std::time::Duration::from_secs(14 * 86400))
		.await
		.unwrap();
	let manifest = snapshot::export(
		&db.pool,
		&ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
	)
	.await
	.unwrap();
	let operation = Uuid::new_v4();
	let import = Import::begin(
		&peer.pool,
		&ImportRequest {
			context: peer.context,
			donor: db.context.site,
			operation,
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	for n in 0..manifest.total_chunks {
		import
			.accept(
				&peer.pool,
				&snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
					.await
					.unwrap()
					.unwrap(),
			)
			.await
			.unwrap();
	}
	import.finish(&peer.pool, &db.keyring).await.unwrap();
	let candidate = Candidate::begin(&peer.pool, 1, operation, Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&peer.pool).await.unwrap();
	merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, import.id).await.unwrap();
	frontier::install(&peer.pool, peer.context, &candidate, import.id)
		.await
		.expect("snapshot coverage must be separate from raw cursors");
	s3_hydra::recovery::overlay::activate(&peer.pool, peer.context, &db.keyring, &candidate)
		.await
		.unwrap();
	let mut c = peer.pool.get().await.unwrap();
	let row = c
		.query_one("SELECT received_seq,applied_seq FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
		.await
		.unwrap();
	assert_eq!((row.get::<_, i64>(0), row.get::<_, i64>(1)), (2, 0));
	let coverage: i64 = c
		.query_one(
			"SELECT covered_through FROM hydra.peer_snapshot_frontier WHERE generation=2 AND producer_site=$1 AND epoch=$2",
			&[&db.context.site, &epoch],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(coverage as u64, manifest.barrier_sequence);
	let receipt = c.transaction().await.unwrap();
	let positions = p::resolution_frontier::snapshot(&receipt, peer.context).await.unwrap();
	assert_eq!(
		positions.iter().find(|p| p.site_id == db.context.site.as_bytes()).unwrap().sequence,
		manifest.barrier_sequence,
		"logical resolution receipts must include applied snapshot coverage without inventing raw envelopes"
	);
	receipt
		.execute("DELETE FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
		.await
		.unwrap();
	let orphaned = p::resolution_frontier::snapshot(&receipt, peer.context).await.unwrap();
	assert_eq!(
		orphaned.iter().find(|p| p.site_id == db.context.site.as_bytes()).unwrap().sequence,
		manifest.barrier_sequence,
		"historical applied coverage survives a missing live peer row"
	);
	receipt.rollback().await.unwrap();
	drop(c);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let action = Uuid::new_v4();
	let (mut payload, clock) = db.payload(action);
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = payload.record.as_mut() {
		v.bucket_id = bucket.as_bytes().to_vec();
		v.capability = "range_tail".into();
	}
	journal::append(&tx, db.context, action, action, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let tail = journal::pull(&db.pool, epoch, manifest.barrier_sequence, 100, p::wire::MAX_MESSAGE - 16)
		.await
		.unwrap();
	let Some(p::journal_result::Result::Batch(tail)) = tail.result else {
		panic!()
	};
	let ack = p::receive::accept(&peer.pool, peer.context, db.context.site, &tail, std::time::Duration::from_secs(14 * 86400))
		.await
		.unwrap();
	let Some(p::batch_result::Result::Ack(ack)) = ack.result else {
		panic!("checkpoint continuation must accept the next actual envelope without inventing the covered raw gap")
	};
	assert_eq!(ack.durable_received_through, 2);
	assert!(p::apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap() >= 1);
	let c = peer.pool.get().await.unwrap();
	let row = c
		.query_one(
			"SELECT received_through,applied_through FROM hydra.peer_transport_segment WHERE generation=2 AND producer_site=$1 AND epoch=$2",
			&[&db.context.site, &epoch],
		)
		.await
		.unwrap();
	assert_eq!(
		(row.get::<_, i64>(0), row.get::<_, i64>(1)),
		(manifest.barrier_sequence as i64 + 1, manifest.barrier_sequence as i64 + 1)
	);
	assert_eq!(
		c.query_one("SELECT received_seq FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, i64>(0),
		2
	);
	drop(c);
	let next = snapshot::export(
		&peer.pool,
		&ExportRequest {
			context: peer.context,
			operation: Uuid::new_v4(),
			recipient: db.context.site,
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
	)
	.await
	.unwrap();
	let local = Uuid::from_slice(&next.snapshot_id).unwrap();
	let count: i64 = peer
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM hydra.snapshot_record_index WHERE snapshot_id=$1 AND producer_site=$2 AND record_type=1",
			&[&local, &db.context.site],
		)
		.await
		.unwrap()
		.get(0);
	assert!(count >= 100, "forwarding an imported snapshot must retain the original semantic history");
}
