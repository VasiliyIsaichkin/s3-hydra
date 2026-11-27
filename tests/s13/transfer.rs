use super::support::Database;
use prost::Message;
use s3_hydra::{
	recovery::snapshot::{
		self, ExportRequest, Limits,
		import::{Import, ImportRequest},
	},
	state::StateError,
};
use uuid::Uuid;
pub(super) async fn fixture() -> (Database, s3_hydra::replication::SnapshotManifest, ImportRequest) {
	let (db, _, _, profile, _) = super::cache::setup().await;
	let mut conn = db.pool.get().await.unwrap();
	let tx = conn.transaction().await.unwrap();
	s3_hydra::replication::config::capture(&tx, &db.keyring, "credentials", profile, Uuid::new_v4())
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(conn);
	let manifest = snapshot::export(
		&db.pool,
		&ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Limits {
				chunk_bytes: 1024,
				..Default::default()
			},
		},
	)
	.await
	.unwrap();
	let request = ImportRequest {
		context: s3_hydra::replication::journal::Context {
			site: db.secondary,
			..db.context
		},
		donor: db.context.site,
		operation: Uuid::new_v4(),
		worker: Uuid::new_v4(),
		limits: Limits::default(),
	};
	(db, manifest, request)
}
#[tokio::test]
async fn p13_snapshot_grant_is_bound_to_recipient_operation_and_manifest() {
	use snapshot::grant;
	let (db, manifest, request) = fixture().await;
	let id = Uuid::from_slice(&manifest.snapshot_id).unwrap();
	assert!(
		grant::authorize(&db.pool, db.context, db.secondary, Uuid::new_v4(), request.operation, id)
			.await
			.is_err()
	);
	let ticket = grant::issue(&db.pool, db.context, id, request.operation, db.secondary, 1).await.unwrap();
	assert_eq!(
		grant::issue(&db.pool, db.context, id, request.operation, db.secondary, 1).await.unwrap(),
		ticket
	);
	assert_eq!(
		grant::authorize(&db.pool, db.context, db.secondary, ticket, request.operation, id)
			.await
			.unwrap(),
		manifest
	);
	for (caller, op, snap) in [
		(Uuid::new_v4(), request.operation, id),
		(db.secondary, Uuid::new_v4(), id),
		(db.secondary, request.operation, Uuid::new_v4()),
	] {
		assert!(grant::authorize(&db.pool, db.context, caller, ticket, op, snap).await.is_err());
	}
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE hydra.snapshot_grant SET revoked=true WHERE id=$1", &[&ticket])
		.await
		.unwrap();
	assert!(
		grant::authorize(&db.pool, db.context, db.secondary, ticket, request.operation, id)
			.await
			.is_err()
	);
}
#[test]
fn p13_snapshot_codec_bounds_repeated_fields_before_prost_allocations() {
	use s3_hydra::replication::{self as p, codec::Bounds};
	let mut bytes = Vec::new();
	for _ in 0..1001 {
		bytes.extend_from_slice(&[26, 1, 1]);
	}
	assert!(p::SnapshotChunk::preflight(&bytes).is_err(), "1001 record payloads must fail before decode");
	assert_eq!(
		p::SnapshotChunk::preflight(&vec![0; 512 * 1024 + 1]).unwrap_err().0,
		"MESSAGE_SIZE_LIMIT",
		"512 KiB is enforced before parsing or allocating nested records"
	);
	assert_eq!(p::wire::PROTOCOL_VERSION, 3, "live P13 recovery requires protocol3");
}
#[tokio::test]
async fn p13_import_is_resumable_ordered_and_inert_until_verified() {
	let (db, manifest, request) = fixture().await;
	let import = Import::begin(&db.pool, &request, &manifest).await.expect("P13 durable import required");
	let source = Uuid::from_slice(&manifest.snapshot_id).unwrap();
	assert!(manifest.total_chunks > 1);
	let first = snapshot::read_chunk(&db.pool, source, 0).await.unwrap().unwrap();
	let second = snapshot::read_chunk(&db.pool, source, 1).await.unwrap().unwrap();
	assert_eq!(
		import.accept(&db.pool, &second).await.unwrap_err(),
		StateError::Peer("SNAPSHOT_CHUNK_OUT_OF_ORDER")
	);
	let mut corrupt = first.clone();
	corrupt.record_payloads[0][0] ^= 1;
	assert!(import.accept(&db.pool, &corrupt).await.is_err());
	assert_eq!(import.accept(&db.pool, &first).await.unwrap(), 1);
	assert_eq!(import.accept(&db.pool, &first).await.unwrap(), 1, "lost ACK must not consume bytes twice");
	let counts = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT received_records,received_metadata_bytes FROM hydra.snapshot_import_state WHERE id=$1",
			&[&import.id],
		)
		.await
		.unwrap();
	assert_eq!(counts.get::<_, i64>(0), first.record_payloads.len() as i64);
	assert_eq!(
		counts.get::<_, i64>(1),
		first.record_payloads.iter().chain(&first.header_payloads).map(|b| b.len() as i64).sum::<i64>()
	);
	assert!(import.finish(&db.pool, &db.keyring).await.is_err(), "partial snapshot cannot be verified");
	let again = Import::begin(&db.pool, &request, &manifest).await.unwrap();
	assert_eq!(again.id, import.id);
	assert_eq!(again.token, import.token);
	for n in 1..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, source, n).await.unwrap().unwrap();
		again.accept(&db.pool, &chunk).await.unwrap();
	}
	again.finish(&db.pool, &db.keyring).await.unwrap();
	again.finish(&db.pool, &db.keyring).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.projection_generation(), Some(1));
	let state: String = c
		.query_one("SELECT lifecycle FROM hydra.snapshot_manifest WHERE id=$1", &[&import.id])
		.await
		.unwrap()
		.get(0);
	assert_eq!(state, "complete");
	let raw: Vec<u8> = c
		.query_one(
			"SELECT canonical_bytes FROM hydra.snapshot_chunk WHERE snapshot_id=$1 AND number=0",
			&[&import.id],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(raw, first.encode_to_vec());
}
#[tokio::test]
async fn p13_import_rejects_wrong_installation_donor_and_old_owner() {
	let (db, manifest, mut request) = fixture().await;
	request.context.installation = Uuid::new_v4();
	assert!(Import::begin(&db.pool, &request, &manifest).await.is_err());
	request.context.installation = db.context.installation;
	request.donor = Uuid::new_v4();
	assert!(Import::begin(&db.pool, &request, &manifest).await.is_err());
	request.donor = db.context.site;
	let old = Import::begin(&db.pool, &request, &manifest).await.unwrap();
	assert!(Import::claim(&db.pool, old.id, Uuid::new_v4()).await.is_err(), "live owner cannot be replaced");
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE hydra.snapshot_manifest SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
			&[&old.id],
		)
		.await
		.unwrap();
	let new = Import::claim(&db.pool, old.id, Uuid::new_v4()).await.unwrap();
	assert!(new.token > old.token);
	let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), 0)
		.await
		.unwrap()
		.unwrap();
	assert!(old.accept(&db.pool, &chunk).await.is_err());
	new.accept(&db.pool, &chunk).await.unwrap();
}
