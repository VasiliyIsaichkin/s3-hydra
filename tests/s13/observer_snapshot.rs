use super::cache;
use prost::Message;
use s3_hydra::{
	recovery::{
		merge,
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
async fn p13_snapshot_restores_a_missing_observer_baseline_and_excluded_keys() {
	baseline(false, 1).await;
}
#[tokio::test]
async fn p13_snapshot_preserves_an_existing_local_observer_baseline() {
	baseline(true, 1).await;
}

#[tokio::test]
async fn p13_observer_snapshot_uses_bounded_pages_instead_of_per_key_round_trips() {
	baseline(false, 1000).await;
}

async fn baseline(preserve_local: bool, count: i32) {
	let (db, _service, bucket, _profile, sources) = cache::setup().await;
	let source = sources[0].id;
	let credential = sources[0].credential;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("UPDATE bucket_source SET observe_external=true,mode_epoch=4 WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	tx.execute("INSERT INTO observation_checkpoint(source_id,binding_id,config_generation,credential_generation,scan_id,baseline,mode_epoch,baseline_epoch,next_run_at) SELECT b.source_id,b.id,17,$2,gen_random_uuid(),'{\"schemaVersion\":1,\"reference\":\"donor\"}',4,4,clock_timestamp()+interval '24 hours' FROM bucket_source b WHERE b.bucket_id=$1", &[&bucket,&credential]).await.unwrap();
	let key = "не импортировать +%/商品.jpg".as_bytes();
	tx.execute("INSERT INTO observed_object(source_id,key_bytes,observation_generation,observed_from,observed_until,origin_time_kind,candidate_state) VALUES($1,$2,4,clock_timestamp(),clock_timestamp(),'native','baseline')", &[&source,&key]).await.unwrap();
	tx.execute("INSERT INTO observed_object(source_id,key_bytes,observation_generation,observed_from,observed_until,origin_time_kind,candidate_state) SELECT $1,convert_to('baseline-'||n,'UTF8'),4,clock_timestamp(),clock_timestamp(),'native','baseline' FROM generate_series(1,$2::integer-1) n", &[&source,&count]).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let stats = "SELECT COALESCE(sum(calls),0)::bigint FROM public.pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND userid=(SELECT oid FROM pg_roles WHERE rolname=current_user)";
	let before: i64 = db.pool.get().await.unwrap().query_one(stats, &[]).await.unwrap().get(0);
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
	let after: i64 = db.pool.get().await.unwrap().query_one(stats, &[]).await.unwrap().get(0);
	if count > 1 {
		eprintln!("P13_OBSERVER_EXPORT_STATEMENTS {}", after - before);
		assert!(after - before <= 500, "observer export must use bounded pages, actual {}", after - before);
	}
	let import = Import::begin(
		&db.pool,
		&ImportRequest {
			context: journal::Context {
				site: db.secondary,
				..db.context
			},
			donor: db.context.site,
			operation: Uuid::new_v4(),
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	let mut kinds = std::collections::BTreeSet::new();
	for n in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
			.await
			.unwrap()
			.unwrap();
		for (header, raw) in chunk.header_payloads.iter().zip(&chunk.record_payloads) {
			let h = p::SnapshotRecordHeader::decode(header.as_slice()).unwrap();
			kinds.insert(h.record_type);
			if h.record_type == 13 {
				let value: serde_json::Value = serde_json::from_slice(raw).unwrap();
				assert!(value["row"].get("lease_owner").is_none());
				assert!(value["row"].get("requested_operation").is_none());
			}
		}
		import.accept(&db.pool, &chunk).await.unwrap();
	}
	assert!(
		kinds.contains(&13) && kinds.contains(&14),
		"the snapshot must carry observation reference and excluded keys independently of logical objects"
	);
	import.finish(&db.pool, &db.keyring).await.unwrap();
	let candidate = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	let scoped = candidate.pool(&db.pool);
	let c = scoped.get().await.unwrap();
	c.execute("DELETE FROM observed_object WHERE source_id=$1", &[&source]).await.unwrap();
	if preserve_local {
		c.execute(
			"UPDATE observation_checkpoint SET baseline='{\"schemaVersion\":1,\"reference\":\"local\"}' WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
		c.execute("INSERT INTO observed_object(source_id,key_bytes,observation_generation,observed_from,observed_until,origin_time_kind,candidate_state) VALUES($1,$2,4,clock_timestamp(),clock_timestamp(),'native','baseline')", &[&source,&b"local-reference.jpg".as_slice()]).await.unwrap();
	} else {
		c.execute("DELETE FROM observation_checkpoint WHERE source_id=$1", &[&source]).await.unwrap();
	}
	drop(c);
	let before: i64 = db.pool.get().await.unwrap().query_one(stats, &[]).await.unwrap().get(0);
	merge::prepare(&db.pool, db.context, &db.keyring, &candidate, import.id).await.unwrap();
	let after: i64 = db.pool.get().await.unwrap().query_one(stats, &[]).await.unwrap().get(0);
	if count > 1 {
		eprintln!("P13_OBSERVER_RESTORE_STATEMENTS {}", after - before);
		assert!(after - before <= 500, "observer restore must use bounded pages, actual {}", after - before);
	}
	let c = scoped.get().await.unwrap();
	let row = c
		.query_one(
			"SELECT baseline->>'reference',baseline_epoch,lease_owner,requested_operation FROM observation_checkpoint WHERE source_id=$1",
			&[&source],
		)
		.await
		.expect("a verified donor reference must be available before the controlled rescan");
	assert_eq!(row.get::<_, String>(0), if preserve_local { "local" } else { "donor" });
	assert_eq!(row.get::<_, i64>(1), 4);
	assert_eq!(row.get::<_, Option<Uuid>>(2), None);
	assert_eq!(row.get::<_, Option<Uuid>>(3), None);
	assert_eq!(
		c.query_one(
			"SELECT EXISTS(SELECT 1 FROM observed_object WHERE source_id=$1 AND key_bytes=$2 AND candidate_state='baseline')",
			&[&source, &key]
		)
		.await
		.unwrap()
		.get::<_, bool>(0),
		!preserve_local
	);
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT baseline->>'reference' FROM observation_checkpoint WHERE source_id=$1", &[&source])
			.await
			.unwrap()
			.get::<_, String>(0),
		"donor",
		"shadow preparation must not rewrite the active reference"
	);
}
