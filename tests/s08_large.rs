#![deny(unsafe_code)]
use support::lifecycle::fixture_control as control;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::{
	process::Stdio,
	time::{Duration, Instant},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use uuid::Uuid;

#[tokio::test]
async fn t08_large_actual_six_gib_parallel_parts_repair_and_failover() {
	Box::pin(large()).await;
}

async fn child(input: &Value, deadline: tokio::time::Instant) -> Value {
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/multipart-large.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let result = tokio::time::timeout_at(deadline, child.wait_with_output())
		.await
		.expect("90min large case deadline")
		.unwrap();
	let report: Value = serde_json::from_slice(&result.stdout).expect("sanitized large phase JSON");
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(manifest["runId"].as_str().unwrap())
		.join(format!("p08-large-phase-{}.json", input["phase"].as_str().unwrap()));
	std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
	assert!(
		result.status.success() && report["status"] == "PASS",
		"large child failed; see p08-large-progress.json"
	);
	assert_eq!(report["resources"]["complete"], true, "missing resource samples cannot pass large gate");
	report
}
async fn wal(f: &support::Fixture) -> Value {
	let db = f.state.pool.get().await.unwrap();
	let row = db.query_one("SELECT wal_records,wal_fpi,wal_bytes::text FROM pg_stat_wal", &[]).await.unwrap();
	let database = db
		.query_one(
			"SELECT xact_commit,xact_rollback,blks_read,blks_hit,temp_bytes,pg_database_size(current_database()) FROM pg_stat_database WHERE datname=current_database()",
			&[],
		)
		.await
		.unwrap();
	json!({"walRecords":row.get::<_,i64>(0),"walFullPageImages":row.get::<_,i64>(1),"walBytes":row.get::<_,String>(2),"commits":database.get::<_,i64>(0),"rollbacks":database.get::<_,i64>(1),"blocksRead":database.get::<_,i64>(2),"blocksHit":database.get::<_,i64>(3),"tempBytes":database.get::<_,i64>(4),"databaseBytes":database.get::<_,i64>(5)})
}
async fn large() {
	let started = Instant::now();
	let deadline = tokio::time::Instant::now() + Duration::from_secs(5400);
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	for (source, native) in &sources {
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), *source, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native,
			journal: &journal,
			evidence: Vec::new(),
		};
		probe.safety().await.unwrap();
		probe.complete_if_none_match().await.unwrap();
		probe.cleanup().await.unwrap();
		let supported: String = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT state FROM capability_evidence WHERE source_id=$1 AND operation='CompleteMultipartUpload' AND feature='if_none_match'",
				&[source],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(
			supported, "supported",
			"large repair needs actual Complete condition controls before data upload"
		);
	}
	let keys = data::own_key(&f, bucket, "read_write").await;
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let key = format!("t08-large-{}", Uuid::new_v4());
	let sdk = data::lb_client(&f, &keys, bucket);
	let logical_upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let logical_id = Uuid::parse_str(&logical_upload).unwrap();
	let native_b: String = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT native_upload_id FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&logical_id, &sources[1].0],
		)
		.await
		.unwrap()
		.get(0);
	let mut input = json!({"phase":"upload","runId":manifest["runId"],"bucket":bucket,"key":key,"uploadId":logical_upload,"sourceBUploadId":native_b,"seed":808,"access":keys["sensitive"]["accessKeyId"],"secret":keys["sensitive"]["secretAccessKey"],"sourceAccess":std::env::var("HYDRA_DATA_SOURCE_ACCESS").unwrap(),"sourceSecret":std::env::var("HYDRA_DATA_SOURCE_SECRET").unwrap()});
	let mut watcher = tokio::process::Command::new("bun")
		.arg("tools/lab/large-resource-watch.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::null())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	watcher
		.stdin
		.as_mut()
		.unwrap()
		.write_all(format!("{}\n", manifest["runId"].as_str().unwrap()).as_bytes())
		.await
		.unwrap();
	let mut watch_output = BufReader::new(watcher.stdout.take().unwrap());
	let mut ready = String::new();
	// Windows ownership checks and the first Docker/metrics sample precede ready.
	// Their measured 26s startup must fit inside the unchanged whole-case budget.
	tokio::time::timeout_at(
		deadline.min(tokio::time::Instant::now() + Duration::from_secs(60)),
		watch_output.read_line(&mut ready),
	)
	.await
	.unwrap()
	.unwrap();
	assert_eq!(
		serde_json::from_str::<Value>(&ready).unwrap()["ready"],
		true,
		"whole-case resource watcher must be ready before body upload"
	);
	let counters_before = json!({"A":control::control_json("stats",json!({"route":"A"})).await,"B":control::control_json("stats",json!({"route":"B"})).await});
	let wal_before = wal(&f).await;
	let upload = child(&input, deadline).await;
	assert_eq!(upload["bytes"], 6442450944_u64);
	assert_eq!(upload["parts"], 768);
	let upload_id = Uuid::parse_str(upload["uploadId"].as_str().unwrap()).unwrap();
	let recovery = Instant::now();
	tokio::time::timeout_at(deadline,async{loop {
		let ready:bool=f.state.pool.get().await.unwrap().query_one("SELECT u.state='completed' AND (SELECT count(*) FROM replica_state r WHERE r.revision_id=u.result_revision_id AND r.state='verified')=2 AND NOT EXISTS(SELECT 1 FROM repair_job j WHERE j.revision_id=u.result_revision_id AND j.state<>'complete') FROM multipart_upload u WHERE u.logical_upload_id=$1",&[&upload_id]).await.unwrap().get(0);
		if ready{break;}tokio::time::sleep(Duration::from_millis(250)).await;
	}}).await.expect("repair must finish within large case deadline");
	let recovery_ms = recovery.elapsed().as_millis() as u64;
	input["phase"] = json!("verify");
	input["expectedSha"] = upload["expectedSha"].clone();
	let verify = child(&input, deadline).await;
	let row = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT r.bytes_count,r.sha256 FROM multipart_upload u JOIN object_revision r ON r.id=u.result_revision_id WHERE u.logical_upload_id=$1",
			&[&upload_id],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, i64>(0), 6442450944);
	assert_eq!(
		row.get::<_, Vec<u8>>(1).iter().map(|b| format!("{b:02x}")).collect::<String>(),
		upload["expectedSha"].as_str().unwrap()
	);
	let counters_after = json!({"A":control::control_json("stats",json!({"route":"A"})).await,"B":control::control_json("stats",json!({"route":"B"})).await});
	let wal_after = wal(&f).await;
	let sdk = data::lb_client(&f, &keys, bucket);
	sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	tokio::time::timeout_at(deadline,async{loop{
		let clean:bool=f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM operation WHERE bucket_id=$1 AND state NOT IN ('converged','failed')) AND NOT EXISTS(SELECT 1 FROM multipart_source WHERE upload_id=$2 AND state NOT IN ('completed','aborted','rejected'))",&[&bucket,&upload_id]).await.unwrap().get(0);
		if clean{break;}tokio::time::sleep(Duration::from_millis(100)).await;
	}}).await.expect("large object cleanup must settle");
	for (_, native) in &sources {
		let error = native
			.client
			.head_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap_err();
		assert_eq!(error.code(), Some("NotFound"));
		let uploads = native
			.client
			.list_multipart_uploads()
			.bucket(&native.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap();
		assert!(
			!uploads.uploads().iter().any(|u| u.key() == Some(key.as_str())),
			"all exact own native MPU IDs must actually be absent"
		);
	}
	let cleanup=f.state.pool.get().await.unwrap().query_one("SELECT cleanup_state,(SELECT count(*) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state='indeterminate'),(SELECT count(*) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state='indeterminate' AND (n.source_id<>$2 OR w.part_number<753)) FROM multipart_upload WHERE logical_upload_id=$1",&[&upload_id,&sources[1].0]).await.unwrap();
	let unknown: i64 = cleanup.get(1);
	assert_eq!(
		cleanup.get::<_, i64>(2),
		0,
		"unknowns outside the explicitly injected B outage must fail the large case"
	);
	assert!(cleanup.get::<_, String>(0) == "clean" || (cleanup.get::<_, String>(0) == "pending" && unknown > 0));
	drop(watcher.stdin.take());
	let mut resource_json = String::new();
	let (watch_status, read) = tokio::time::timeout_at(deadline, async {
		tokio::join!(watcher.wait(), watch_output.read_to_string(&mut resource_json))
	})
	.await
	.unwrap();
	read.unwrap();
	assert!(watch_status.unwrap().success());
	let resources: Value = serde_json::from_str(&resource_json).unwrap();
	assert_eq!(resources["complete"], true, "repair interval is part of mandatory resource evidence");
	let report = json!({"status":"PASS","scope":"actual local six GiB; not production SLO","bytes":6442450944_u64,"seed":808,"resources":resources,"upload":upload,"verification":verify,"recoveryMs":recovery_ms,"totalMs":started.elapsed().as_millis() as u64,"nativeCountersBefore":counters_before,"nativeCountersAfter":counters_after,"pgBefore":wal_before,"pgAfter":wal_after,"ownedObjectCleanup":"verified absent in both sources","ownedNativeMultipartCleanup":"exact own Keys absent from ListMultipartUploads after recorded Abort receipts","durablePartUnknown":{"records":unknown,"sessionCleanupState":cleanup.get::<_,String>(0),"resolution":"injected B transport outcome remains unknown in PG; native absence and fixture deletion do not resolve that historical request"}});
	let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(manifest["runId"].as_str().unwrap());
	std::fs::write(directory.join("p08-large.json"), serde_json::to_vec_pretty(&report).unwrap()).unwrap();
	println!("actual large case: bytes=6442450944,parts=768,recovery_ms={recovery_ms}; independent full SHA256 rawA/rawB/HydraB PASS");
	f.stop().await;
}
