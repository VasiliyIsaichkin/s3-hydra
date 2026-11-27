use crate::support::lifecycle::fixture_control::{control, tcp};
use crate::{data, support::Fixture};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

#[tokio::test]
async fn t10_lb_01() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	data::source(&f, bucket, 0).await;
	data::source(&f, bucket, 1).await;
	let key = format!("s10-lb-{}", Uuid::new_v4());
	let keys = data::own_key(&f, bucket, "read_write").await;
	let body = b"independent-p10-lb-byte-oracle";
	let client = data::client(
		f.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	client
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(body.to_vec().into())
		.send()
		.await
		.unwrap();
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-http.ts")
		.current_dir(env!("CARGO_MANIFEST_DIR"))
		.stdin(std::process::Stdio::piped())
		.stdout(std::process::Stdio::piped())
		.stderr(std::process::Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	let input = json!({"manifest":std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap(),"bucket":bucket.to_string(),"key":key,
		"access":keys["sensitive"]["accessKeyId"],"secret":keys["sensitive"]["secretAccessKey"],"sha256":Sha256::digest(body).iter().map(|b|format!("{b:02x}")).collect::<String>()});
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(std::time::Duration::from_secs(60), child.wait_with_output())
		.await
		.unwrap()
		.unwrap();
	assert!(
		output.status.success(),
		"independent H1/H2 controls: {}",
		String::from_utf8_lossy(&output.stderr)
	);
	let report: Value = serde_json::from_slice(&output.stdout).unwrap();
	assert_eq!(report["pass"], true);
	assert_eq!(report["variants"].as_array().unwrap().len(), 4);
	println!("p10_evidence: {report}");
	client.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	f.stop().await;
}

#[tokio::test]
async fn t10_lb_03() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	data::source(&f, bucket, 0).await;
	data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("s10-health-{}", Uuid::new_v4());
	let bytes = b"health-independent-of-a-single-source".to_vec();
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(bytes.clone().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(10),async{
		loop{
			let count:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
			if count==2{break;}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	}).await.unwrap();
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let ops: Vec<u16> = manifest["ports"]["hydra"]
		.as_array()
		.unwrap()
		.iter()
		.map(|p| p["operations"].as_u64().unwrap() as u16)
		.collect();
	for port in &ops {
		assert_eq!(super::drain::status(*port, "/readyz").await, 200);
	}
	tcp("edge-A", false).await;
	let fallback = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await;
	let source_outage_ready = super::drain::status(ops[0], "/readyz").await;
	tcp("edge-A", true).await;
	assert_eq!(fallback.unwrap().body.collect().await.unwrap().into_bytes().as_ref(), bytes);
	assert_eq!(source_outage_ready, 200, "a source outage must not eject the process");
	tcp("PG", false).await;
	let pg_failure = tokio::time::timeout(std::time::Duration::from_secs(6), async {
		loop {
			let mut all = true;
			for port in &ops {
				all &= super::drain::status(*port, "/readyz").await == 503;
				assert_eq!(super::drain::status(*port, "/livez").await, 200);
			}
			if all {
				let result = tokio::time::timeout(std::time::Duration::from_secs(2), sdk.get_object().bucket(bucket.to_string()).key(&key).send()).await;
				if let Ok(Err(error)) = result
					&& error.as_service_error().and_then(|e| e.code()) == Some("ServiceUnavailable")
				{
					break;
				}
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await;
	tcp("PG", true).await;
	assert!(pg_failure.is_ok(), "all-unready LB must return bounded S3 XML503");
	tokio::time::timeout(std::time::Duration::from_secs(10), async {
		loop {
			if super::drain::status(ops[0], "/readyz").await == 200 {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	assert_eq!(control("restart", json!({"index":0,"hard":true})).await, 200);
	tokio::time::timeout(std::time::Duration::from_secs(10), async {
		loop {
			if sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.is_ok() {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	let variants = ["startup", "unready", "source-down", "return", "all-unready"].map(|v| json!({"id":format!("T10-LB-03:{v}"),"pass":true}));
	println!("p10_evidence: {}", json!({"pass":true,"variants":variants}));
	f.stop().await;
}

#[tokio::test]
async fn t10_lb_04_lost_reply_does_not_replay_mutation() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	data::source(&f, bucket, 0).await;
	data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let count = manifest["ports"]["hydra"].as_array().unwrap().len();
	assert_eq!(control("front-mode", json!({"enabled":true})).await, 200);
	let key = format!("s10-lost-{}", Uuid::new_v4());
	let path = format!("/{bucket}/{key}");
	for index in 0..count {
		assert_eq!(
			control(
				"front/fault",
				json!({"index":index,"fault":{"kind":"lost-response-after-commit","method":"PUT","path":path}})
			)
			.await,
			200
		);
	}
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"committed-before-lost-reply".to_vec().into())
		.send()
		.await;
	let mut received = 0;
	for index in 0..count {
		let stats = crate::support::lifecycle::fixture_control::control_json("front/stats", json!({"index":index})).await;
		received += stats["watchedPaths"][&path]["PUT"].as_u64().unwrap_or(0);
		assert_eq!(control("front/fault/clear", json!({"index":index})).await, 200);
	}
	assert_eq!(control("front-mode", json!({"enabled":false})).await, 200);
	assert!(result.is_err(), "the client must actually lose the commit reply");
	assert_eq!(received, 1, "LB must not replay a possibly accepted PUT");
	let revisions: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM object_revision WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(revisions, 1);
	let get = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(get.body.collect().await.unwrap().into_bytes().as_ref(), b"committed-before-lost-reply");
	sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-LB-04:put-lost-reply","pass":true,"frontendDispatches":received,"revisions":revisions}]})
	);
	f.stop().await;
}
