use crate::{
	data,
	support::{
		Fixture,
		lifecycle::{self, fixture_control::control},
	},
};
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

async fn setup(f: &Fixture) -> (Uuid, Value, String) {
	let bucket = f.bucket().await;
	data::source(f, bucket, 0).await;
	data::source(f, bucket, 1).await;
	let keys = data::own_key(f, bucket, "read_write").await;
	let key = format!("s10-stream-{}", Uuid::new_v4());
	data::lb_client(f, &keys, bucket)
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(vec![39u8; 2097152].into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(20),async{loop{
		let n:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if n==2{break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}}).await.unwrap();
	(bucket, keys, key)
}

struct StreamScenario {
	owner: usize,
	h2: bool,
	mode: &'static str,
	range: bool,
}

async fn run(bucket: Uuid, keys: &Value, key: &str, case: StreamScenario, ids: Vec<String>) -> std::process::Output {
	let StreamScenario { owner, h2, mode, range } = case;
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let input = json!({"runId":manifest["runId"],"bucket":bucket,"key":key,"access":keys["sensitive"]["accessKeyId"],"secret":keys["sensitive"]["secretAccessKey"],"token":std::env::var("HYDRA_S04_TOKEN").unwrap(),"owner":owner,"h2":h2,"mode":mode,"range":range,"ids":ids});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-drain-http.ts")
		.current_dir(env!("CARGO_MANIFEST_DIR"))
		.stdin(std::process::Stdio::piped())
		.stdout(std::process::Stdio::piped())
		.stderr(std::process::Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(60), child.wait_with_output())
		.await
		.unwrap()
		.unwrap()
}
fn checked(output: std::process::Output) {
	assert!(output.status.success(), "stream drain controls: {}", String::from_utf8_lossy(&output.stderr));
	let report: Value = serde_json::from_slice(&output.stdout).unwrap();
	assert_eq!(report["pass"], true);
	println!("p10_evidence: {report}");
}

#[tokio::test]
async fn t10_drain_streams_h1_h2_and_cancellation() {
	let f = Fixture::new().await;
	let (bucket, keys, key) = setup(&f).await;
	for owner in 0..2 {
		for h2 in [false, true] {
			let range = owner == 1 && h2;
			let mut ids = vec![format!("T10-DRAIN-01:owner{owner}-{}", if h2 { "h2" } else { "h1" })];
			if owner == 0 && !h2 {
				ids.push("T10-DRAIN-03:full".into());
			}
			if range {
				ids.push("T10-DRAIN-03:range".into());
			}
			checked(
				run(
					bucket,
					&keys,
					&key,
					StreamScenario {
						owner,
						h2,
						mode: "graceful",
						range,
					},
					ids,
				)
				.await,
			);
		}
	}
	checked(
		run(
			bucket,
			&keys,
			&key,
			StreamScenario {
				owner: 0,
				h2: false,
				mode: "cancel",
				range: false,
			},
			vec!["T10-DRAIN-03:cancel".into()],
		)
		.await,
	);
	data::lb_client(&f, &keys, bucket)
		.delete_object()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap();
	f.stop().await;
}

#[tokio::test]
async fn t10_drain_02_one_global_deadline() {
	let f = Fixture::new().await;
	let (bucket, keys, key) = setup(&f).await;
	lifecycle::control("stop").await;
	assert_eq!(
		control("configure-runtime", json!({"build":"debug","listPerSecond":1,"gracePeriodMs":1000})).await,
		200
	);
	lifecycle::control("restart").await;
	let first = run(
		bucket,
		&keys,
		&key,
		StreamScenario {
			owner: 0,
			h2: false,
			mode: "deadline",
			range: false,
		},
		vec!["T10-DRAIN-02:owner0-native-deadline".into()],
	)
	.await;
	let second = run(
		bucket,
		&keys,
		&key,
		StreamScenario {
			owner: 1,
			h2: true,
			mode: "deadline",
			range: false,
		},
		vec!["T10-DRAIN-02:owner1-native-deadline".into()],
	)
	.await;
	lifecycle::control("stop").await;
	assert_eq!(
		control("configure-runtime", json!({"build":"debug","listPerSecond":1,"gracePeriodMs":10000})).await,
		200
	);
	lifecycle::control("restart").await;
	checked(first);
	checked(second);
	data::lb_client(&f, &keys, bucket)
		.delete_object()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap();
	f.stop().await;
}
