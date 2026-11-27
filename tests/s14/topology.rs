use super::{
	harness::{App, Login},
	pair::Peer,
	support::Database,
};
use s3_hydra::{
	replication::{self as p, apply, config, journal, receive},
	state::{
		StateError, operations,
		types::{ObjectKey, OperationKind, Prepare},
	},
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

struct Http {
	app: App,
	login: Login,
}
impl Http {
	async fn start(db: &Database) -> Self {
		Self {
			app: App::new(db, json!({})).await,
			login: Login::new(db, true).await,
		}
	}
	async fn call(&self, method: &str, path: &str, body: Value, revision: Option<&Value>, idem: Uuid) -> Reply {
		let idem = idem.to_string();
		let etag = revision.map(ToString::to_string);
		let mut headers = vec![("idempotency-key", idem.as_str())];
		if let Some(etag) = etag.as_deref() {
			headers.push(("if-match", etag));
		}
		let reply = self.app.request(method, path, Some(&self.login), &headers, body).await;
		let status = reply.status;
		let location = reply.headers.get("location").cloned();
		Reply {
			status,
			location,
			body: reply.json().await,
		}
	}
	async fn get(&self, path: &str) -> Reply {
		self.call("GET", path, Value::Null, None, Uuid::nil()).await
	}
}
struct Reply {
	status: u16,
	body: Value,
	location: Option<String>,
}
impl Reply {
	fn expect(self, status: u16) -> Value {
		assert_eq!(self.status, status, "HTTP response: {}", self.body);
		self.body
	}
}

#[tokio::test]
async fn p14_site_metadata_stays_outside_the_runtime_roster() {
	let db = Database::fresh(true).await;
	let peer = Peer::fresh(&db).await;
	let http = Http::start(&db).await;
	let idem = Uuid::new_v4();
	let body = json!({"name":"Registered P14"});
	let first = http.call("POST", "/sites", body.clone(), None, idem).await;
	assert_eq!(first.status, 201, "HTTP response: {}", first.body);
	let site = Uuid::parse_str(first.body["id"].as_str().unwrap()).unwrap();
	let path = format!("/sites/{site}");
	assert_eq!(first.location, Some(format!("/api/v1{path}")));
	assert_eq!(first.body["mode"], "registered");
	assert_eq!(first.body["primary"], false);
	assert_eq!(http.call("POST", "/sites", body, None, idem).await.expect(201)["id"], site.to_string());
	assert_eq!(
		http.call(
			"PATCH",
			&path,
			json!({"name":"Registered P14 updated"}),
			Some(&first.body["revision"]),
			Uuid::new_v4()
		)
		.await
		.expect(200)["name"],
		"Registered P14 updated"
	);
	let site_dto = http.get(&path).await.expect(200);
	assert_eq!(
		http.call(
			"POST",
			&format!("{path}/primary"),
			json!({"reason":"P14 roster check"}),
			Some(&site_dto["revision"]),
			Uuid::new_v4()
		)
		.await
		.expect(409)["code"],
		"PeerNotConfigured"
	);
	assert_eq!(http.get(&format!("{path}/rejoin")).await.expect(409)["code"], "PeerNotConfigured");

	let mut through = 0;
	deliver(&db, &peer, &mut through).await;
	assert!(apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap() > 0);
	for pool in [&db.pool, &peer.pool] {
		let c = pool.get().await.unwrap();
		let row = c
			.query_one(
				"SELECT (SELECT name FROM site_metadata WHERE id=$1 AND NOT deleted),EXISTS(SELECT 1 FROM site WHERE id=$1),EXISTS(SELECT 1 FROM peer_state WHERE remote_site_id=$1)",
				&[&site],
			)
			.await
			.unwrap();
		assert_eq!(row.get::<_, String>(0), "Registered P14 updated");
		assert!(!row.get::<_, bool>(1));
		assert!(!row.get::<_, bool>(2));
	}
	let action = Uuid::new_v4();
	let change = p::PrimaryChange {
		action_id: action.as_bytes().to_vec(),
		primary_site_id: site.as_bytes().to_vec(),
		clock: Some(p::clock::next(db.context.site, action, None).unwrap()),
	};
	let mut c = peer.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	assert!(matches!(p::primary::apply(&tx, &change).await, Err(StateError::Peer("PRIMARY_ROSTER"))));
}

#[tokio::test]
async fn p14_bucket_config_delete_leaves_catalog_and_closes_new_intents() {
	let db = Database::fresh(true).await;
	let http = Http::start(&db).await;
	let topology = Topology::new();
	topology.seed(&db.pool).await;
	let mut intent = prepare(&db, topology.bucket);
	let path = format!("/buckets/{}", topology.bucket);
	let old = http.get(&path).await.expect(200);
	let current = http
		.call("PATCH", &path, json!({"displayName":"renamed"}), Some(&old["revision"]), Uuid::new_v4())
		.await
		.expect(200);
	assert_eq!(current["displayName"], "renamed");
	operations::prepare(&db.pool, &intent, 60_000).await.unwrap();
	assert_eq!(
		http.call("DELETE", &path, Value::Null, Some(&current["revision"]), Uuid::new_v4())
			.await
			.expect(409)["code"],
		"ResourceBusy"
	);
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE operation SET state='failed' WHERE id=$1", &[&intent.id]).await.unwrap();
	c.execute("UPDATE object_lease SET expires_at='epoch' WHERE operation_id=$1", &[&intent.id])
		.await
		.unwrap();
	drop(c);
	let revision = topology.payload(&db.pool, db.context.site, false).await;
	let idem = Uuid::new_v4();
	for _ in 0..2 {
		http.call("DELETE", &path, Value::Null, Some(&current["revision"]), idem).await.expect(204);
	}
	http.get(&path).await.expect(404);
	intent.id = Uuid::new_v4();
	assert!(matches!(operations::prepare(&db.pool, &intent, 60_000).await, Err(StateError::Conflict)));
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT deleted FROM virtual_bucket WHERE id=$1", &[&topology.bucket])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert!(
		c.query_one(
			"SELECT EXISTS(SELECT 1 FROM object_head h JOIN replica_state p ON p.revision_id=h.head_revision_id WHERE h.bucket_id=$1 AND p.revision_id=$2) AND NOT EXISTS(SELECT 1 FROM bucket_source WHERE bucket_id=$1 AND desired_enabled)",
			&[&topology.bucket, &revision],
		)
		.await
		.unwrap()
		.get::<_, bool>(0)
	);
}

#[tokio::test]
async fn p14_detach_preserves_active_primary_and_last_confirmed_copy() {
	let db = Database::fresh(true).await;
	let http = Http::start(&db).await;
	let topology = Topology::new();
	topology.seed(&db.pool).await;
	let losing_binding = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute(
		"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,configuration_blocked,desired_enabled)
	 VALUES($1,$2,$3,'blocked',true,false)",
		&[&losing_binding, &topology.bucket, &topology.secondary],
	)
	.await
	.unwrap();
	drop(c);
	let secondary_path = topology.binding_path(topology.secondary);
	let before = http.get(&secondary_path).await.expect(200);
	http.call(
		"PATCH",
		&secondary_path,
		json!({"observeExternal":false}),
		Some(&before["revision"]),
		Uuid::new_v4(),
	)
	.await
	.expect(200);
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT observe_external FROM bucket_source WHERE id=$1", &[&losing_binding])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	drop(c);
	let revision = topology.payload(&db.pool, db.context.site, false).await;
	for source in [topology.primary, topology.secondary] {
		let path = topology.binding_path(source);
		let old = http.get(&path).await.expect(200);
		assert_eq!(
			http.call("DELETE", &path, Value::Null, Some(&old["revision"]), Uuid::new_v4())
				.await
				.expect(409)["code"],
			"ResourceBusy"
		);
	}
	topology.copy(&db.pool, revision, topology.primary).await;
	let path = topology.binding_path(topology.secondary);
	let old = http.get(&path).await.expect(200);
	let retained = topology.payload(&db.pool, db.context.site, true).await;
	assert_eq!(
		http.call("DELETE", &path, Value::Null, Some(&old["revision"]), Uuid::new_v4())
			.await
			.expect(409)["code"],
		"ResourceBusy"
	);
	topology.copy(&db.pool, retained, topology.primary).await;
	let idem = Uuid::new_v4();
	let first = http.call("DELETE", &path, Value::Null, Some(&old["revision"]), idem).await;
	assert_eq!(first.status, 202, "HTTP response: {}", first.body);
	let location = first.location.unwrap();
	assert_eq!(http.get(location.strip_prefix("/api/v1").unwrap()).await.expect(200)["state"], "succeeded");
	let replay = http.call("DELETE", &path, Value::Null, Some(&old["revision"]), idem).await;
	assert_eq!(replay.status, 202);
	assert_eq!(replay.location, Some(location));
	assert_eq!(replay.body["id"], first.body["id"]);
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one(
			"SELECT EXISTS(SELECT 1 FROM replica_state WHERE revision_id=$1 AND source_id=$2 AND state='verified') AND NOT EXISTS(SELECT 1 FROM bucket_source WHERE bucket_id=$3 AND source_id=$2 AND desired_enabled)",
			&[&revision, &topology.secondary, &topology.bucket],
		)
		.await
		.unwrap()
		.get::<_, bool>(0)
	);
	c.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,evidence_level,verified_at,probe_version,reason)
	 VALUES($1,0,0,'PutGetHead','basic','supported','functional_positive',clock_timestamp(),'test','fixture-proven')", &[&topology.secondary]).await.unwrap();
	drop(c);
	let bucket = format!("/buckets/{}", topology.bucket);
	let revision = http.get(&bucket).await.expect(200)["revision"].clone();
	let path = format!("{bucket}/sources");
	let attach = json!({"sourceId":topology.secondary,"readPriority":1});
	let idem = Uuid::new_v4();
	let accepted = http.call("POST", &path, attach.clone(), Some(&revision), idem).await;
	assert_eq!(accepted.status, 202, "HTTP response: {}", accepted.body);
	let operation = Uuid::parse_str(accepted.body["id"].as_str().unwrap()).unwrap();
	let c = db.pool.get().await.unwrap();
	let row = c
		.query_one(
			"SELECT id,applied_state,desired_enabled,mode_epoch FROM bucket_source WHERE bucket_id=$1 AND source_id=$2 AND NOT configuration_blocked",
			&[&topology.bucket, &topology.secondary],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), topology.secondary_binding);
	assert_eq!(row.get::<_, String>(1), "initializing");
	assert!(row.get::<_, bool>(2));
	assert!(row.get::<_, i64>(3) > 1);
	// Settle the fixture's metadata-only admission, without starting a native worker.
	c.execute("UPDATE source_operation SET state='succeeded' WHERE id=$1", &[&operation])
		.await
		.unwrap();
	drop(c);
	let current = http.get(&bucket).await.expect(200);
	http.call("DELETE", &bucket, Value::Null, Some(&current["revision"]), Uuid::new_v4())
		.await
		.expect(204);
	let replay = http.call("POST", &path, attach, Some(&revision), idem).await;
	assert_eq!(replay.status, 202);
	assert_eq!(replay.location, accepted.location);
	assert_eq!(replay.body["id"], accepted.body["id"]);
}

#[tokio::test]
async fn p14_peer_retirement_waits_for_local_repair_obligations() {
	let db = Database::fresh(true).await;
	let peer = Peer::fresh(&db).await;
	let http = Http::start(&db).await;
	let topology = Topology::new();
	topology.seed(&db.pool).await;
	topology.seed(&peer.pool).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	config::capture(&tx, &db.keyring, "bindings", topology.bucket, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let mut through = 0;
	deliver(&db, &peer, &mut through).await;
	assert!(apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap() > 0);

	let revision = topology.payload(&peer.pool, peer.context.site, false).await;
	let c = peer.pool.get().await.unwrap();
	c.execute(
		"INSERT INTO repair_job(id,revision_id,destination_source_id,kind) VALUES(gen_random_uuid(),$1,$2,'repair')",
		&[&revision, &topology.primary],
	)
	.await
	.unwrap();
	drop(c);
	let path = topology.binding_path(topology.secondary);
	let old = http.get(&path).await.expect(200);
	http.call("DELETE", &path, Value::Null, Some(&old["revision"]), Uuid::new_v4())
		.await
		.expect(202);
	deliver(&db, &peer, &mut through).await;
	assert_eq!(apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap(), 0);
	let c = peer.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT desired_enabled FROM bucket_source WHERE id=$1", &[&topology.secondary_binding])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert!(
		c.query_one(
			"SELECT EXISTS(SELECT 1 FROM inbox_event WHERE pending_reason='PENDING_TOPOLOGY_RETIREMENT')",
			&[]
		)
		.await
		.unwrap()
		.get::<_, bool>(0)
	);
	drop(c);
	topology.copy(&peer.pool, revision, topology.primary).await;
	let c = peer.pool.get().await.unwrap();
	c.execute("UPDATE repair_job SET state='complete' WHERE revision_id=$1", &[&revision])
		.await
		.unwrap();
	let operation = Uuid::new_v4();
	let attempt = Uuid::new_v4();
	c.execute(
		"INSERT INTO operation(id,bucket_id,key_bytes,key_hash,origin_site,kind,state,request_digest,result_revision_id)
	 SELECT $1,bucket_id,key_bytes,key_hash,$3,'put','committed',sha256(uuid_send($1)),id FROM object_revision WHERE id=$2",
		&[&operation, &revision, &peer.context.site],
	)
	.await
	.unwrap();
	c.execute(
		"INSERT INTO mutation_attempt(id,operation_id,source_id,attempt,lease_token,expected_native_state,request_phase,verification_state,worker_lease_until)
	 VALUES($1,$2,$3,0,0,'{}','publish_dispatched','pending','epoch')",
		&[&attempt, &operation, &topology.secondary],
	)
	.await
	.unwrap();
	c.execute("UPDATE inbox_event SET lease_until=NULL", &[]).await.unwrap();
	drop(c);
	assert_eq!(apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap(), 0);
	let c = peer.pool.get().await.unwrap();
	// The fixture records a confirmed rejection. Lease expiry alone never did.
	c.execute("UPDATE mutation_attempt SET request_phase='rejected' WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	c.execute("UPDATE inbox_event SET lease_until=NULL", &[]).await.unwrap();
	drop(c);
	assert!(apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap() > 0);
	let c = peer.pool.get().await.unwrap();
	assert!(
		!c.query_one("SELECT desired_enabled FROM bucket_source WHERE id=$1", &[&topology.secondary_binding])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
}

async fn deliver(db: &Database, peer: &Peer, through: &mut u64) {
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	drop(c);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, *through, 100, 1048576).await.unwrap().result else {
		panic!("expected topology events");
	};
	*through += batch.events.len() as u64;
	receive::accept(&peer.pool, peer.context, db.context.site, &batch, Duration::from_secs(1209600))
		.await
		.unwrap();
}

fn prepare(db: &Database, bucket: Uuid) -> Prepare {
	Prepare {
		id: Uuid::new_v4(),
		bucket,
		key: ObjectKey::new(b"photo.jpg".to_vec()).unwrap(),
		site: db.context.site,
		owner: Uuid::new_v4(),
		kind: OperationKind::Put,
		request_digest: [7; 32],
		expected_parents: vec![],
	}
}

struct Topology {
	bucket: Uuid,
	primary: Uuid,
	secondary: Uuid,
	primary_binding: Uuid,
	secondary_binding: Uuid,
}
impl Topology {
	fn new() -> Self {
		Self {
			bucket: Uuid::new_v4(),
			primary: Uuid::new_v4(),
			secondary: Uuid::new_v4(),
			primary_binding: Uuid::new_v4(),
			secondary_binding: Uuid::new_v4(),
		}
	}
	fn binding_path(&self, source: Uuid) -> String {
		format!("/buckets/{}/sources/{source}", self.bucket)
	}
	async fn seed(&self, pool: &s3_hydra::state::database::Pool) {
		let c = pool.get().await.unwrap();
		c.execute(
			"INSERT INTO virtual_bucket(id,client_name,state,inventory_complete) VALUES($1,'topology-bucket','active',true)",
			&[&self.bucket],
		)
		.await
		.unwrap();
		c.execute(
			"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode,effective_versioning) VALUES($1,'time_order','off','never_enabled')",
			&[&self.bucket],
		)
		.await
		.unwrap();
		let profile = Uuid::from_u128(41);
		let material = Uuid::from_u128(42);
		let secret = Uuid::from_u128(43);
		c.execute(
			"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'provider_key',$2,'credential_aead_v1',$3,$4,$5)",
			&[&secret, &profile, &Uuid::from_u128(44), &[0u8; 12].as_slice(), &[0u8; 16].as_slice()],
		)
		.await
		.unwrap();
		c.execute(
			"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,'topology-fixture-key',$2,'provider')",
			&[&material, &secret],
		)
		.await
		.unwrap();
		c.execute(
			"INSERT INTO backend_credential(profile_id,key_material_id,label) VALUES($1,$2,'topology fixture')",
			&[&profile, &material],
		)
		.await
		.unwrap();
		for (source, binding, priority) in [(self.primary, self.primary_binding, 0i32), (self.secondary, self.secondary_binding, 1i32)] {
			c.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,applied_config_generation,applied_credential_generation) VALUES($1,'https://localhost:1','https://localhost:1',$2,'us-east-1','path',$3,0,0)", &[&source,&source.to_string(),&profile]).await.unwrap();
			c.execute(
				"INSERT INTO bucket_source(id,bucket_id,source_id,read_priority,applied_state) VALUES($1,$2,$3,$4,'active')",
				&[&binding, &self.bucket, &source, &priority],
			)
			.await
			.unwrap();
		}
	}
	async fn payload(&self, pool: &s3_hydra::state::database::Pool, site: Uuid, retained: bool) -> Uuid {
		let id = Uuid::new_v4();
		let c = pool.get().await.unwrap();
		let key = b"photo.jpg".as_slice();
		c.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,bytes_count,sha256) VALUES($1,$2,$3,sha256($3::bytea),$1,'put',$4,11,sha256('photo bytes'::bytea))", &[&id,&self.bucket,&key,&site]).await.unwrap();
		if retained {
			c.execute(
				"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id) VALUES($1,$2,$3,$1::uuid::text)",
				&[&id, &self.bucket, &key],
			)
			.await
			.unwrap();
		} else {
			c.execute(
				"INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state) VALUES($1,$2,sha256($2::bytea),$3,'live')",
				&[&self.bucket, &key, &id],
			)
			.await
			.unwrap();
		}
		drop(c);
		self.copy(pool, id, self.secondary).await;
		id
	}
	async fn copy(&self, pool: &s3_hydra::state::database::Pool, revision: Uuid, source: Uuid) {
		let c = pool.get().await.unwrap();
		c.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_etag,verified_size,verified_hash,state) SELECT id,$2,logical_version_id,'\"native\"',bytes_count,sha256,'verified' FROM object_revision WHERE id=$1", &[&revision,&source]).await.unwrap();
	}
}
