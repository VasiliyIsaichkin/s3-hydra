use s3_hydra::state::database::Pool;
use s3_hydra::{
	runtime::config::{CommandKind, Config, ValidatedConfig},
	state::{
		database::{Pools, pool},
		types::*,
	},
};
use uuid::Uuid;
pub fn config(command: CommandKind) -> ValidatedConfig {
	let path = std::env::var("HYDRA_STATE_TEST_CONFIG").expect("local TLS fixture required");
	Config::parse(&std::fs::read_to_string(path).unwrap()).unwrap().validate(command).unwrap()
}
pub fn pools() -> Pools {
	let c = config(CommandKind::Serve);
	Pools::new(&c.config.database, c.postgres_dsn.as_ref().unwrap()).unwrap()
}
pub fn migration() -> Pool {
	let c = config(CommandKind::Migrate);
	pool(&c.config.database, c.migration_dsn.as_ref().unwrap(), 2).unwrap()
}
pub async fn bucket(pool: &Pool) -> Uuid {
	let id = Uuid::new_v4();
	pool.get()
		.await
		.unwrap()
		.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,$2)", &[&id, &id.to_string()])
		.await
		.unwrap();
	id
}
pub async fn source(pool: &Pool) -> Uuid {
	let id = Uuid::new_v4();
	pool.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost',$2,$2,'local','path')",
			&[&id, &id.to_string()],
		)
		.await
		.unwrap();
	id
}
pub fn request(bucket: Uuid, key: &str) -> Prepare {
	Prepare {
		id: Uuid::new_v4(),
		bucket,
		key: ObjectKey::new(key.as_bytes().to_vec()).unwrap(),
		site: config(CommandKind::Serve).config.site_id,
		owner: Uuid::new_v4(),
		kind: OperationKind::Put,
		request_digest: [42; 32],
		expected_parents: vec![],
	}
}
pub fn decision() -> MetadataDecision {
	MetadataDecision {
		revision: Uuid::new_v4(),
		logical_version: Uuid::new_v4(),
		bytes_count: Some(7),
		sha256: Some([17; 32]),
		event_id: Uuid::new_v4(),
		repair_sources: vec![],
	}
}
pub async fn expire(pool: &Pool, lease: &Lease) {
	pool.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1",
			&[&lease.operation],
		)
		.await
		.unwrap();
}
pub async fn evidence(pool: &Pool, source: Uuid) {
	pool.get().await.unwrap().execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,evidence_level,verified_at,probe_version,reason) VALUES($1,0,0,'GetObject','range','supported','functional',now(),'fixture','synthetic P02 metadata')", &[&source]).await.unwrap();
}
