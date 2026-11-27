use super::Result;
use serde_json::{Value, json};
use tokio_postgres::GenericClient;
use uuid::Uuid;

/// Bounded metadata only. Status never counts/scans the object catalog.
pub async fn get<C: GenericClient + Sync>(db: &C) -> Result<Value> {
	let row=db.query_one("SELECT (SELECT count(*) FROM (SELECT 1 FROM head_resolution WHERE NOT superseded LIMIT 1001) q),(SELECT count(*) FROM (SELECT 1 FROM head_resolution WHERE settled AND NOT superseded LIMIT 1001) q),(SELECT count(*) FROM (SELECT 1 FROM repair_job WHERE work_origin='peer_resolution' AND state<>'complete' LIMIT 1001) q)", &[]).await?;
	let counts = [row.get::<_, i64>(0), row.get::<_, i64>(1), row.get::<_, i64>(2)];
	let blocked = db
		.query(
			"SELECT producer_site,action_id,reason FROM control_action WHERE state='blocked' ORDER BY producer_site,action_id LIMIT 16",
			&[],
		)
		.await?;
	let controls=blocked.iter().map(|r|json!({"siteId":r.get::<_,Uuid>(0),"actionId":r.get::<_,Uuid>(1),"code":r.get::<_,Option<String>>(2),"reason":"Изменение сохранено в истории, но не применено из-за конфликта ограничений"})).collect::<Vec<_>>();
	let barriers = db
		.query(
			"SELECT id,bucket_id,state,reason FROM bucket_policy_barrier WHERE state IN ('preparing','applying') ORDER BY created_at,id LIMIT 16",
			&[],
		)
		.await?;
	let barriers = barriers
		.iter()
		.map(|r| json!({"id":r.get::<_,Uuid>(0),"bucketId":r.get::<_,Uuid>(1),"state":r.get::<_,String>(2),"code":r.get::<_,Option<String>>(3)}))
		.collect::<Vec<_>>();
	Ok(
		json!({"selected":counts[0].min(1000).to_string(),"settled":counts[1].min(1000).to_string(),"materializing":counts[2].min(1000).to_string(),"countsLowerBound":counts.iter().any(|n|*n>1000),"countLimit":"1000","blockedControl":controls,"policyBarriers":barriers}),
	)
}
