use super::{
	ObjectService,
	page::Page,
	state::{self, Job},
	unavailable,
};
use deadpool_postgres::Transaction;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
	pub scan: Uuid,
	pub epoch: i64,
	pub page: Page,
	pub cursor: Option<String>,
	pub more: bool,
	pub after: Option<Vec<u8>>,
	pub end: Option<Vec<u8>>,
}

pub(super) async fn pending(service: &Arc<ObjectService>, job: &Job) -> s3s::S3Result<()> {
	let mut snapshot: Snapshot = serde_json::from_value(job.snapshot.clone()).map_err(unavailable)?;
	if snapshot.scan != job.scan || snapshot.epoch != job.epoch || snapshot.page.keys.len() > service.observation.page_size {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	// Bounded keyset merge of known state and the external reference. Each branch
	// reads at most one page; no OFFSET or whole-bucket materialization.
	let rows = tx
		.query(
			r#"SELECT key_bytes FROM (
	 (SELECT key_bytes FROM observed_object WHERE source_id=$1 AND observation_generation=$2
	   AND native_version_id IS NULL AND ($3::bytea IS NULL OR key_bytes>$3)
	   AND ($4::bytea IS NULL OR key_bytes<=$4) ORDER BY key_bytes LIMIT 1000)
	 UNION
	 (SELECT h.key_bytes FROM object_head h JOIN replica_state r ON r.revision_id=h.head_revision_id
	   AND r.source_id=$1 AND r.state='verified' WHERE h.bucket_id=$5 AND h.state='live'
	   AND ($3::bytea IS NULL OR h.key_bytes>$3) AND ($4::bytea IS NULL OR h.key_bytes<=$4)
	   ORDER BY h.key_bytes LIMIT 1000)
	) known ORDER BY key_bytes LIMIT 1000"#,
			&[&job.source, &job.epoch, &snapshot.after, &snapshot.end, &job.bucket],
		)
		.await
		.map_err(unavailable)?;
	let listed: std::collections::HashSet<&[u8]> = snapshot.page.keys.iter().map(Vec::as_slice).collect();
	let absent: Vec<Vec<u8>> = rows.iter().map(|r| r.get::<_, Vec<u8>>(0)).filter(|k| !listed.contains(k.as_slice())).collect();
	if !absent.is_empty() {
		tx.execute(
			r#"INSERT INTO observed_object(source_id,key_bytes,observation_generation,observed_from,observed_until,origin_time_kind,present,candidate_id,candidate_state)
		 SELECT $1,k,$2,clock_timestamp(),clock_timestamp(),'observed',false,$3,'pending' FROM unnest($4::bytea[]) k
		 ON CONFLICT(source_id,key_bytes,native_version_id,observation_generation) DO UPDATE SET
		 present=false,observed_from=excluded.observed_from,observed_until=excluded.observed_until,
		 origin_time_kind='observed',candidate_id=excluded.candidate_id,candidate_state='pending'
		 WHERE observed_object.present"#,
			&[&job.source, &job.epoch, &job.scan, &absent],
		)
		.await
		.map_err(unavailable)?;
	}
	if rows.len() == 1000 {
		snapshot.after = rows.last().map(|r| r.get(0));
		tx.execute("UPDATE observation_checkpoint SET baseline=jsonb_set(baseline,'{pendingPage}',$4),lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&serde_json::to_value(snapshot).map_err(unavailable)?]).await.map_err(unavailable)?;
	} else {
		advance(&tx, service, job, &snapshot).await?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(super) async fn advance(tx: &Transaction<'_>, service: &ObjectService, job: &Job, snapshot: &Snapshot) -> s3s::S3Result<()> {
	let end = snapshot.page.keys.last().cloned().or_else(|| job.key.clone());
	if snapshot.more {
		tx.execute("UPDATE observation_checkpoint SET stage='current',baseline=baseline-'pendingPage',cursor=$4,key_cursor=$5,pages=pages+1,objects_listed=objects_listed+$6,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&snapshot.cursor,&end,&(snapshot.page.keys.len() as i64)]).await.map_err(unavailable)?;
	} else {
		tx.execute("UPDATE observation_checkpoint SET stage='confirm',baseline=baseline-'pendingPage',completed_scan_id=$4,cursor=NULL,key_cursor=NULL,pages=pages+1,objects_listed=objects_listed+$5,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&job.scan,&(snapshot.page.keys.len() as i64)]).await.map_err(unavailable)?;
	}
	Ok(())
}
