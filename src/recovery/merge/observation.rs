//! Restore only a missing reference matching the selected binding. Local
//! references survive intact-PG recovery; foreign live observer ownership never does.
use crate::state::{Result, StateError, database::Pool, projection::Candidate};
use serde_json::Value;
use uuid::Uuid;

fn id(value: &Value, name: &str) -> Result<Uuid> {
	value[name]
		.as_str()
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(StateError::Peer("SNAPSHOT_OBSERVER_FORMAT"))
}
pub(super) async fn restore(pool: &Pool, candidate: &Candidate, snapshot: Uuid) -> Result<()> {
	let scoped = candidate.pool(pool);
	for kind in [13, 14] {
		let mut after: Option<Vec<u8>> = None;
		loop {
			let mut db = scoped.get().await?;
			candidate.renew(&db).await?;
			let tx = db.transaction().await?;
			let rows=tx.query("WITH page AS (SELECT identity,payload FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 AND record_type=$2 AND fragment=0 AND ($3::bytea IS NULL OR identity>$3) ORDER BY identity LIMIT 32), bounded AS (SELECT *,sum(octet_length(payload)) OVER(ORDER BY identity) AS bytes FROM page) SELECT identity,payload FROM bounded WHERE bytes<=524288 ORDER BY identity", &[&snapshot,&kind,&after]).await?;
			if rows.is_empty() {
				break;
			}
			let mut observations = Vec::new();
			for row in rows {
				let raw: Vec<u8> = row.get(1);
				let value: Value = serde_json::from_slice(&raw).map_err(|_| StateError::Peer("SNAPSHOT_OBSERVER_FORMAT"))?;
				if kind == 13 {
					checkpoint(&tx, candidate.generation, snapshot, &value).await?;
				} else {
					if value["kind"] != "observed_object" || value["row"]["observation_generation"].as_i64().is_none_or(|n| n < 0) {
						return Err(StateError::Peer("SNAPSHOT_OBSERVER_FORMAT"));
					}
					id(&value["row"], "source_id")?;
					observations.push(value["row"].clone());
				}
				after = Some(row.get(0));
			}
			if !observations.is_empty() {
				tx.execute("INSERT INTO observed_object SELECT r.* FROM unnest($1::jsonb[]) v CROSS JOIN LATERAL jsonb_populate_record(NULL::observed_object,v) r JOIN hydra.snapshot_observer_projection p ON p.source_id=r.source_id AND p.mode_epoch=r.observation_generation AND p.generation=$2 AND p.snapshot_id=$3 AND p.adopted ON CONFLICT DO NOTHING", &[&observations,&candidate.generation,&snapshot]).await?;
			}
			tx.commit().await?;
		}
	}
	Ok(())
}
async fn checkpoint(tx: &tokio_postgres::Transaction<'_>, generation: i64, snapshot: Uuid, value: &Value) -> Result<()> {
	if value["kind"] != "observation_checkpoint" || value["row"].get("lease_owner").is_some() || value["row"].get("requested_operation").is_some() {
		return Err(StateError::Peer("SNAPSHOT_OBSERVER_FORMAT"));
	}
	let row = &value["row"];
	let source = id(row, "source_id")?;
	let binding = id(row, "binding_id")?;
	if tx
		.query_opt(
			"SELECT source_id FROM hydra.snapshot_observer_projection WHERE generation=$1 AND source_id=$2 AND snapshot_id=$3",
			&[&generation, &source, &snapshot],
		)
		.await?
		.is_some()
	{
		return Ok(());
	}
	let state=tx.query_opt("SELECT b.mode_epoch,s.config_generation,c.generation,(SELECT to_jsonb(clock) FROM config_register WHERE entity_type='bindings' AND entity_id=b.id AND field_path='observe_external'),(SELECT to_jsonb(clock) FROM config_register WHERE entity_type='bindings' AND entity_id=b.id AND field_path='mode_epoch'),EXISTS(SELECT 1 FROM observation_checkpoint o WHERE o.source_id=b.source_id AND o.binding_id=b.id AND o.mode_epoch=b.mode_epoch) FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.id=$1 AND b.source_id=$2 FOR SHARE OF b,s,c", &[&binding,&source]).await?.ok_or(StateError::Peer("PENDING_OBSERVER_BINDING"))?;
	let epoch: i64 = state.get(0);
	let local: bool = state.get(5);
	let compatible = row["mode_epoch"].as_i64() == Some(epoch)
		&& row["config_generation"].as_i64() == Some(state.get(1))
		&& row["credential_generation"].as_i64() == Some(state.get(2))
		&& value["observeClock"] == state.get::<_, Option<Value>>(3).unwrap_or(Value::Null)
		&& value["modeClock"] == state.get::<_, Option<Value>>(4).unwrap_or(Value::Null);
	if !local && !compatible {
		return Err(StateError::Peer("RECOVERY_OBSERVER_REFERENCE_CHANGED"));
	}
	if !local {
		tx.execute("DELETE FROM observation_checkpoint WHERE source_id=$1", &[&source]).await?;
		tx.execute("INSERT INTO observation_checkpoint(source_id,binding_id,config_generation,credential_generation,scan_id,baseline,mode_epoch,baseline_epoch,completed_scan_id,last_success,next_run_at,next_scan_at) SELECT r.source_id,r.binding_id,r.config_generation,r.credential_generation,r.scan_id,r.baseline-'pendingPage',r.mode_epoch,r.baseline_epoch,r.completed_scan_id,r.last_success,clock_timestamp(),clock_timestamp() FROM jsonb_populate_record(NULL::observation_checkpoint,$1) r", &[&row]).await?;
	}
	tx.execute(
		"INSERT INTO hydra.snapshot_observer_projection(generation,snapshot_id,source_id,mode_epoch,adopted) VALUES($1,$2,$3,$4,$5)",
		&[&generation, &snapshot, &source, &epoch, &!local],
	)
	.await?;
	Ok(())
}
