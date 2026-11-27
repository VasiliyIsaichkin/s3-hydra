//! Derived local admission, rechecked after configuration and first-use merges.
use crate::state::Result;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub async fn bucket(tx: &Transaction<'_>, bucket: Uuid) -> Result<()> {
	tx.query_one("SELECT id FROM virtual_bucket WHERE id=$1 FOR UPDATE", &[&bucket]).await?;
	let bindings=tx.query("SELECT b.id,b.source_id,s.config_generation,COALESCE(c.generation,0) FROM bucket_source b JOIN source_connection s ON s.id=b.source_id LEFT JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.bucket_id=$1 AND b.desired_enabled AND NOT b.configuration_blocked ORDER BY b.id FOR UPDATE OF b", &[&bucket]).await?;
	for binding in bindings {
		let id: Uuid = binding.get(0);
		let source: Uuid = binding.get(1);
		let missing=tx.query("SELECT r.feature,r.operation,ARRAY(SELECT level FROM unnest(r.required_evidence) level WHERE NOT EXISTS(SELECT 1 FROM capability_evidence e WHERE e.source_id=$2 AND e.config_generation=$3 AND e.credential_generation=$4 AND e.feature=r.feature AND e.operation=r.operation AND e.evidence_level=level AND e.state='supported')) FROM required_capability r WHERE r.bucket_id=$1 AND EXISTS(SELECT 1 FROM unnest(r.required_evidence) level WHERE NOT EXISTS(SELECT 1 FROM capability_evidence e WHERE e.source_id=$2 AND e.config_generation=$3 AND e.credential_generation=$4 AND e.feature=r.feature AND e.operation=r.operation AND e.evidence_level=level AND e.state='supported')) ORDER BY r.feature,r.operation LIMIT 129", &[&bucket,&source,&binding.get::<_,i64>(2),&binding.get::<_,i64>(3)]).await?;
		let reasons = serde_json::Value::Array(
			missing
				.iter()
				.take(128)
				.map(|r| serde_json::json!({"feature":r.get::<_,String>(0),"operation":r.get::<_,String>(1),"requiredEvidence":r.get::<_,Vec<String>>(2)}))
				.collect(),
		);
		if missing.is_empty() {
			tx.execute("UPDATE bucket_source SET applied_state=COALESCE(compatibility_state,applied_state),compatibility_blocked=false,compatibility_state=NULL,compatibility_reasons='[]' WHERE id=$1 AND compatibility_blocked", &[&id]).await?;
		} else {
			tx.execute("UPDATE bucket_source SET compatibility_state=CASE WHEN compatibility_blocked THEN compatibility_state ELSE applied_state END,compatibility_blocked=true,applied_state='blocked',compatibility_reasons=$2 WHERE id=$1 AND (NOT compatibility_blocked OR compatibility_reasons<>$2)", &[&id,&reasons]).await?;
		}
	}
	Ok(())
}

pub async fn source(tx: &Transaction<'_>, source: Uuid) -> Result<()> {
	for row in tx
		.query("SELECT DISTINCT bucket_id FROM bucket_source WHERE source_id=$1 ORDER BY bucket_id", &[&source])
		.await?
	{
		bucket(tx, row.get(0)).await?;
	}
	Ok(())
}
