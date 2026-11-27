use super::{FRAME_BYTES, private};
use crate::{
	management::{ApiError, Management, Result, operations, pages, status},
	state,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) async fn publish(state: &Management) -> Result<bool> {
	let mut client = state.feed.pool.get().await?;
	let tx = client.transaction().await?;
	let locked: bool = tx.query_one("SELECT pg_try_advisory_xact_lock(3829910810::bigint)", &[]).await?.get(0);
	if !locked {
		return Ok(false);
	}
	// Pin the current view for this short transaction. Producers never take the feed lock.
	let active: i64 = tx
		.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton FOR SHARE", &[])
		.await?
		.get(0);
	if tx
		.query_one("SELECT current_setting('hydra.projection_generation')::bigint", &[])
		.await?
		.get::<_, i64>(0)
		!= active
	{
		return Ok(false);
	}
	let reset =
		tx.execute(
			"UPDATE hydra.ui_feed_state f SET epoch=gen_random_uuid(),projection=$1,recovery_epoch=r.epoch,
		        recovery_declared_at=r.declared_at,head=0,floor=0,last_status=NULL,sampled_at='-infinity',published_at=clock_timestamp()
		   FROM hydra.database_recovery r
		  WHERE f.singleton AND (f.projection,f.recovery_epoch,f.recovery_declared_at) IS DISTINCT FROM ($1,r.epoch,r.declared_at)",
			&[&active],
		)
		.await? != 0;
	if reset {
		tx.execute("DELETE FROM hydra.ui_feed_event", &[]).await?;
		tx.execute("DELETE FROM hydra.ui_feed_dirty WHERE generation<>$1", &[&active]).await?;
	}

	// Delete only rows visible to this statement. A transaction with a lower xid
	// can commit later, so xid is for deduplication, never a publication cursor.
	let records = tx
		.query(
			"WITH batch AS (SELECT generation,transaction_id,resource,item_id FROM hydra.ui_feed_dirty
		       WHERE generation=$1 ORDER BY transaction_id,resource,item_id LIMIT 1024)
		 DELETE FROM hydra.ui_feed_dirty d USING batch b
		  WHERE (d.generation,d.transaction_id,d.resource,d.item_id)=(b.generation,b.transaction_id,b.resource,b.item_id)
		 RETURNING d.resource,d.item_id",
			&[&active],
		)
		.await?;
	let mut kinds = BTreeSet::new();
	let mut progress = BTreeSet::new();
	for row in records {
		let kind: String = row.get(0);
		let item: Uuid = row.get(1);
		if kind == "operation" && !item.is_nil() {
			progress.insert(item);
		}
		kinds.insert(kind);
	}

	let row = tx
		.query_one(
			"SELECT head,sampled_at<=clock_timestamp()-interval '5 seconds',last_status
		   FROM hydra.ui_feed_state WHERE singleton",
			&[],
		)
		.await?;
	let mut head: i64 = row.get(0);
	let start = head;
	if row.get::<_, bool>(1) || kinds.remove("status") {
		let mut current = status::status(&*tx, state).await?;
		let observed_at = current.as_object_mut().and_then(|v| v.remove("observedAt")).ok_or(ApiError::unavailable())?;
		let encoded = serde_json::to_vec(&current).map_err(|_| ApiError::unavailable())?;
		let fingerprint = json!(URL_SAFE_NO_PAD.encode(Sha256::digest(encoded)));
		if row.get::<_, Option<Value>>(2).as_ref() != Some(&fingerprint) {
			let data = json!({
				"readiness":current["readiness"],"siteMode":current["replication"]["mode"],
				"stale":current["stale"],"observedAt":observed_at
			});
			insert(&tx, &mut head, "status", "status", None, current["revision"].as_str(), &data).await?;
		}
		tx.execute(
			"UPDATE hydra.ui_feed_state SET last_status=$1,sampled_at=clock_timestamp() WHERE singleton",
			&[&fingerprint],
		)
		.await?;
	}
	for kind in kinds {
		if kind == "status" {
			continue;
		}
		let collection = match kind.as_str() {
			"bucket" => "buckets",
			"source" => "sources",
			"site" => "sites",
			"operation" => "operations",
			"capability" => "capabilities",
			"principal" => "principals",
			"key" => "keys",
			"credential" => "credentials",
			"user" => "users",
			other => other,
		};
		let revision = pages::revision(&*tx, collection).await?;
		let data = json!({"resource":{"resourceType":kind},"collectionRevision":revision,"reason":"batch"});
		insert(&tx, &mut head, "invalidation", &kind, None, Some(&revision), &data).await?;
	}
	// Large batches are represented by the collection invalidation above.
	if progress.len() <= 16 {
		for id in progress {
			let value = match operations::get(&*tx, id).await {
				Ok(value) => value,
				Err(e) if e.status == 404 => continue,
				Err(e) => return Err(e),
			};
			let revision = value["revision"].as_str().ok_or(ApiError::unavailable())?;
			let data = json!({
				"operationId":id,"revision":revision,"state":value["state"],"progress":value["progress"]
			});
			if serde_json::to_vec(&data).map_err(|_| ApiError::unavailable())?.len() <= 900 {
				insert(&tx, &mut head, "progress", "operation", Some(id), Some(revision), &data).await?;
			}
		}
	}
	let retention = state.feed.options.retention_seconds;
	let capacity = state.feed.options.journal_events.min(state.feed.options.journal_bytes / i64::from(FRAME_BYTES));
	let changed=tx.execute(
		"WITH bound AS (SELECT GREATEST(floor,$1::bigint-$2::bigint,COALESCE(
		      (SELECT sequence FROM hydra.ui_feed_event WHERE published_at<=clock_timestamp()-($3::bigint*interval '1 second') ORDER BY published_at DESC,sequence DESC LIMIT 1),0)) AS target
		    FROM hydra.ui_feed_state WHERE singleton),
		 pruned AS (DELETE FROM hydra.ui_feed_event WHERE sequence<=(SELECT target FROM bound))
		 UPDATE hydra.ui_feed_state SET floor=b.target,head=$1,published_at=GREATEST(published_at,statement_timestamp())
		   FROM bound b WHERE singleton AND (head,floor) IS DISTINCT FROM ($1,b.target)",
		&[&head,&capacity,&retention],
	).await?!=0;
	if reset || changed {
		tx.execute("SELECT pg_notify('hydra_ui_published','')", &[]).await?;
	}
	state::commit(tx).await?;
	Ok(reset || changed || head != start)
}

async fn insert(tx: &Transaction<'_>, head: &mut i64, kind: &str, resource: &str, id: Option<Uuid>, revision: Option<&str>, data: &Value) -> Result<()> {
	if private(resource) && kind != "invalidation" {
		return Err(ApiError::unavailable());
	}
	*head = head.checked_add(1).ok_or(ApiError::unavailable())?;
	tx.execute(
		"INSERT INTO hydra.ui_feed_event(sequence,published_at,kind,resource,item_id,revision,data)
		 SELECT $1,GREATEST(published_at,transaction_timestamp()),$2,$3,$4,$5,$6 FROM hydra.ui_feed_state WHERE singleton",
		&[head, &kind, &resource, &id, &revision, &data],
	)
	.await?;
	Ok(())
}
