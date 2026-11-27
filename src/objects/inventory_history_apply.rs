use super::{ObjectService, inventory::Job, model::unavailable, registry::Source, state};
use s3s::S3Result;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub async fn item(service: &Arc<ObjectService>, job: &Job, source: &Source, row: tokio_postgres::Row) -> S3Result<()> {
	let item: Uuid = row.get(0);
	let key = String::from_utf8(row.get(1)).map_err(unavailable)?;
	let native: String = row.get(2);
	let kind: String = row.get(3);
	let modified: f64 = row.get(4);
	let latest: bool = row.get(5);
	let position: i64 = row.get(6);
	let lease = state::prepare_kind(
		service,
		job.bucket,
		&key,
		Sha256::digest(item.as_bytes()).into(),
		if kind == "delete" {
			crate::state::types::OperationKind::Delete
		} else {
			crate::state::types::OperationKind::Put
		},
	)
	.await?;
	let _renewal = state::renew(service.clone(), lease.clone());
	let result = publish(
		service,
		job,
		source,
		&lease,
		HistoryItem {
			item,
			key,
			native,
			kind,
			modified,
			latest,
			position,
		},
	)
	.await;
	if result.is_err() {
		let _ = state::failed(service, &lease).await;
	}
	result
}

struct HistoryItem {
	item: Uuid,
	key: String,
	native: String,
	kind: String,
	modified: f64,
	latest: bool,
	position: i64,
}

async fn publish(service: &Arc<ObjectService>, job: &Job, source: &Source, lease: &crate::state::types::Lease, item: HistoryItem) -> S3Result<()> {
	let facts = if item.kind == "put" {
		let (facts, etag, version, modified) = super::inventory::read_selected(source, &item.key, service, Some(&item.native)).await?;
		// HEAD Last-Modified is HTTP-date (seconds); LIST may retain fractions.
		// The exact native VersionId, not a rounded timestamp, pins this payload.
		if version.as_deref() != Some(&item.native) || modified.floor() != item.modified.floor() {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		Some((facts, etag))
	} else {
		let marker = source
			.native
			.client
			.head_object()
			.bucket(&source.native.descriptor.bucket)
			.key(&item.key)
			.version_id(&item.native)
			.send()
			.await;
		if !marker.is_err_and(|e| {
			e.raw_response()
				.is_some_and(|r| r.status().as_u16() == 405 && r.headers().get("x-amz-delete-marker") == Some("true"))
		}) {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		None
	};
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	let valid: bool = tx
		.query_one(
			r#"SELECT EXISTS(SELECT 1 FROM inventory_job j JOIN bucket_source b ON b.id=j.binding_id
	 JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id
	 JOIN bucket_policy p ON p.bucket_id=b.bucket_id
	 WHERE j.binding_id=$1 AND j.lease_owner=$2 AND j.lease_token=$3 AND j.lease_until>clock_timestamp()
	 AND b.desired_enabled AND b.applied_state='initializing' AND p.import_existing_versions=j.import_history
	 AND s.config_generation=$4 AND c.generation=$5 AND NOT s.deleted AND NOT c.deleted)"#,
			&[&job.binding, &service.instance, &job.token, &job.config, &job.credential],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if !valid {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let known = tx
		.query_opt(
			r#"SELECT r.id FROM native_version_alias a JOIN object_revision r ON r.id=a.revision_id
	 WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND a.source_id=$3 AND a.native_version_id=$4 AND $4<>'null' LIMIT 1"#,
			&[&job.bucket, &item.key.as_bytes(), &source.id, &item.native],
		)
		.await
		.map_err(unavailable)?;
	if let Some(known) = known {
		let revision: Uuid = known.get(0);
		tx.execute("UPDATE inventory_history_item SET revision_id=$2 WHERE id=$1", &[&item.item, &revision])
			.await
			.map_err(unavailable)?;
		tx.execute("UPDATE operation SET state='converged' WHERE id=$1", &[&lease.operation])
			.await
			.map_err(unavailable)?;
		tx.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp(),phase='history_known' WHERE operation_id=$1 AND token=$2",
			&[&lease.operation, &lease.token],
		)
		.await
		.map_err(unavailable)?;
		return crate::state::commit(tx).await.map_err(unavailable);
	}
	let revision = Uuid::new_v4();
	let logical = Uuid::new_v4();
	let (size, sha, etag, properties, native_etag) = match &facts {
		Some((facts, native_etag)) => (
			Some(facts.size),
			Some(facts.sha256.clone()),
			Some(facts.etag.clone()),
			serde_json::to_value(&facts.properties).map_err(unavailable)?,
			Some(native_etag.clone()),
		),
		None => (None, None, None, serde_json::json!({}), None),
	};
	tx.execute(
		r#"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,bytes_count,sha256,logical_etag,
	 logical_last_modified,metadata,origin_source_id,policy_context,logical_order)
	 SELECT $2,bucket_id,key_bytes,key_hash,$3,$4,$5,$6,$7,to_timestamp($8::double precision),$9,$10,
	 policy_context||jsonb_build_object('logicalVersionClass',$11::text),0
	 FROM operation WHERE id=$1"#,
		&[
			&lease.operation,
			&revision,
			&logical,
			&item.kind,
			&size,
			&sha,
			&etag,
			&item.modified,
			&properties,
			&source.id,
			&if item.native == "null" { "null" } else { "uuid" },
		],
	)
	.await
	.map_err(unavailable)?;
	crate::state::versions::register(&tx, revision).await.map_err(unavailable)?;
	tx.execute("UPDATE object_version SET history_order=$2 WHERE revision_id=$1", &[&revision, &item.position])
		.await
		.map_err(unavailable)?;
	tx.execute(
		r#"INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state,last_verified)
	 VALUES($1,$2,$3,$4,$5,$6,$7,'verified',clock_timestamp())"#,
		&[&revision, &source.id, &logical, &item.native, &native_etag, &size, &sha],
	)
	.await
	.map_err(unavailable)?;
	crate::state::aliases::record(&tx, revision, source.id, Some(&item.native), native_etag.as_deref())
		.await
		.map_err(unavailable)?;
	let old=tx.query_opt("SELECT r.origin_source_id,extract(epoch FROM r.logical_last_modified)::double precision FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2",&[&job.bucket,&item.key.as_bytes()]).await.map_err(unavailable)?;
	let select = item.latest
		&& old.as_ref().is_none_or(|r| {
			r.get::<_, Option<Uuid>>(0)
				.is_some_and(|origin| item.modified > r.get::<_, f64>(1) || item.modified == r.get::<_, f64>(1) && source.id > origin)
		});
	if select {
		tx.execute(r#"INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation)
		 SELECT bucket_id,key_bytes,key_hash,$2,$3,1 FROM operation WHERE id=$1
		 ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET head_revision_id=excluded.head_revision_id,state=excluded.state,catalog_generation=object_head.catalog_generation+1"#,
		 &[&lease.operation,&revision,&if item.kind=="put"{"live"}else{"deleted"}]).await.map_err(unavailable)?;
	}
	tx.execute(
		"UPDATE inventory_history_item SET revision_id=$2 WHERE id=$1 AND revision_id IS NULL",
		&[&item.item, &revision],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE operation SET state='committed',result_revision_id=$2 WHERE id=$1",
		&[&lease.operation, &revision],
	)
	.await
	.map_err(unavailable)?;
	if item.kind == "put" {
		super::inventory_merge::queue(&tx, job.bucket, revision, source.id).await?;
	} else {
		let required: Vec<Uuid> = tx
			.query(
				"SELECT source_id FROM bucket_source WHERE bucket_id=$1 AND desired_enabled AND applied_state IN ('active','initializing')",
				&[&job.bucket],
			)
			.await
			.map_err(unavailable)?
			.iter()
			.map(|r| r.get(0))
			.collect();
		tx.execute(
			"INSERT INTO delete_record(delete_revision,bucket_id,key_bytes,causal_frontier,required_sources,required_sites) VALUES($1,$2,$3,'{}',$4,$5)",
			&[&revision, &job.bucket, &item.key.as_bytes(), &required, &vec![service.site]],
		)
		.await
		.map_err(unavailable)?;
		tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,state) SELECT $1,b.source_id,$2,'missing' FROM bucket_source b WHERE b.bucket_id=$3 AND b.desired_enabled AND b.source_id<>$4 AND b.applied_state IN ('active','initializing') ON CONFLICT DO NOTHING",&[&revision,&logical,&job.bucket,&source.id]).await.map_err(unavailable)?;
		tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind) SELECT gen_random_uuid(),revision_id,source_id,'delete' FROM replica_state WHERE revision_id=$1 AND state='missing' ON CONFLICT DO NOTHING",&[&revision]).await.map_err(unavailable)?;
	}
	let payload = serde_json::to_vec(
		&serde_json::json!({"schemaVersion":1,"operationId":lease.operation,"revisionId":revision,"originSourceId":source.id,"history":true}),
	)
	.map_err(unavailable)?;
	crate::state::outbox::insert(
		&tx,
		&crate::state::types::Event {
			id: Uuid::new_v4(),
			producer: lease.operation,
			kind: "ObjectImported",
			payload: &payload,
		},
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='history_imported' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
