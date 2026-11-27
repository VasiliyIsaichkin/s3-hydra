use super::{
	super::{ObjectService, client_auth::Authorization, model::unavailable, registry::Source},
	state,
};
use s3s::S3Result;
use uuid::Uuid;

#[derive(Clone)]
pub struct Write {
	pub id: Uuid,
	pub upload: Uuid,
	pub bucket: Uuid,
	pub key: String,
	pub number: i32,
	pub generation: i64,
	pub session_generation: i64,
	pub owner: Uuid,
	pub owner_epoch: i64,
	pub authorization: Authorization,
	pub checksum: Option<super::super::checksum::Contract>,
	pub length: i64,
}
pub struct Destination {
	pub source: Source,
	pub upload: String,
}
#[derive(Clone)]
pub struct Facts {
	pub md5: Vec<u8>,
	pub sha: Vec<u8>,
	pub etag: String,
	pub checksum: Option<super::super::checksum::Value>,
}

pub struct Claim<'a> {
	pub auth: &'a Authorization,
	pub bucket: Uuid,
	pub key: &'a str,
	pub upload: &'a str,
	pub number: i32,
	pub length: i64,
}

pub async fn claim(service: &ObjectService, request: Claim<'_>, sources: Vec<Source>) -> S3Result<(Write, Vec<Destination>)> {
	let Claim {
		auth,
		bucket,
		key,
		upload,
		number,
		length,
	} = request;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let session = state::lock(&tx, auth, bucket, key, upload, "multipart_write").await?;
	if session.closed {
		return Err(s3s::s3_error!(OperationAborted, "MultipartHandoffInProgress"));
	}
	if !matches!(session.state.as_str(), "open" | "paused") {
		return Err(s3s::s3_error!(NoSuchUpload));
	}
	let busy:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM multipart_part_write w WHERE w.upload_id=$1 AND w.part_number=$2 AND (w.state IN ('receiving','validated') OR EXISTS(SELECT 1 FROM multipart_part_native n WHERE n.write_id=w.id AND n.state='dispatched')))",&[&session.id,&number]).await.map_err(unavailable)?.get(0);
	if busy {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let generation: i64 = tx
		.query_one(
			"SELECT COALESCE(max(generation),0)+1 FROM multipart_part_write WHERE upload_id=$1 AND part_number=$2",
			&[&session.id, &number],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	let id = Uuid::new_v4();
	tx.execute("INSERT INTO multipart_part_write(id,upload_id,part_number,generation,session_generation,owner_instance,material_id,expected_length,state,lease_until,authorization_context) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'receiving',clock_timestamp()+interval '60 seconds',$9)",
		&[&id,&session.id,&number,&generation,&session.generation,&service.instance,&auth.material,&length,&serde_json::to_value(auth).map_err(unavailable)?]).await.map_err(unavailable)?;
	tx.execute("UPDATE multipart_part_write SET owner_epoch=$2 WHERE id=$1", &[&id, &session.owner_epoch])
		.await
		.map_err(unavailable)?;
	let mut targets = Vec::new();
	for source in sources {
		let row=tx.query_opt("SELECT native_upload_id,generation,native_part_etags->$3::text FROM multipart_source WHERE upload_id=$1 AND source_id=$2 AND state='open' AND native_upload_id IS NOT NULL ORDER BY generation DESC LIMIT 1 FOR UPDATE",&[&session.id,&source.id,&number.to_string()]).await.map_err(unavailable)?;
		let Some(row) = row else { continue };
		let native: String = row.get(0);
		let upload_generation: i64 = row.get(1);
		tx.execute("INSERT INTO multipart_part_native(write_id,source_id,upload_generation,native_upload_id,config_generation,credential_generation,state,previous_mapping) VALUES($1,$2,$3,$4,$5,$6,'prepared',$7)",
			&[&id,&source.id,&upload_generation,&native,&source.config,&source.credential,&row.get::<_,Option<serde_json::Value>>(2)]).await.map_err(unavailable)?;
		tx.execute(
			"UPDATE multipart_source SET native_part_etags=native_part_etags-$3::text WHERE upload_id=$1 AND source_id=$2 AND generation=$4",
			&[&session.id, &source.id, &number.to_string(), &upload_generation],
		)
		.await
		.map_err(unavailable)?;
		targets.push(Destination { source, upload: native });
	}
	if targets.is_empty() {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	refresh(&tx, session.id).await?;
	state::commit(service, tx, session.id, Some(number)).await?;
	Ok((
		Write {
			owner_epoch: session.owner_epoch,
			id,
			upload: session.id,
			bucket,
			key: key.into(),
			number,
			generation,
			session_generation: session.generation,
			owner: service.instance,
			authorization: auth.clone(),
			checksum: session.checksum,
			length,
		},
		targets,
	))
}

pub async fn refresh(tx: &deadpool_postgres::Transaction<'_>, upload: Uuid) -> S3Result<Vec<Uuid>> {
	let rows = tx
		.query(
			r#"SELECT s.source_id FROM multipart_source s WHERE s.upload_id=$1 AND s.state='open' AND s.native_upload_id IS NOT NULL
	 AND NOT EXISTS(SELECT 1 FROM multipart_part p WHERE p.upload_id=s.upload_id AND p.current
	 AND (s.native_part_etags->p.part_number::text->>'generation')::bigint IS DISTINCT FROM p.generation)"#,
			&[&upload],
		)
		.await
		.map_err(unavailable)?;
	let anchors: Vec<Uuid> = rows.iter().map(|r| r.get(0)).collect();
	tx.execute("UPDATE multipart_upload SET anchor_sources=$2,state=CASE WHEN cardinality($2::uuid[])=0 THEN 'paused' ELSE 'open' END WHERE logical_upload_id=$1 AND state IN ('open','paused')",&[&upload,&anchors]).await.map_err(unavailable)?;
	Ok(anchors)
}

pub async fn dispatch(service: &ObjectService, w: &Write, source: &Source) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let projection = crate::state::auxiliary_receipts::guard(&tx, Some(source.projection))
		.await
		.map_err(unavailable)?;
	service.management.recovery.check(&*tx).await.map_err(unavailable)?;
	let auth = w.authorization.clone();
	let session = state::lock(&tx, &auth, w.bucket, &w.key, &w.upload.to_string(), "multipart_write").await?;
	if session.closed || session.owner_epoch != w.owner_epoch {
		return Err(s3s::s3_error!(OperationAborted));
	}
	if session.generation != w.session_generation || !matches!(session.state.as_str(), "open" | "paused") {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let count=tx.execute(r#"UPDATE multipart_part_native n SET state='dispatched',updated_at=clock_timestamp() FROM multipart_part_write w
	 WHERE n.write_id=$1 AND n.source_id=$2 AND n.state='prepared' AND w.id=n.write_id AND w.owner_instance=$3 AND w.state IN ('receiving','validated') AND w.lease_until>clock_timestamp()
	 AND EXISTS(SELECT 1 FROM source_connection c JOIN backend_credential k ON k.profile_id=c.credential_id JOIN bucket_source b ON b.source_id=c.id
	 WHERE c.id=n.source_id AND c.config_generation=n.config_generation AND k.generation=n.credential_generation AND b.bucket_id=$4
	 AND b.desired_enabled AND b.applied_state='active' AND c.applied_config_generation=c.config_generation AND c.applied_credential_generation=k.generation
	 )"#,&[&w.id,&source.id,&w.owner,&w.bucket]).await.map_err(unavailable)?;
	if count != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let scope:serde_json::Value=tx.query_one("SELECT jsonb_build_object('upload',w.upload_id,'partNumber',w.part_number,'partGeneration',w.generation,'sessionGeneration',w.session_generation,'ownerEpoch',w.owner_epoch,'authorization',w.authorization_context,'uploadGeneration',n.upload_generation,'nativeUpload',n.native_upload_id,'config',n.config_generation,'credential',n.credential_generation) FROM multipart_part_write w JOIN multipart_part_native n ON n.write_id=w.id WHERE w.id=$1 AND n.source_id=$2", &[&w.id,&source.id]).await.map_err(unavailable)?.get(0);
	crate::state::auxiliary_receipts::prepare(
		&tx,
		crate::state::auxiliary_receipts::Key {
			kind: "part",
			subject: w.id,
			source: source.id,
			ordinal: 0,
		},
		projection,
		&scope,
	)
	.await
	.map_err(unavailable)?;
	state::commit(service, tx, w.upload, Some(w.number)).await
}

pub async fn validated(service: &ObjectService, w: &Write, facts: &Facts) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let auth = w.authorization.clone();
	let session = state::lock(&tx, &auth, w.bucket, &w.key, &w.upload.to_string(), "multipart_write").await?;
	if session.generation != w.session_generation || !matches!(session.state.as_str(), "open" | "paused") {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let checksum = facts.checksum.as_ref().map(serde_json::to_value).transpose().map_err(unavailable)?;
	let changed=tx.execute("UPDATE multipart_part_write SET state='validated',logical_etag=$3,md5=$4,sha256=$5,checksum=$6 WHERE id=$1 AND owner_instance=$2 AND state='receiving' AND lease_until>clock_timestamp()",&[&w.id,&w.owner,&facts.etag,&facts.md5,&facts.sha,&checksum]).await.map_err(unavailable)?;
	if changed != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	state::commit(service, tx, w.upload, Some(w.number)).await
}

pub async fn accept(service: &ObjectService, w: &Write, facts: &Facts) -> S3Result<bool> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let auth = w.authorization.clone();
	let session = state::lock(&tx, &auth, w.bucket, &w.key, &w.upload.to_string(), "multipart_write").await?;
	if session.generation != w.session_generation || !matches!(session.state.as_str(), "open" | "paused") {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let live: bool = tx
		.query_one(
			"SELECT state='validated' AND owner_instance=$2 AND lease_until>clock_timestamp() FROM multipart_part_write WHERE id=$1 FOR UPDATE",
			&[&w.id, &w.owner],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if !live {
		return Err(s3s::s3_error!(OperationAborted));
	}
	tx.execute(
		"UPDATE multipart_part SET current=false WHERE upload_id=$1 AND part_number=$2 AND current",
		&[&w.upload, &w.number],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"INSERT INTO multipart_part(upload_id,part_number,generation,part_revision_id,size,logical_etag,md5,sha256,current,checksum) VALUES($1,$2,$3,$4,$5,$6,$7,$8,true,$9)",
		&[&w.upload, &w.number, &w.generation, &w.id, &w.length, &facts.etag, &facts.md5, &facts.sha,&facts.checksum.as_ref().map(serde_json::to_value).transpose().map_err(unavailable)?],
	)
	.await
	.map_err(unavailable)?;
	if refresh(&tx, w.upload).await?.is_empty() {
		return Ok(false);
	}
	tx.execute("UPDATE multipart_part_write SET state='accepted' WHERE id=$1", &[&w.id])
		.await
		.map_err(unavailable)?;
	tx.execute(
		"UPDATE multipart_upload SET acknowledged_manifest_revision=acknowledged_manifest_revision+1,last_activity_at=clock_timestamp() WHERE logical_upload_id=$1",
		&[&w.upload],
	)
	.await
	.map_err(unavailable)?;
	state::commit(service, tx, w.upload, Some(w.number)).await?;
	Ok(true)
}

pub async fn failed(service: &ObjectService, w: &Write) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	tx.query_one(
		"SELECT logical_upload_id FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
		&[&w.upload],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE multipart_part_write SET state='failed',lease_until=clock_timestamp() WHERE id=$1 AND owner_instance=$2 AND state IN ('receiving','validated')",
		&[&w.id, &w.owner],
	)
	.await
	.map_err(unavailable)?;
	// Revoke prepared grants before restoring the old mapping: a worker cannot
	// dispatch after this decision. Dispatched requests still need their receipts.
	tx.execute("UPDATE multipart_source s SET native_part_etags=jsonb_set(native_part_etags,ARRAY[$3::text],n.previous_mapping) FROM multipart_part_native n WHERE n.write_id=$1 AND n.state='prepared' AND n.previous_mapping IS NOT NULL AND s.upload_id=$2 AND s.source_id=n.source_id AND s.generation=n.upload_generation AND s.state='open' AND EXISTS(SELECT 1 FROM multipart_part p WHERE p.upload_id=s.upload_id AND p.part_number=$4 AND p.current AND p.generation=(n.previous_mapping->>'generation')::bigint)",&[&w.id,&w.upload,&w.number.to_string(),&w.number]).await.map_err(unavailable)?;
	tx.execute("UPDATE multipart_part_native SET state='rejected',last_error='InputRejectedBeforeDispatch',updated_at=clock_timestamp() WHERE write_id=$1 AND state='prepared'",&[&w.id]).await.map_err(unavailable)?;
	refresh(&tx, w.upload).await?;
	state::commit(service, tx, w.upload, Some(w.number)).await
}
