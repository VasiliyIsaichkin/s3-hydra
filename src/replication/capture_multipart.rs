use super::{event_payload::Record, journal::Context, *};
use crate::state::{Result, StateError};
use serde_json::{Value, json};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub async fn session(tx: &Transaction<'_>, context: Context, upload: Uuid) -> Result<()> {
	let row=tx.query_one("SELECT bucket_id,key_bytes,principal_id,generation::bigint,state,metadata,policy_context,expected_parents,acknowledged_manifest_revision::bigint,anchor_sources,completion_manifest_digest,result_revision_id,checksum_contract,completion_contract_version,created_by_material,cleanup_state,COALESCE(origin_site_id,$2),(extract(epoch FROM created_at)*1000000)::bigint,(extract(epoch FROM last_activity_at)*1000000)::bigint,completion_operation_id FROM multipart_upload WHERE logical_upload_id=$1",&[&upload,&context.site]).await?;
	let mut contract = Value::Null;
	let mut chosen = Vec::new();
	if let Some(operation) = row.get::<_, Option<Uuid>>(19)
		&& let Some(intent)=tx.query_opt("SELECT o.request_digest,o.expected_parents,o.policy_context,m.expected_native_state-'manifest',m.id,jsonb_array_length(m.expected_native_state->'manifest') FROM operation o LEFT JOIN LATERAL (SELECT id,expected_native_state FROM mutation_attempt WHERE operation_id=o.id AND expected_native_state ? 'clientMultipart' ORDER BY id LIMIT 1) m ON true WHERE o.id=$1",&[&operation]).await? {
			let expected:Option<Value>=intent.get(3);
			if let Some(attempt)=intent.get::<_,Option<Uuid>>(4) {
				let count=intent.get::<_,Option<i32>>(5).ok_or(StateError::Peer("MULTIPART_MANIFEST"))?;
				if !(1..=10000).contains(&count) {return Err(StateError::Peer("MULTIPART_MANIFEST_LIMIT"));}
				// Project UUID references in PG; never deserialize the full JSON digest
				// manifest again into the peer capture memory budget.
				let rows=tx.query("SELECT p.part_revision_id FROM mutation_attempt m CROSS JOIN LATERAL jsonb_array_elements(m.expected_native_state->'manifest') WITH ORDINALITY requested(part,position) JOIN multipart_part p ON p.upload_id=$1 AND p.part_number=(requested.part->>'number')::int AND p.generation=(requested.part->>'generation')::bigint WHERE m.id=$2 ORDER BY requested.position LIMIT 10001",&[&upload,&attempt]).await?;
				if rows.len()!=count as usize {return Err(StateError::Conflict);}
				chosen=rows.iter().map(|r|r.get::<_,Uuid>(0).as_bytes().to_vec()).collect();
			}
			contract=json!({"operationId":operation,"requestDigest":intent.get::<_,Vec<u8>>(0),"parents":intent.get::<_,Vec<Uuid>>(1),"policy":intent.get::<_,Value>(2),"conditions":expected.as_ref().map(|v|v["targetConditions"].clone())});
	}
	let ownership = tx
		.query_one(
			"SELECT owner_site_id,owner_epoch,dispatch_closed,transfer_id FROM multipart_upload WHERE logical_upload_id=$1",
			&[&upload],
		)
		.await?;
	let epoch: i64 = ownership.get(1);
	let value = MultipartSession {
		owner_site_id: ownership.get::<_, Uuid>(0).as_bytes().to_vec(),
		owner_epoch: epoch as u64,
		dispatch_closed: ownership.get(2),
		transfer_id: ownership.get::<_, Option<Uuid>>(3).map(|id| id.as_bytes().to_vec()).unwrap_or_default(),
		upload_id: upload.as_bytes().to_vec(),
		bucket_id: row.get::<_, Uuid>(0).as_bytes().to_vec(),
		object_key: row.get(1),
		principal_id: row.get::<_, Uuid>(2).as_bytes().to_vec(),
		generation: row.get::<_, i64>(3) as u64,
		state: row.get(4),
		properties: capture::properties(&row.get::<_, Value>(5))?,
		completion_contract_json: capture::bytes(&json!({"policy":row.get::<_,Value>(6),"complete":contract}))?,
		parent_revisions: row.get::<_, Vec<Uuid>>(7).iter().map(|v| v.as_bytes().to_vec()).collect(),
		acknowledged_manifest_revision: row.get::<_, i64>(8).to_be_bytes().to_vec(),
		manifest_counter: row.get::<_, i64>(8) as u64,
		anchor_source_ids: row.get::<_, Vec<Uuid>>(9).iter().map(|v| v.as_bytes().to_vec()).collect(),
		completion_manifest_sha256: row.get::<_, Option<Vec<u8>>>(10).unwrap_or_default(),
		result_revision_id: row.get::<_, Option<Uuid>>(11).map(|v| v.as_bytes().to_vec()).unwrap_or_default(),
		checksum_contract: capture::checksum(row.get(12)),
		completion_contract_version: row.get::<_, i32>(13) as u32,
		created_by_material: row.get::<_, Option<Uuid>>(14).map(|v| v.as_bytes().to_vec()).unwrap_or_default(),
		cleanup_state: row.get(15),
		origin_site_id: row.get::<_, Uuid>(16).as_bytes().to_vec(),
		created_at_us: row.get(17),
		last_activity_at_us: row.get(18),
		completed_part_revision_ids: chosen,
		..Default::default()
	};
	facts::emit(tx, context, "multipart_session", &upload.to_string(), Record::MultipartSession(value), upload).await?;
	for row in tx.query("SELECT source_id,generation::bigint,native_upload_id,config_generation::bigint,credential_generation::bigint,state FROM multipart_source WHERE upload_id=$1 ORDER BY source_id,generation",&[&upload]).await? {
		let source:Uuid=row.get(0);let generation:i64=row.get(1);let native:Option<String>=row.get(2);let mut completion=Value::Null;
		if let Some(operation)=tx.query_one("SELECT completion_operation_id FROM multipart_upload WHERE logical_upload_id=$1",&[&upload]).await?.get::<_,Option<Uuid>>(0)
			&& let Some(receipt)=tx.query_opt("SELECT id,request_phase,verification_state,native_result,expected_native_state-'manifest',config_generation::text,credential_generation::text FROM mutation_attempt WHERE operation_id=$1 AND source_id=$2 AND expected_native_state ? 'clientMultipart' ORDER BY updated_at DESC,id LIMIT 1",&[&operation,&source]).await? {
				completion=json!({"operationId":operation,"attemptId":receipt.get::<_,Uuid>(0),"phase":receipt.get::<_,String>(1),"verification":receipt.get::<_,String>(2),"receipt":receipt.get::<_,Option<Value>>(3),"expected":receipt.get::<_,Value>(4),"configGeneration":receipt.get::<_,String>(5),"credentialGeneration":receipt.get::<_,String>(6)});
		}
		let mut value=MultipartSource {owner_epoch:epoch as u64,upload_id:upload.as_bytes().to_vec(),source_id:source.as_bytes().to_vec(),native_upload_known:native.is_some(),native_upload_id:native.unwrap_or_default(),generation:generation as u64,source_config_generation:row.get::<_,i64>(3) as u64,credential_generation:row.get::<_,i64>(4) as u64,state:row.get(5),completion_state_json:capture::bytes(&completion)?,..Default::default()};
		if let Ok(identity)=source_identity::state(tx,source).await
			&& identity.config_generation==row.get::<_,i64>(3) && identity.credential_generation==row.get::<_,i64>(4) {value.config_identity=identity.config_identity;value.credential_identity=identity.credential_identity;}
		facts::emit(tx,context,"multipart_source",&format!("{upload}:{source}:{generation}"),Record::MultipartSource(value),upload).await?;
	}
	Ok(())
}

pub async fn part_number(tx: &Transaction<'_>, context: Context, upload: Uuid, number: i32) -> Result<()> {
	for row in tx
		.query(
			"SELECT id FROM multipart_part_write WHERE upload_id=$1 AND part_number=$2 ORDER BY generation DESC LIMIT 2",
			&[&upload, &number],
		)
		.await?
	{
		part(tx, context, row.get(0)).await?;
	}
	Ok(())
}
pub async fn part(tx: &Transaction<'_>, context: Context, write: Uuid) -> Result<()> {
	let w=tx.query_one("SELECT w.upload_id,w.part_number,w.generation::bigint,w.session_generation::bigint,w.material_id,w.expected_length::bigint,w.logical_etag,w.md5,w.sha256,w.state,w.authorization_context,w.checksum,COALESCE(p.current,false),(extract(epoch FROM p.accepted_at)*1000000)::bigint FROM multipart_part_write w LEFT JOIN multipart_part p ON p.part_revision_id=w.id WHERE w.id=$1",&[&write]).await?;
	let upload: Uuid = w.get(0);
	let number: i32 = w.get(1);
	let generation: i64 = w.get(2);
	let epoch: i64 = tx
		.query_one("SELECT owner_epoch FROM multipart_upload WHERE logical_upload_id=$1", &[&upload])
		.await?
		.get(0);
	let logical = MultipartPart {
		owner_epoch: epoch as u64,
		upload_id: upload.as_bytes().to_vec(),
		part_number: number as u32,
		generation: generation as u64,
		size_bytes: w.get::<_, i64>(5) as u64,
		logical_etag: w.get::<_, Option<String>>(6).unwrap_or_default(),
		md5: w.get::<_, Option<Vec<u8>>>(7).unwrap_or_default(),
		sha256: w.get::<_, Option<Vec<u8>>>(8).unwrap_or_default(),
		part_revision_id: write.as_bytes().to_vec(),
		material_id: w.get::<_, Uuid>(4).as_bytes().to_vec(),
		authorization_context_json: capture::bytes(&w.get::<_, Option<Value>>(10).ok_or(StateError::Peer("PART_AUTHORIZATION_MISSING"))?)?,
		checksum: capture::checksum(w.get(11)),
		current: w.get(12),
		accepted_at_us: w.get::<_, Option<i64>>(13).unwrap_or(0),
		session_generation: w.get::<_, i64>(3) as u64,
		state: w.get(9),
		..Default::default()
	};
	facts::emit(tx, context, "multipart_part_logical", &write.to_string(), Record::MultipartPart(logical), write).await?;
	for row in tx.query("SELECT n.source_id,n.upload_generation::bigint,n.native_upload_id,n.config_generation::bigint,n.credential_generation::bigint,n.state,n.native_etag,COALESCE((s.native_part_etags->$2::text->>'generation')::bigint=$3 AND s.state='open',false) FROM multipart_part_native n LEFT JOIN multipart_source s ON s.upload_id=$4 AND s.source_id=n.source_id AND s.generation=n.upload_generation WHERE n.write_id=$1 ORDER BY n.source_id",&[&write,&number.to_string(),&generation,&upload]).await? {
		let source:Uuid=row.get(0);
		let mut value=MultipartPart {owner_epoch:epoch as u64,upload_id:upload.as_bytes().to_vec(),part_number:number as u32,generation:generation as u64,size_bytes:w.get::<_,i64>(5) as u64,logical_etag:w.get::<_,Option<String>>(6).unwrap_or_default(),md5:w.get::<_,Option<Vec<u8>>>(7).unwrap_or_default(),sha256:w.get::<_,Option<Vec<u8>>>(8).unwrap_or_default(),source_id:source.as_bytes().to_vec(),native_upload_id:row.get(2),native_part_etag:row.get::<_,Option<String>>(6).unwrap_or_default(),part_revision_id:write.as_bytes().to_vec(),material_id:w.get::<_,Uuid>(4).as_bytes().to_vec(),authorization_context_json:capture::bytes(&w.get::<_,Option<Value>>(10).ok_or(StateError::Peer("PART_AUTHORIZATION_MISSING"))?)?,checksum:capture::checksum(w.get(11)),current:w.get(12),accepted_at_us:w.get::<_,Option<i64>>(13).unwrap_or(0),session_generation:w.get::<_,i64>(3) as u64,state:w.get(9),source_config_generation:row.get::<_,i64>(3) as u64,credential_generation:row.get::<_,i64>(4) as u64,native_state:row.get(5),upload_generation:row.get::<_,i64>(1) as u64,native_mapping_current:row.get(7),..Default::default()};
		if let Ok(identity)=source_identity::state(tx,source).await&& identity.config_generation==row.get::<_,i64>(3) && identity.credential_generation==row.get::<_,i64>(4) {value.config_identity=identity.config_identity;value.credential_identity=identity.credential_identity;}
		facts::emit(tx,context,"multipart_part",&format!("{write}:{source}"),Record::MultipartPart(value),write).await?;
	}
	Ok(())
}
