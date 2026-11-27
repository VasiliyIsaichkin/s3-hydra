use super::{event_payload::Record, journal::Context, *};
use crate::state::{Result, StateError};
use serde_json::{Value, json};
use tokio_postgres::Transaction;
use uuid::Uuid;

fn id(value: &[u8]) -> Result<Uuid> {
	wire::uuid(value).map_err(|_| StateError::Peer("MULTIPART_ID"))
}
fn optional(value: &[u8]) -> Result<Option<Uuid>> {
	if value.is_empty() { Ok(None) } else { Ok(Some(id(value)?)) }
}
fn integer(value: u64) -> Result<i64> {
	i64::try_from(value).map_err(|_| StateError::Peer("MULTIPART_COUNTER"))
}
fn json_bytes(value: &[u8]) -> Result<Value> {
	serde_json::from_slice(value).map_err(|_| StateError::Peer("MULTIPART_JSON"))
}
fn checksum(value: Option<&LogicalChecksum>, contract: bool) -> Result<Option<Value>> {
	let Some(value) = value else { return Ok(None) };
	let c = json!({"algorithm":value.algorithm,"kind":value.checksum_type});
	let _: crate::objects::checksum::Contract = serde_json::from_value(c.clone()).map_err(|_| StateError::Peer("MULTIPART_CHECKSUM"))?;
	Ok(Some(if contract { c } else { json!({"contract":c,"value":value.value}) }))
}
fn properties(values: &[Property]) -> Result<Value> {
	let mut map = serde_json::Map::new();
	for value in values {
		if map.insert(value.name.clone(), json_bytes(&value.value)?).is_some() {
			return Err(StateError::Peer("MULTIPART_PROPERTIES"));
		}
	}
	let result = Value::Object(map);
	let _: crate::objects::model::Properties = serde_json::from_value(result.clone()).map_err(|_| StateError::Peer("MULTIPART_PROPERTIES"))?;
	Ok(result)
}

pub async fn apply(tx: &Transaction<'_>, context: Context, payload: &EventPayload) -> Result<()> {
	let producer = id(&super::receive::event_clock(payload).ok_or(StateError::Peer("CLOCK_MISSING"))?.site_id)?;
	match payload.record.as_ref().ok_or(StateError::Peer("RECORD_MISSING"))? {
		Record::MultipartSession(v) => {
			let upload = id(&v.upload_id)?;
			let bucket = id(&v.bucket_id)?;
			let principal = id(&v.principal_id)?;
			let origin = id(&v.origin_site_id)?;
			let owner = if v.owner_site_id.is_empty() { origin } else { id(&v.owner_site_id)? };
			if owner != producer {
				return Err(StateError::Peer("MULTIPART_RECORD_OWNER"));
			}
			if !super::multipart_owner::session_allowed(tx, upload, origin, owner, v.owner_epoch, &v.transfer_id).await? {
				return Ok(());
			}
			if !facts::received_for_site(tx, context, producer, "multipart_session", &upload.to_string(), v.fact_revision, payload).await? {
				return Ok(());
			}
			if v.object_key.is_empty()
				|| v.object_key.len() > 1024
				|| !matches!(
					v.state.as_str(),
					"creating" | "open" | "paused" | "completing" | "completed" | "aborting" | "aborted"
				) || !matches!(v.completion_contract_version, 1 | 2)
				|| v.parent_revisions.len() > 64
				|| v.completed_part_revision_ids.len() > 10000
			{
				return Err(StateError::Peer("MULTIPART_SESSION_CONTRACT"));
			}
			let metadata = properties(&v.properties)?;
			let parent = v.parent_revisions.iter().map(|v| id(v)).collect::<Result<Vec<_>>>()?;
			let anchors = v.anchor_source_ids.iter().map(|v| id(v)).collect::<Result<Vec<_>>>()?;
			let material = optional(&v.created_by_material)?;
			let result = optional(&v.result_revision_id)?;
			let digest = (!v.completion_manifest_sha256.is_empty()).then_some(v.completion_manifest_sha256.clone());
			if digest.as_ref().is_some_and(|v| v.len() != 32) {
				return Err(StateError::Peer("MULTIPART_COMPLETE_DIGEST"));
			}
			let contract = json_bytes(&v.completion_contract_json)?;
			if !contract["policy"].is_object() {
				return Err(StateError::Peer("MULTIPART_POLICY"));
			}
			let chosen = v.completed_part_revision_ids.iter().map(|v| id(v)).collect::<Result<Vec<_>>>()?;
			tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,generation,metadata,policy_context,expected_parents,acknowledged_manifest_revision,anchor_sources,completion_manifest_digest,result_revision_id,created_by_material,checksum_contract,completion_contract_version,cleanup_state,origin_site_id,created_at,last_activity_at,peer_completion_context,peer_completed_parts) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,to_timestamp(($19::bigint/1000000)::double precision)+($19::bigint%1000000)*interval '1 microsecond',to_timestamp(($20::bigint/1000000)::double precision)+($20::bigint%1000000)*interval '1 microsecond',$21,$22) ON CONFLICT(logical_upload_id) DO UPDATE SET state=excluded.state,generation=excluded.generation,acknowledged_manifest_revision=excluded.acknowledged_manifest_revision,anchor_sources=excluded.anchor_sources,completion_manifest_digest=excluded.completion_manifest_digest,result_revision_id=excluded.result_revision_id,cleanup_state=excluded.cleanup_state,last_activity_at=excluded.last_activity_at,peer_completion_context=excluded.peer_completion_context,peer_completed_parts=excluded.peer_completed_parts",&[&upload,&bucket,&v.object_key,&principal,&v.state,&integer(v.generation)?,&metadata,&contract["policy"],&parent,&integer(v.manifest_counter)?,&anchors,&digest,&result,&material,&checksum(v.checksum_contract.as_ref(),true)?,&(v.completion_contract_version as i32),&v.cleanup_state,&origin,&v.created_at_us,&v.last_activity_at_us,&contract["complete"],&chosen]).await?;
			tx.execute(
				"UPDATE multipart_upload SET owner_site_id=$2,owner_epoch=$3,dispatch_closed=$4,transfer_id=$5 WHERE logical_upload_id=$1",
				&[
					&upload,
					&owner,
					&if v.owner_epoch == 0 { 1 } else { integer(v.owner_epoch)? },
					&v.dispatch_closed,
					&optional(&v.transfer_id)?,
				],
			)
			.await?;
			Ok(())
		}
		Record::MultipartSource(v) => {
			let upload = id(&v.upload_id)?;
			let source = id(&v.source_id)?;
			let generation = integer(v.generation)?;
			if !super::multipart_owner::accepts(tx, upload, producer, v.owner_epoch).await? {
				return Ok(());
			}
			let identity = format!("{upload}:{source}:{generation}");
			if !facts::received_for_site(tx, context, producer, "multipart_source", &identity, v.fact_revision, payload).await? {
				return Ok(());
			}
			let native = if v.native_upload_known {
				if v.native_upload_id.is_empty() {
					return Err(StateError::Peer("NATIVE_UPLOAD_ID"));
				}
				Some(v.native_upload_id.clone())
			} else {
				if !v.native_upload_id.is_empty() {
					return Err(StateError::Peer("UNKNOWN_UPLOAD_ID"));
				}
				None
			};
			if let Some(row) = tx
				.query_opt(
					"SELECT native_upload_id FROM multipart_source WHERE upload_id=$1 AND source_id=$2 AND generation=$3",
					&[&upload, &source, &generation],
				)
				.await? && row.get::<_, Option<String>>(0).is_some_and(|old| Some(old) != native)
			{
				return Err(StateError::Peer("MULTIPART_NATIVE_ID_CONFLICT"));
			}
			let completion = json_bytes(&v.completion_state_json)?;
			let (config, credential) = super::source_identity::generations(
				tx,
				source,
				v.source_config_generation,
				v.credential_generation,
				&v.config_identity,
				&v.credential_identity,
			)
			.await?
			.ok_or(StateError::Peer("PENDING_SOURCE_GENERATIONS"))?;
			tx.execute("INSERT INTO multipart_source(upload_id,source_id,native_upload_id,native_part_etags,generation,config_generation,credential_generation,state,peer_completion_state) VALUES($1,$2,$3,'{}',$4,$5,$6,$7,$8) ON CONFLICT(upload_id,source_id,generation) DO UPDATE SET native_upload_id=excluded.native_upload_id,state=excluded.state,peer_completion_state=excluded.peer_completion_state,config_generation=excluded.config_generation,credential_generation=excluded.credential_generation",&[&upload,&source,&native,&generation,&config,&credential,&v.state,&completion]).await?;
			rebuild(tx, upload, None).await?;
			Ok(())
		}
		Record::MultipartPart(v) => {
			let upload = id(&v.upload_id)?;
			if !super::multipart_owner::accepts(tx, upload, producer, v.owner_epoch).await? {
				return Ok(());
			}
			let write = id(&v.part_revision_id)?;
			let source = optional(&v.source_id)?;
			let (kind, identity) = source.map_or(("multipart_part_logical", write.to_string()), |source| {
				("multipart_part", format!("{write}:{source}"))
			});
			if !facts::received_for_site(tx, context, producer, kind, &identity, v.fact_revision, payload).await? {
				return Ok(());
			}
			if !(1..=10000).contains(&v.part_number)
				|| v.generation == 0
				|| v.size_bytes > 5368709120
				|| !matches!(v.state.as_str(), "receiving" | "validated" | "accepted" | "failed" | "indeterminate")
			{
				return Err(StateError::Peer("MULTIPART_PART_CONTRACT"));
			}
			let generation = integer(v.generation)?;
			let number = v.part_number as i32;
			if let Some(source) = source {
				if tx.query_opt("SELECT id FROM multipart_part_write WHERE id=$1", &[&write]).await?.is_none() {
					return Err(StateError::Peer("PENDING_MULTIPART_PART"));
				}
				if v.native_upload_id.is_empty() || !matches!(v.native_state.as_str(), "prepared" | "dispatched" | "received" | "rejected" | "indeterminate") {
					return Err(StateError::Peer("MULTIPART_NATIVE_PART"));
				}
				let etag = (!v.native_part_etag.is_empty()).then_some(v.native_part_etag.clone());
				let (config, credential) = super::source_identity::generations(
					tx,
					source,
					v.source_config_generation,
					v.credential_generation,
					&v.config_identity,
					&v.credential_identity,
				)
				.await?
				.ok_or(StateError::Peer("PENDING_SOURCE_GENERATIONS"))?;
				tx.execute("INSERT INTO multipart_part_native(write_id,source_id,upload_generation,native_upload_id,config_generation,credential_generation,state,native_etag,peer_mapping_current) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(write_id,source_id) DO UPDATE SET state=excluded.state,native_etag=excluded.native_etag,peer_mapping_current=excluded.peer_mapping_current,config_generation=excluded.config_generation,credential_generation=excluded.credential_generation",&[&write,&source,&integer(v.upload_generation)?,&v.native_upload_id,&config,&credential,&v.native_state,&etag,&v.native_mapping_current]).await?;
			} else {
				let material = id(&v.material_id)?;
				let auth = json_bytes(&v.authorization_context_json)?;
				let authorization: crate::objects::client_auth::Authorization =
					serde_json::from_value(auth.clone()).map_err(|_| StateError::Peer("MULTIPART_AUTHORIZATION"))?;
				if authorization.material != material || authorization.checks.is_empty() || authorization.checks.len() > 64 {
					return Err(StateError::Peer("MULTIPART_AUTHORIZATION"));
				}
				let md5 = (!v.md5.is_empty()).then_some(v.md5.clone());
				let sha = (!v.sha256.is_empty()).then_some(v.sha256.clone());
				if md5.as_ref().is_some_and(|v| v.len() != 16)
					|| sha.as_ref().is_some_and(|v| v.len() != 32)
					|| v.state == "accepted" && (md5.is_none() || sha.is_none() || v.logical_etag.is_empty())
				{
					return Err(StateError::Peer("MULTIPART_PART_DIGEST"));
				}
				let checksum = checksum(v.checksum.as_ref(), false)?;
				tx.execute("INSERT INTO multipart_part_write(id,upload_id,part_number,generation,session_generation,owner_instance,material_id,expected_length,state,lease_until,logical_etag,md5,sha256,authorization_context,checksum,peer_shadow) VALUES($1,$2,$3,$4,$5,NULL,$6,$7,$8,NULL,$9,$10,$11,$12,$13,true) ON CONFLICT(id) DO UPDATE SET state=excluded.state,logical_etag=excluded.logical_etag,md5=excluded.md5,sha256=excluded.sha256,checksum=excluded.checksum,authorization_context=excluded.authorization_context",&[&write,&upload,&number,&generation,&integer(v.session_generation)?,&material,&integer(v.size_bytes)?,&v.state,&(!v.logical_etag.is_empty()).then_some(v.logical_etag.clone()),&md5,&sha,&auth,&checksum]).await?;
				tx.execute(
					"UPDATE multipart_part_write SET owner_epoch=$2 WHERE id=$1",
					&[&write, &if v.owner_epoch == 0 { 1 } else { integer(v.owner_epoch)? }],
				)
				.await?;
				if v.state == "accepted" {
					if v.current {
						tx.execute(
							"UPDATE multipart_part SET current=false WHERE upload_id=$1 AND part_number=$2 AND generation<$3 AND current",
							&[&upload, &number, &generation],
						)
						.await?;
					}
					tx.execute("INSERT INTO multipart_part(upload_id,part_number,generation,part_revision_id,size,logical_etag,md5,sha256,current,checksum,accepted_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9 AND NOT EXISTS(SELECT 1 FROM multipart_part WHERE upload_id=$1 AND part_number=$2 AND generation>$3 AND current),$10,to_timestamp(($11::bigint/1000000)::double precision)+($11::bigint%1000000)*interval '1 microsecond') ON CONFLICT(upload_id,part_number,generation) DO UPDATE SET current=excluded.current",&[&upload,&number,&generation,&write,&integer(v.size_bytes)?,&v.logical_etag,&md5,&sha,&v.current,&checksum,&v.accepted_at_us]).await?;
				}
			}
			// Native selection is separate from the logical generation. A late fact
			// from one source cannot reactivate a replaced logical part.
			rebuild(tx, upload, Some(number)).await?;
			Ok(())
		}
		_ => Err(StateError::Peer("MULTIPART_RECORD")),
	}
}
async fn rebuild(tx: &Transaction<'_>, upload: Uuid, number: Option<i32>) -> Result<()> {
	if let Some(number) = number {
		tx.execute("UPDATE multipart_source s SET native_part_etags=native_part_etags-$2::text WHERE upload_id=$1 AND NOT EXISTS(SELECT 1 FROM multipart_part p JOIN multipart_part_native n ON n.write_id=p.part_revision_id WHERE p.upload_id=s.upload_id AND p.part_number=$3 AND p.current AND n.source_id=s.source_id AND n.upload_generation=s.generation AND n.native_upload_id=s.native_upload_id AND n.peer_mapping_current AND n.state='received')",&[&upload,&number.to_string(),&number]).await?;
	}
	tx.execute("WITH mappings AS (SELECT n.source_id,n.upload_generation,jsonb_object_agg(p.part_number::text,jsonb_build_object('generation',p.generation,'etag',n.native_etag,'size',p.size,'sha256',(SELECT jsonb_agg(get_byte(p.sha256,i) ORDER BY i) FROM generate_series(0,31) i))) AS patch FROM multipart_part p JOIN multipart_part_native n ON n.write_id=p.part_revision_id JOIN multipart_source s ON s.upload_id=p.upload_id AND s.source_id=n.source_id AND s.generation=n.upload_generation AND s.native_upload_id=n.native_upload_id WHERE p.upload_id=$1 AND ($2::int IS NULL OR p.part_number=$2) AND p.current AND n.peer_mapping_current AND n.state='received' GROUP BY n.source_id,n.upload_generation) UPDATE multipart_source s SET native_part_etags=native_part_etags||m.patch FROM mappings m WHERE s.upload_id=$1 AND s.source_id=m.source_id AND s.generation=m.upload_generation",&[&upload,&number]).await?;
	Ok(())
}
