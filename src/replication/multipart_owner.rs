//! An ownership grant is explicit. Expired leases never authorize takeover.
use super::{
	EventPayload, MultipartOwnership,
	event_payload::Record,
	journal::{self, Context},
};
use crate::state::{Result, StateError};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;

pub async fn permits<C: GenericClient + Sync>(db: &C, upload: Uuid, allow_closed: bool) -> Result<bool> {
	Ok(db.query_one("SELECT hydra_mpu_owned($1,$2)", &[&upload, &allow_closed]).await?.get(0))
}

pub async fn accepts(tx: &Transaction<'_>, upload: Uuid, producer: Uuid, epoch: u64) -> Result<bool> {
	let row = tx
		.query_opt("SELECT owner_site_id,owner_epoch FROM multipart_upload WHERE logical_upload_id=$1", &[&upload])
		.await?
		.ok_or(StateError::Peer("PENDING_MULTIPART_SESSION"))?;
	let epoch = if epoch == 0 {
		1
	} else {
		i64::try_from(epoch).map_err(|_| StateError::Peer("HANDOFF_EPOCH"))?
	};
	let current: i64 = row.get(1);
	if epoch < current {
		return Ok(false);
	}
	if epoch > current {
		return Err(StateError::Peer("PENDING_OWNERSHIP_SESSION"));
	}
	if row.get::<_, Uuid>(0) != producer {
		return Err(StateError::Peer("HANDOFF_RECORD_OWNER"));
	}
	Ok(true)
}

pub async fn session_allowed(tx: &Transaction<'_>, upload: Uuid, origin: Uuid, owner: Uuid, epoch: u64, transfer: &[u8]) -> Result<bool> {
	let epoch = if epoch == 0 {
		1
	} else {
		i64::try_from(epoch).map_err(|_| StateError::Peer("HANDOFF_EPOCH"))?
	};
	let old = tx
		.query_opt(
			"SELECT origin_site_id,owner_site_id,owner_epoch FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
			&[&upload],
		)
		.await?;
	let Some(old) = old else {
		return if epoch == 1 && owner == origin {
			Ok(true)
		} else {
			Err(StateError::Peer("PENDING_OWNERSHIP_ORIGIN"))
		};
	};
	if old.get::<_, Option<Uuid>>(0).is_some_and(|value| value != origin) {
		return Err(StateError::Peer("MULTIPART_ORIGIN_CONFLICT"));
	}
	let current: i64 = old.get(2);
	if epoch < current {
		return Ok(false);
	}
	if epoch == current {
		return if old.get::<_, Uuid>(1) == owner {
			Ok(true)
		} else {
			Err(StateError::Peer("HANDOFF_RECORD_OWNER"))
		};
	}
	let id = super::wire::uuid(transfer).map_err(|_| StateError::Peer("PENDING_OWNERSHIP_GRANT"))?;
	let valid = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM multipart_handoff WHERE id=$1 AND upload_id=$2 AND owner_epoch=$3 AND to_site=$4 AND state IN ('granted','accepted'))",
			&[&id, &upload, &(epoch - 1), &owner],
		)
		.await?
		.get::<_, bool>(0);
	if epoch != current + 1 || !valid {
		return Err(StateError::Peer("PENDING_OWNERSHIP_GRANT"));
	}
	Ok(true)
}

pub async fn start(tx: &Transaction<'_>, context: Context, upload: Uuid, target: Uuid) -> Result<Uuid> {
	let row = tx
		.query_opt(
			"SELECT owner_site_id,owner_epoch,state FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
			&[&upload],
		)
		.await?
		.ok_or(StateError::Conflict)?;
	if row.get::<_, Uuid>(0) != context.site || target == context.site || !matches!(row.get::<_, String>(2).as_str(), "open" | "paused") {
		return Err(StateError::Conflict);
	}
	if !tx
		.query_one("SELECT EXISTS(SELECT 1 FROM site WHERE id=$1 AND NOT deleted)", &[&target])
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Conflict);
	}
	let epoch: i64 = row.get(1);
	if let Some(old) = tx
		.query_opt(
			"SELECT id,to_site FROM multipart_handoff WHERE upload_id=$1 AND owner_epoch=$2",
			&[&upload, &epoch],
		)
		.await?
	{
		return if old.get::<_, Uuid>(1) == target {
			Ok(old.get(0))
		} else {
			Err(StateError::Conflict)
		};
	}
	let id = Uuid::new_v4();
	tx.execute(
		"INSERT INTO multipart_handoff(id,upload_id,owner_epoch,from_site,to_site,state) VALUES($1,$2,$3,$4,$5,'draining')",
		&[&id, &upload, &epoch, &context.site, &target],
	)
	.await?;
	tx.execute(
		"UPDATE multipart_upload SET dispatch_closed=true,transfer_id=$2 WHERE logical_upload_id=$1",
		&[&upload, &id],
	)
	.await?;
	Ok(id)
}

pub async fn manifest(tx: &Transaction<'_>, upload: Uuid) -> Result<Vec<u8>> {
	let value:Value=tx.query_one("SELECT jsonb_build_array(metadata,policy_context,expected_parents,checksum_contract,completion_contract_version,acknowledged_manifest_revision::text) FROM multipart_upload WHERE logical_upload_id=$1",&[&upload]).await?.get(0);
	let mut hash = Sha256::new();
	hash.update(b"s3-hydra-mpu-handoff-v2\0");
	hash.update(serde_json::to_vec(&value).map_err(|_| StateError::Configuration)?);
	let mut after = 0i32;
	loop {
		let rows=tx.query("SELECT p.part_number,jsonb_build_array(p.part_number,p.generation::text,p.part_revision_id,p.size::text,p.logical_etag,encode(p.md5,'hex'),encode(p.sha256,'hex'),p.checksum,w.authorization_context) FROM multipart_part p JOIN multipart_part_write w ON w.id=p.part_revision_id WHERE p.upload_id=$1 AND p.current AND p.part_number>$2 ORDER BY p.part_number LIMIT 128",&[&upload,&after]).await?;
		if rows.is_empty() {
			break;
		}
		for row in rows {
			after = row.get(0);
			let value: Value = row.get(1);
			let bytes = serde_json::to_vec(&value).map_err(|_| StateError::Configuration)?;
			hash.update((bytes.len() as u32).to_be_bytes());
			hash.update(bytes);
		}
	}
	let sources=tx.query("SELECT jsonb_build_array(source_id,generation::text,native_upload_id,state,native_part_etags) FROM multipart_source WHERE upload_id=$1 ORDER BY source_id,generation LIMIT 33",&[&upload]).await?;
	if sources.len() > 32 {
		return Err(StateError::Peer("HANDOFF_SOURCE_LIMIT"));
	}
	for row in sources {
		let value: Value = row.get(0);
		let bytes = serde_json::to_vec(&value).map_err(|_| StateError::Configuration)?;
		hash.update((bytes.len() as u32).to_be_bytes());
		hash.update(bytes);
	}
	Ok(hash.finalize().to_vec())
}

pub async fn grant(tx: &Transaction<'_>, context: Context, id: Uuid) -> Result<Option<MultipartOwnership>> {
	let row=tx.query_opt("SELECT h.upload_id,h.owner_epoch,h.from_site,h.to_site,u.acknowledged_manifest_revision,u.anchor_sources FROM multipart_handoff h JOIN multipart_upload u ON u.logical_upload_id=h.upload_id WHERE h.id=$1 AND h.state='draining' AND u.owner_site_id=h.from_site AND u.owner_epoch=h.owner_epoch AND u.dispatch_closed FOR UPDATE OF u,h",&[&id]).await?;
	let Some(row) = row else { return Ok(None) };
	if row.get::<_, Uuid>(2) != context.site {
		return Ok(None);
	}
	let upload: Uuid = row.get(0);
	let epoch: i64 = row.get(1);
	if epoch == i64::MAX {
		return Err(StateError::Conflict);
	}
	let busy=tx.query_one("SELECT EXISTS(SELECT 1 FROM multipart_source WHERE upload_id=$1 AND state NOT IN ('open','completed','aborted','rejected')) OR EXISTS(SELECT 1 FROM multipart_part_write w WHERE w.upload_id=$1 AND (w.state IN ('receiving','validated','indeterminate') OR EXISTS(SELECT 1 FROM multipart_part_native n WHERE n.write_id=w.id AND n.state IN ('prepared','dispatched','indeterminate')))) OR EXISTS(SELECT 1 FROM mutation_attempt m JOIN multipart_upload u ON u.completion_operation_id=m.operation_id WHERE u.logical_upload_id=$1 AND m.request_phase NOT IN ('completed','rejected','aborted'))",&[&upload]).await?.get::<_,bool>(0);
	if busy || row.get::<_, Vec<Uuid>>(5).is_empty() {
		tx.execute(
			"UPDATE multipart_handoff SET reason=$2,updated_at=clock_timestamp() WHERE id=$1",
			&[&id, &if busy { "NativeOutcomePending" } else { "NoCompleteAnchor" }],
		)
		.await?;
		return Ok(None);
	}
	let digest = manifest(tx, upload).await?;
	let action = Uuid::new_v4();
	let clock = super::clock::next(context.site, action, None)?;
	let value = MultipartOwnership {
		transfer_id: id.as_bytes().to_vec(),
		upload_id: upload.as_bytes().to_vec(),
		from_site_id: context.site.as_bytes().to_vec(),
		to_site_id: row.get::<_, Uuid>(3).as_bytes().to_vec(),
		owner_epoch: epoch as u64,
		state: "granted".into(),
		manifest_sha256: digest.clone(),
		manifest_counter: row.get::<_, i64>(4) as u64,
		clock: Some(clock.clone()),
	};
	tx.execute(
		"UPDATE multipart_handoff SET state='granted',manifest_hash=$2,manifest_counter=$3,reason=NULL,updated_at=clock_timestamp() WHERE id=$1",
		&[&id, &digest, &row.get::<_, i64>(4)],
	)
	.await?;
	// Final session state and this grant share a commit; accepted part facts were
	// captured in their original transactions. The receiver checks the full digest.
	super::capture_multipart::session(tx, context, upload).await?;
	journal::append(
		tx,
		context,
		action,
		id,
		"multipart_ownership",
		&EventPayload {
			record: Some(Record::MultipartOwnership(value.clone())),
		},
		&clock,
		None,
	)
	.await?;
	Ok(Some(value))
}

pub async fn apply(tx: &Transaction<'_>, _context: Context, value: &MultipartOwnership) -> Result<()> {
	let parse = |v: &[u8]| super::wire::uuid(v).map_err(|_| StateError::Peer("HANDOFF_ID"));
	let id = parse(&value.transfer_id)?;
	let upload = parse(&value.upload_id)?;
	let from = parse(&value.from_site_id)?;
	let to = parse(&value.to_site_id)?;
	let author = parse(&value.clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?.site_id)?;
	let epoch = i64::try_from(value.owner_epoch)
		.ok()
		.filter(|v| *v > 0 && *v < i64::MAX)
		.ok_or(StateError::Peer("HANDOFF_EPOCH"))?;
	let counter = i64::try_from(value.manifest_counter).map_err(|_| StateError::Peer("HANDOFF_COUNTER"))?;
	if from == to
		|| value.manifest_sha256.len() != 32
		|| !matches!(value.state.as_str(), "granted" | "accepted")
		|| author != if value.state == "granted" { from } else { to }
	{
		return Err(StateError::Peer("HANDOFF_CONTRACT"));
	}
	let row = tx
		.query_opt(
			"SELECT owner_site_id,owner_epoch FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
			&[&upload],
		)
		.await?
		.ok_or(StateError::Peer("PENDING_MULTIPART_SESSION"))?;
	if let Some(old) = tx
		.query_opt(
			"SELECT upload_id,owner_epoch,from_site,to_site,manifest_hash FROM multipart_handoff WHERE id=$1",
			&[&id],
		)
		.await?
	{
		if old.get::<_, Uuid>(0) != upload
			|| old.get::<_, i64>(1) != epoch
			|| old.get::<_, Uuid>(2) != from
			|| old.get::<_, Uuid>(3) != to
			|| old.get::<_, Option<Vec<u8>>>(4).is_some_and(|v| v != value.manifest_sha256)
		{
			return Err(StateError::Peer("HANDOFF_EQUIVOCATION"));
		}
	} else if value.state == "accepted" {
		return Err(StateError::Peer("PENDING_OWNERSHIP_GRANT"));
	} else {
		if row.get::<_, Uuid>(0) != from || row.get::<_, i64>(1) != epoch {
			return Err(StateError::Peer("HANDOFF_OWNER_CONFLICT"));
		}
		tx.execute(
			"INSERT INTO multipart_handoff(id,upload_id,owner_epoch,from_site,to_site,state,manifest_hash,manifest_counter) VALUES($1,$2,$3,$4,$5,'granted',$6,$7)",
			&[&id, &upload, &epoch, &from, &to, &value.manifest_sha256, &counter],
		)
		.await?;
	}
	if value.state == "granted" {
		tx.execute(
			"UPDATE multipart_upload SET dispatch_closed=true,transfer_id=$2 WHERE logical_upload_id=$1 AND owner_epoch=$3 AND owner_site_id=$4",
			&[&upload, &id, &epoch, &from],
		)
		.await?;
	} else {
		tx.execute("UPDATE multipart_upload SET owner_site_id=$2,owner_epoch=$3,dispatch_closed=false,transfer_id=$4 WHERE logical_upload_id=$1 AND (owner_epoch=$5 AND owner_site_id=$6 OR owner_epoch=$3 AND owner_site_id=$2)",&[&upload,&to,&(epoch+1),&id,&epoch,&from]).await?;
		tx.execute(
			"UPDATE multipart_handoff SET state='accepted',reason=NULL,updated_at=clock_timestamp() WHERE id=$1",
			&[&id],
		)
		.await?;
		tx.execute(
			"UPDATE source_operation SET state='succeeded',report=report||'{\"cleanup\":\"clean\"}'::jsonb WHERE id=$1 AND kind='multipart_handoff'",
			&[&id],
		)
		.await?;
	}
	Ok(())
}

pub async fn accept(tx: &Transaction<'_>, context: Context, id: Uuid, instance: Uuid, token: i64) -> Result<()> {
	let row=tx.query_opt("SELECT h.upload_id,h.owner_epoch,h.from_site,h.to_site,h.manifest_hash,h.manifest_counter FROM multipart_handoff h JOIN multipart_upload u ON u.logical_upload_id=h.upload_id WHERE h.id=$1 AND h.state='granted' AND h.to_site=$2 AND h.verify_owner=$3 AND h.verify_token=$4 AND h.verify_until>clock_timestamp() AND u.owner_site_id=h.from_site AND u.owner_epoch=h.owner_epoch AND u.dispatch_closed FOR UPDATE OF u,h",&[&id,&context.site,&instance,&token]).await?.ok_or(StateError::StaleLease)?;
	let upload: Uuid = row.get(0);
	let epoch: i64 = row.get(1);
	let expected: Vec<u8> = row.get(4);
	if manifest(tx, upload).await? != expected {
		return Err(StateError::Peer("PENDING_HANDOFF_MANIFEST"));
	}
	let action = Uuid::new_v4();
	let clock = super::clock::next(context.site, action, None)?;
	let value = MultipartOwnership {
		transfer_id: id.as_bytes().to_vec(),
		upload_id: upload.as_bytes().to_vec(),
		from_site_id: row.get::<_, Uuid>(2).as_bytes().to_vec(),
		to_site_id: context.site.as_bytes().to_vec(),
		owner_epoch: epoch as u64,
		state: "accepted".into(),
		manifest_sha256: expected,
		manifest_counter: row.get::<_, i64>(5) as u64,
		clock: Some(clock.clone()),
	};
	apply(tx, context, &value).await?;
	journal::append(
		tx,
		context,
		action,
		id,
		"multipart_ownership",
		&EventPayload {
			record: Some(Record::MultipartOwnership(value)),
		},
		&clock,
		None,
	)
	.await?;
	super::capture_multipart::session(tx, context, upload).await?;
	Ok(())
}
