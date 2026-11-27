//! A selection is a durable decision, separate from an object revision.
use super::{
	EventPayload, HeadResolution, PolicyContext, ResolutionReceipt,
	event_payload::Record,
	journal::{self, Context},
};
use crate::state::{Result, StateError};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub async fn policy(tx: &Transaction<'_>, context: Context, bucket: Uuid) -> Result<PolicyContext> {
	let row = tx
		.query_one(
			"SELECT v.policy_revision,p.conflict_mode FROM virtual_bucket v JOIN bucket_policy p ON p.bucket_id=v.id WHERE v.id=$1",
			&[&bucket],
		)
		.await?;
	Ok(PolicyContext {
		policy_revision: row.get::<_, Uuid>(0).as_bytes().to_vec(),
		primary_site_id: super::primary::current(tx, context.primary).await?.as_bytes().to_vec(),
		primary_assignment_clock: Some(super::primary::clock(tx, context.primary).await?),
		conflict_mode: row.get(1),
	})
}

pub fn covered_hash(heads: &[Uuid]) -> Vec<u8> {
	let mut hash = Sha256::new();
	hash.update(b"s3-hydra-covered-v2\0");
	for id in heads {
		hash.update(id.as_bytes());
	}
	hash.finalize().to_vec()
}

pub async fn settled(tx: &Transaction<'_>, bucket: Uuid, key: &[u8], heads: &[Uuid]) -> Result<Option<(Uuid, Uuid)>> {
	Ok(tx.query_opt("SELECT resolution_id,selected_payload_revision FROM head_resolution WHERE bucket_id=$1 AND key_bytes=$2 AND covered_heads=$3 AND settled ORDER BY resolution_id LIMIT 1",&[&bucket,&key,&heads]).await?.map(|r|(r.get(0),r.get(1))))
}

fn identity(bucket: Uuid, key: &[u8], heads: &[Uuid], selected: Uuid, policy: &PolicyContext) -> Result<Uuid> {
	let mut hash = Sha256::new();
	hash.update(b"s3-hydra-resolution-v2\0");
	hash.update(bucket.as_bytes());
	hash.update((key.len() as u32).to_be_bytes());
	hash.update(key);
	hash.update(covered_hash(heads));
	hash.update(policy.encode_to_vec());
	hash.update(selected.as_bytes());
	Uuid::from_slice(&hash.finalize()[..16]).map_err(|_| StateError::Configuration)
}

pub async fn select(tx: &Transaction<'_>, context: Context, bucket: Uuid, key: &[u8], heads: &[Uuid], selected: Uuid) -> Result<Uuid> {
	let policy = policy(tx, context, bucket).await?;
	let policy_bytes = policy.encode_to_vec();
	let covered = covered_hash(heads);
	let id = identity(bucket, key, heads, selected, &policy)?;
	let action = Uuid::new_v4();
	let clock = super::clock::next(context.site, action, None)?;
	tx.execute("INSERT INTO head_resolution(resolution_id,bucket_id,key_bytes,covered_heads,selected_payload_revision,selection_revision,clock,policy_context,receipt_frontiers,policy_bytes,covered_hash) VALUES($1,$2,$3,$4,$5,$1,ROW($6::bigint,$7::bigint,$8,$9)::action_clock,'{}','{}',$10,$11) ON CONFLICT DO NOTHING",&[&id,&bucket,&key,&heads,&selected,&clock.utc_ms,&(clock.logical_counter as i64),&context.site,&action,&policy_bytes,&covered]).await?;
	tx.execute(
		"UPDATE head_resolution SET selection_modified_us=$2 WHERE resolution_id=$1 AND selection_modified_us=0",
		&[&id, &clock.utc_ms.saturating_mul(1000)],
	)
	.await?;
	// Independent apply can receive a proposal before its policy. This exact
	// decision is now selected under the current context and can receive votes.
	// Settled choices are handled before select() and never reopened here.
	tx.execute("UPDATE head_resolution SET superseded=false WHERE resolution_id=$1 AND NOT settled", &[&id])
		.await?;
	let emitted = tx
		.execute(
			"INSERT INTO head_resolution_emission(resolution_id,site_id,kind) VALUES($1,$2,'selection') ON CONFLICT DO NOTHING",
			&[&id, &context.site],
		)
		.await?;
	if emitted == 1 {
		let input_frontier = super::resolution_frontier::snapshot(tx, context).await?;
		super::resolution_frontier::proposal(tx, id, context.site, &input_frontier).await?;
		let value = HeadResolution {
			resolution_id: id.as_bytes().to_vec(),
			bucket_id: bucket.as_bytes().to_vec(),
			object_key: key.to_vec(),
			covered_head_revisions: heads.iter().map(|id| id.as_bytes().to_vec()).collect(),
			selected_revision_id: selected.as_bytes().to_vec(),
			selection_revision_id: id.as_bytes().to_vec(),
			selection_clock: Some(clock.clone()),
			policy: Some(policy),
			input_frontier,
			selection_last_modified_us: tx
				.query_one("SELECT selection_modified_us FROM head_resolution WHERE resolution_id=$1", &[&id])
				.await?
				.get(0),
		};
		journal::append(
			tx,
			context,
			action,
			id,
			"head_resolution",
			&EventPayload {
				record: Some(Record::HeadResolution(value)),
			},
			&clock,
			None,
		)
		.await?;
	}
	tx.execute(
		"UPDATE head_resolution SET superseded=true WHERE bucket_id=$1 AND key_bytes=$2 AND resolution_id<>$3 AND NOT settled",
		&[&bucket, &key, &id],
	)
	.await?;
	emit_receipt(tx, context, id).await?;
	Ok(id)
}

async fn emit_receipt(tx: &Transaction<'_>, context: Context, id: Uuid) -> Result<()> {
	let row = tx
		.query_one("SELECT policy_bytes,covered_hash FROM head_resolution WHERE resolution_id=$1", &[&id])
		.await?;
	let policy = PolicyContext::decode(row.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Peer("RESOLUTION_POLICY"))?;
	let frontier = super::resolution_frontier::bounded_receipt(tx, context, id).await?;
	let canonical = ResolutionReceipt {
		applied_frontier: frontier.clone(),
		..Default::default()
	}
	.encode_to_vec();
	let hash = Sha256::digest(&canonical).to_vec();
	let emitted = tx
		.execute(
			"INSERT INTO head_resolution_emission(resolution_id,site_id,kind,payload_hash) VALUES($1,$2,'receipt',$3) ON CONFLICT(resolution_id,site_id,kind) DO UPDATE SET payload_hash=excluded.payload_hash WHERE head_resolution_emission.payload_hash IS DISTINCT FROM excluded.payload_hash",
			&[&id, &context.site,&hash],
		)
		.await?;
	if emitted == 1 {
		let action = Uuid::new_v4();
		let clock = super::clock::next(context.site, action, None)?;
		let value = ResolutionReceipt {
			resolution_id: id.as_bytes().to_vec(),
			observed_policy: Some(policy),
			covered_set_sha256: row.get(1),
			applied_frontier: frontier.clone(),
			clock: Some(clock.clone()),
			site_id: context.site.as_bytes().to_vec(),
		};
		journal::append(
			tx,
			context,
			action,
			id,
			"resolution_receipt",
			&EventPayload {
				record: Some(Record::ResolutionReceipt(value)),
			},
			&clock,
			None,
		)
		.await?;
	}
	super::resolution_frontier::acknowledge(tx, id, context.site, &frontier).await
}

pub async fn acknowledge(tx: &Transaction<'_>, _context: Context, id: Uuid, site: Uuid) -> Result<()> {
	super::resolution_frontier::acknowledge(tx, id, site, &[]).await
}

pub async fn apply(tx: &Transaction<'_>, context: Context, value: &HeadResolution) -> Result<()> {
	let id = super::wire::uuid(&value.resolution_id).map_err(|_| StateError::Peer("RESOLUTION_ID"))?;
	let bucket = super::wire::uuid(&value.bucket_id).map_err(|_| StateError::Peer("BUCKET_ID"))?;
	let selected = super::wire::uuid(&value.selected_revision_id).map_err(|_| StateError::Peer("REVISION_ID"))?;
	let mut heads = value
		.covered_head_revisions
		.iter()
		.map(|id| super::wire::uuid(id).map_err(|_| StateError::Peer("REVISION_ID")))
		.collect::<Result<Vec<_>>>()?;
	if heads.is_empty()
		|| heads.len() > 64
		|| value.object_key.is_empty()
		|| value.object_key.len() > 1024
		|| value.selection_revision_id != value.resolution_id
	{
		return Err(StateError::Peer("RESOLUTION_SHAPE"));
	}
	if !(0..=253402300799999999).contains(&value.selection_last_modified_us) {
		return Err(StateError::Peer("RESOLUTION_TIME"));
	}
	if !tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM object_revision WHERE id=$1 AND bucket_id=$2 AND key_bytes=$3)",
			&[&selected, &bucket, &value.object_key],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("PENDING_SELECTED_REVISION"));
	}
	heads.sort();
	heads.dedup();
	if heads.len() != value.covered_head_revisions.len() {
		return Err(StateError::Peer("RESOLUTION_DUPLICATE_HEAD"));
	}
	let advertised = value.policy.as_ref().ok_or(StateError::Peer("RESOLUTION_POLICY"))?;
	if identity(bucket, &value.object_key, &heads, selected, advertised)? != id {
		return Err(StateError::Peer("RESOLUTION_IDENTITY"));
	}
	let author = super::wire::uuid(&value.selection_clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?.site_id)
		.map_err(|_| StateError::Peer("RESOLUTION_AUTHOR"))?;
	// A receiver first incorporates all revisions, then independently reduces them.
	super::heads::merge(tx, context, bucket, &value.object_key, &heads).await?;
	let own = tx
		.query_opt(
			"SELECT selected_payload_revision,covered_heads,policy_bytes FROM head_resolution WHERE resolution_id=$1",
			&[&id],
		)
		.await?;
	let Some(own) = own else {
		// A proposal made under another known policy cannot pin current selection.
		// Keep its identity for old receipts; it never receives our settlement vote.
		let p = advertised.encode_to_vec();
		let covered = covered_hash(&heads);
		tx.execute("INSERT INTO head_resolution(resolution_id,bucket_id,key_bytes,covered_heads,selected_payload_revision,selection_revision,policy_context,receipt_frontiers,policy_bytes,covered_hash,superseded) VALUES($1,$2,$3,$4,$5,$1,'{}','{}',$6,$7,true) ON CONFLICT DO NOTHING",&[&id,&bucket,&value.object_key,&heads,&selected,&p,&covered]).await?;
		super::resolution_frontier::proposal(tx, id, author, &value.input_frontier).await?;
		return Ok(());
	};
	if own.get::<_, Uuid>(0) != selected
		|| own.get::<_, Vec<Uuid>>(1) != heads
		|| own.get::<_, Vec<u8>>(2) != value.policy.as_ref().ok_or(StateError::Peer("RESOLUTION_POLICY"))?.encode_to_vec()
	{
		return Err(StateError::Peer("RESOLUTION_CONFLICT"));
	}
	// Authenticated proposals for the same decision merge their timestamp. This
	// converges after exchange even if sites first saw different local heads.
	tx.execute(
		"UPDATE head_resolution SET selection_modified_us=GREATEST(selection_modified_us,$2) WHERE resolution_id=$1",
		&[&id, &value.selection_last_modified_us],
	)
	.await?;
	tx.execute("UPDATE object_head h SET selection_modified_at=GREATEST(h.selection_modified_at,to_timestamp((r.selection_modified_us/1000000)::double precision)+(r.selection_modified_us%1000000)*interval '1 microsecond') FROM head_resolution r WHERE r.resolution_id=$1 AND h.bucket_id=r.bucket_id AND h.key_bytes=r.key_bytes AND h.selection_revision_id=r.resolution_id AND r.selection_modified_us>0",&[&id]).await?;
	super::resolution_frontier::proposal(tx, id, author, &value.input_frontier).await?;
	if tx
		.query_one("SELECT superseded FROM head_resolution WHERE resolution_id=$1", &[&id])
		.await?
		.get::<_, bool>(0)
	{
		return Ok(());
	}
	emit_receipt(tx, context, id).await
}

pub async fn receipt_historical(tx: &Transaction<'_>, context: Context, value: &ResolutionReceipt) -> Result<()> {
	receipt_inner(tx, context, value, true).await
}

pub async fn receipt(tx: &Transaction<'_>, context: Context, value: &ResolutionReceipt) -> Result<()> {
	receipt_inner(tx, context, value, false).await
}

async fn receipt_inner(tx: &Transaction<'_>, _context: Context, value: &ResolutionReceipt, historical: bool) -> Result<()> {
	let id = super::wire::uuid(&value.resolution_id).map_err(|_| StateError::Peer("RESOLUTION_ID"))?;
	let site = super::wire::uuid(&value.site_id).map_err(|_| StateError::Peer("RECEIPT_SITE"))?;
	if value.clock.as_ref().map(|c| c.site_id.as_slice()) != Some(site.as_bytes().as_slice()) {
		return Err(StateError::Peer("RECEIPT_AUTHOR"));
	}
	let row = tx
		.query_opt("SELECT covered_hash,policy_bytes FROM head_resolution WHERE resolution_id=$1", &[&id])
		.await?
		.ok_or(StateError::Peer("PENDING_RESOLUTION"))?;
	if value.covered_set_sha256 != row.get::<_, Vec<u8>>(0)
		|| value.observed_policy.as_ref().ok_or(StateError::Peer("RESOLUTION_POLICY"))?.encode_to_vec() != row.get::<_, Vec<u8>>(1)
	{
		return Err(StateError::Peer("RECEIPT_CONTEXT"));
	}
	if historical {
		super::resolution_frontier::acknowledge_historical(tx, id, site, &value.applied_frontier).await
	} else {
		super::resolution_frontier::acknowledge(tx, id, site, &value.applied_frontier).await
	}
}

/// Metadata work only: bounded indexed pending keys, never an S3 inventory.
pub async fn pending(pool: &crate::state::database::Pool, context: Context) -> Result<()> {
	let mut db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = db.transaction().await?;
	let rows=tx.query("SELECT resolution_id,bucket_id,key_bytes,covered_heads FROM head_resolution WHERE NOT settled AND NOT superseded AND recheck_at<=clock_timestamp() ORDER BY recheck_at,resolution_id LIMIT 16",&[]).await?;
	for row in rows {
		let id: Uuid = row.get(0);
		let bucket: Uuid = row.get(1);
		let key: Vec<u8> = row.get(2);
		let heads: Vec<Uuid> = row.get(3);
		super::heads::merge(&tx, context, bucket, &key, &heads).await?;
		tx.execute(
			"UPDATE head_resolution SET recheck_at=clock_timestamp()+interval '5 seconds' WHERE resolution_id=$1",
			&[&id],
		)
		.await?;
	}
	crate::state::commit(tx).await
}
