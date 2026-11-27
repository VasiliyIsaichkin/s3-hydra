//! A durable site/bucket admission barrier, independent of a worker lease.
use super::{
	EventPayload, PolicyBarrier,
	event_payload::Record,
	journal::{self, Context},
};
use crate::state::{Result, StateError};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub async fn hashes(tx: &Transaction<'_>, bucket: Uuid) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
	let mut sources = Sha256::new();
	sources.update(b"s3-hydra-policy-sources-v2\0");
	for row in tx
		.query(
			"SELECT id,source_id FROM bucket_source WHERE bucket_id=$1 AND desired_enabled AND NOT configuration_blocked ORDER BY id",
			&[&bucket],
		)
		.await?
	{
		let source: Uuid = row.get(1);
		let identity = super::source_identity::state(tx, source).await?;
		sources.update(row.get::<_, Uuid>(0).as_bytes());
		sources.update(source.as_bytes());
		sources.update(identity.config_identity);
		sources.update(identity.credential_identity);
	}
	let mut roster = Sha256::new();
	roster.update(b"s3-hydra-roster-v2\0");
	for row in tx.query("SELECT id FROM site WHERE NOT deleted ORDER BY id LIMIT 33", &[]).await? {
		roster.update(row.get::<_, Uuid>(0).as_bytes());
	}
	if let Some(row) = tx
		.query_opt(
			"SELECT jsonb_build_array(site_id,(clock).utc_ms::text,(clock).logical_counter::text,(clock).site_id,(clock).action_id) FROM primary_assignment",
			&[],
		)
		.await?
	{
		roster.update(serde_json::to_vec(&row.get::<_, Value>(0)).map_err(|_| StateError::Configuration)?);
	}
	let desired: Value = tx
		.query_one(
			"SELECT jsonb_build_array(versioning_mode,native_settings) FROM bucket_policy WHERE bucket_id=$1",
			&[&bucket],
		)
		.await?
		.get(0);
	Ok((
		sources.finalize().to_vec(),
		roster.finalize().to_vec(),
		Sha256::digest(serde_json::to_vec(&desired).map_err(|_| StateError::Configuration)?).to_vec(),
	))
}

pub async fn busy(tx: &Transaction<'_>, bucket: Uuid) -> Result<bool> {
	Ok(tx.query_one("SELECT EXISTS(SELECT 1 FROM multipart_upload WHERE bucket_id=$1 AND state NOT IN ('completed','aborted')) OR EXISTS(SELECT 1 FROM operation WHERE bucket_id=$1 AND state IN ('prepared','indeterminate')) OR EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed') OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging')))) OR EXISTS(SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND j.state<>'complete' AND (j.state='leased' OR NOT (j.work_origin='peer_resolution' AND EXISTS(SELECT 1 FROM peer_local_state p WHERE p.enabled AND p.site_id<>p.primary_site_id))) AND (j.state='leased' OR j.kind<>'repair' OR NOT EXISTS(SELECT 1 FROM replica_state s WHERE s.revision_id=j.revision_id AND s.source_id=j.destination_source_id AND s.state='verified'))) OR EXISTS(SELECT 1 FROM native_policy_attempt WHERE bucket_id=$1 AND state IN ('dispatched','unknown'))",&[&bucket]).await?.get(0))
}

async fn emit(tx: &Transaction<'_>, context: Context, mut value: PolicyBarrier) -> Result<()> {
	let action = Uuid::new_v4();
	let clock = super::clock::next(context.site, action, None)?;
	value.clock = Some(clock.clone());
	apply(tx, context, &value).await?;
	journal::append(
		tx,
		context,
		action,
		super::wire::uuid(&value.barrier_id).map_err(|_| StateError::Configuration)?,
		"policy_barrier",
		&EventPayload {
			record: Some(Record::PolicyBarrier(value)),
		},
		&clock,
		None,
	)
	.await
}

async fn value(tx: &Transaction<'_>, id: Uuid, phase: &str) -> Result<PolicyBarrier> {
	let r = tx
		.query_one(
			"SELECT bucket_id,coordinator,policy_revision,source_hash,roster_hash,desired_hash FROM bucket_policy_barrier WHERE id=$1",
			&[&id],
		)
		.await?;
	Ok(PolicyBarrier {
		barrier_id: id.as_bytes().to_vec(),
		bucket_id: r.get::<_, Uuid>(0).as_bytes().to_vec(),
		coordinator_site_id: r.get::<_, Uuid>(1).as_bytes().to_vec(),
		policy_revision: r.get::<_, Uuid>(2).as_bytes().to_vec(),
		source_set_sha256: r.get(3),
		roster_sha256: r.get(4),
		desired_sha256: r.get(5),
		phase: phase.into(),
		..Default::default()
	})
}

pub async fn begin(tx: &Transaction<'_>, context: Context, bucket: Uuid, revision: Uuid) -> Result<Uuid> {
	tx.query_one(
		"SELECT id FROM virtual_bucket WHERE id=$1 AND policy_revision=$2 FOR UPDATE",
		&[&bucket, &revision],
	)
	.await?;
	tx.execute(
		"INSERT INTO policy_revision_seen(bucket_id,revision) VALUES($1,$2) ON CONFLICT DO NOTHING",
		&[&bucket, &revision],
	)
	.await?;
	if let Some(r) = tx
		.query_opt(
			"SELECT s.barrier_id,b.policy_revision FROM bucket_barrier_slot s JOIN bucket_policy_barrier b ON b.id=s.barrier_id WHERE s.bucket_id=$1",
			&[&bucket],
		)
		.await?
	{
		return if r.get::<_, Uuid>(1) == revision {
			Ok(r.get(0))
		} else {
			Err(StateError::Conflict)
		};
	}
	if busy(tx, bucket).await? {
		return Err(StateError::Conflict);
	}
	let id = Uuid::new_v4();
	let (sources, roster, desired) = hashes(tx, bucket).await?;
	emit(
		tx,
		context,
		PolicyBarrier {
			barrier_id: id.as_bytes().to_vec(),
			bucket_id: bucket.as_bytes().to_vec(),
			coordinator_site_id: context.site.as_bytes().to_vec(),
			policy_revision: revision.as_bytes().to_vec(),
			source_set_sha256: sources,
			roster_sha256: roster,
			desired_sha256: desired,
			phase: "prepare".into(),
			..Default::default()
		},
	)
	.await?;
	Ok(id)
}

pub async fn apply(tx: &Transaction<'_>, context: Context, v: &PolicyBarrier) -> Result<()> {
	apply_inner(tx, context, v, false).await
}

async fn apply_inner(tx: &Transaction<'_>, _context: Context, v: &PolicyBarrier, historical: bool) -> Result<()> {
	let parse = |id: &[u8]| super::wire::uuid(id).map_err(|_| StateError::Peer("POLICY_BARRIER_ID"));
	let id = parse(&v.barrier_id)?;
	let bucket = parse(&v.bucket_id)?;
	let coordinator = parse(&v.coordinator_site_id)?;
	let revision = parse(&v.policy_revision)?;
	let author = parse(&v.clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?.site_id)?;
	if [v.source_set_sha256.len(), v.roster_sha256.len(), v.desired_sha256.len()] != [32, 32, 32]
		|| !matches!(v.phase.as_str(), "prepare" | "ready" | "busy" | "release" | "abort")
		|| !matches!(
			v.safe_reason.as_str(),
			"" | "ResourceBusy" | "SourceSetChanged" | "PolicyChanged" | "NativeOutcomeUnknown" | "ApplyBlocked"
		) {
		return Err(StateError::Peer("POLICY_BARRIER_CONTRACT"));
	}
	if !tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM site WHERE id=$1 AND (NOT deleted OR $3::boolean)) AND EXISTS(SELECT 1 FROM site WHERE id=$2 AND (NOT deleted OR $3::boolean))",
			&[&author, &coordinator, &historical],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("POLICY_BARRIER_ROSTER"));
	}
	if matches!(v.phase.as_str(), "prepare" | "release" | "abort") && author != coordinator {
		return Err(StateError::Peer("POLICY_BARRIER_AUTHOR"));
	}
	tx.query_opt("SELECT id FROM virtual_bucket WHERE id=$1 FOR UPDATE", &[&bucket])
		.await?
		.ok_or(StateError::Peer("PENDING_BUCKET"))?;
	if v.phase == "prepare" {
		tx.execute("INSERT INTO bucket_policy_barrier(id,bucket_id,coordinator,policy_revision,source_hash,roster_hash,desired_hash,state) VALUES($1,$2,$3,$4,$5,$6,$7,'preparing') ON CONFLICT DO NOTHING",&[&id,&bucket,&coordinator,&revision,&v.source_set_sha256,&v.roster_sha256,&v.desired_sha256]).await?;
	}
	let same=tx.query_opt("SELECT bucket_id=$2 AND coordinator=$3 AND policy_revision=$4 AND source_hash=$5 AND roster_hash=$6 AND desired_hash=$7,state FROM bucket_policy_barrier WHERE id=$1",&[&id,&bucket,&coordinator,&revision,&v.source_set_sha256,&v.roster_sha256,&v.desired_sha256]).await?.ok_or(StateError::Peer("PENDING_POLICY_BARRIER"))?;
	if !same.get::<_, bool>(0) {
		return Err(StateError::Peer("POLICY_BARRIER_EQUIVOCATION"));
	}
	if matches!(same.get::<_, String>(1).as_str(), "released" | "aborted") {
		return Ok(());
	}
	match v.phase.as_str() {
		"prepare" => {
			if !historical {
				tx.execute(
					"INSERT INTO bucket_barrier_slot(bucket_id,barrier_id) VALUES($1,$2) ON CONFLICT DO NOTHING",
					&[&bucket, &id],
				)
				.await?;
			}
		}
		"ready" | "busy" => {
			tx.execute(
				"INSERT INTO bucket_barrier_ready(barrier_id,site_id,state,reason) VALUES($1,$2,$3,NULLIF($4,'')) ON CONFLICT DO NOTHING",
				&[&id, &author, &v.phase, &v.safe_reason],
			)
			.await?;
			if !historical && all_ready(tx, id).await? {
				tx.execute("UPDATE bucket_policy_barrier SET state='applying' WHERE id=$1", &[&id]).await?;
			}
		}
		"release" | "abort" => {
			tx.execute(
				"UPDATE bucket_policy_barrier SET state=$2,reason=NULLIF($3,'') WHERE id=$1",
				&[&id, &if v.phase == "release" { "released" } else { "aborted" }, &v.safe_reason],
			)
			.await?;
			tx.execute("DELETE FROM bucket_barrier_slot WHERE bucket_id=$1 AND barrier_id=$2", &[&bucket, &id])
				.await?;
			if v.phase == "abort" && !historical {
				tx.execute("UPDATE source_operation SET state='failed',report=report||jsonb_build_object('reason',$2::text,'barrierId',$3::uuid) WHERE bucket_id=$1 AND kind='bucket_policy_apply' AND state='running'",&[&bucket,&v.safe_reason,&id]).await?;
			}
		}
		_ => return Err(StateError::Peer("POLICY_BARRIER_CONTRACT")),
	}
	Ok(())
}

pub async fn apply_historical(tx: &Transaction<'_>, context: Context, v: &PolicyBarrier) -> Result<()> {
	// Replay retains the old descriptor/readiness/terminal history; it neither
	// creates a fresh operational grant nor cancels current local work.
	apply_inner(tx, context, v, true).await
}

async fn all_ready(tx: &Transaction<'_>, id: Uuid) -> Result<bool> {
	Ok(tx.query_one("SELECT NOT EXISTS(SELECT 1 FROM site s WHERE NOT s.deleted AND NOT EXISTS(SELECT 1 FROM bucket_barrier_ready r WHERE r.barrier_id=$1 AND r.site_id=s.id AND r.state='ready'))",&[&id]).await?.get(0))
}

pub async fn ready(tx: &Transaction<'_>, context: Context, id: Uuid) -> Result<()> {
	if tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM bucket_barrier_ready WHERE barrier_id=$1 AND site_id=$2)",
			&[&id, &context.site],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Ok(());
	}
	let mut v = value(tx, id, "ready").await?;
	let bucket = super::wire::uuid(&v.bucket_id).map_err(|_| StateError::Configuration)?;
	let revision = super::wire::uuid(&v.policy_revision).map_err(|_| StateError::Configuration)?;
	tx.query_one("SELECT id FROM virtual_bucket WHERE id=$1 FOR UPDATE", &[&bucket]).await?;
	let current: Uuid = tx.query_one("SELECT policy_revision FROM virtual_bucket WHERE id=$1", &[&bucket]).await?.get(0);
	if current != revision {
		if tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM policy_revision_seen WHERE bucket_id=$1 AND revision=$2)",
				&[&bucket, &revision],
			)
			.await?
			.get::<_, bool>(0)
		{
			v.phase = "busy".into();
			v.safe_reason = "PolicyChanged".into();
			emit(tx, context, v).await?;
		}
		return Ok(());
	}
	let slot = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM bucket_barrier_slot WHERE bucket_id=$1 AND barrier_id=$2)",
			&[&bucket, &id],
		)
		.await?
		.get::<_, bool>(0);
	let (sources, roster, desired) = hashes(tx, bucket).await?;
	let reason = if !slot {
		Some("ResourceBusy")
	} else if v.source_set_sha256 != sources || v.roster_sha256 != roster {
		Some("SourceSetChanged")
	} else if v.desired_sha256 != desired {
		Some("PolicyChanged")
	} else if busy(tx, bucket).await? {
		Some("ResourceBusy")
	} else {
		None
	};
	if let Some(reason) = reason {
		v.phase = "busy".into();
		v.safe_reason = reason.into();
	}
	emit(tx, context, v).await
}

pub async fn can_apply(tx: &Transaction<'_>, bucket: Uuid, revision: Uuid) -> Result<bool> {
	let row=tx.query_opt("SELECT b.id,b.source_hash,b.roster_hash,b.desired_hash FROM bucket_barrier_slot s JOIN bucket_policy_barrier b ON b.id=s.barrier_id WHERE s.bucket_id=$1 AND b.policy_revision=$2 AND b.state='applying'",&[&bucket,&revision]).await?;
	let Some(row) = row else { return Ok(false) };
	let (sources, roster, desired) = hashes(tx, bucket).await?;
	Ok(row.get::<_, Vec<u8>>(1) == sources
		&& row.get::<_, Vec<u8>>(2) == roster
		&& row.get::<_, Vec<u8>>(3) == desired
		&& all_ready(tx, row.get(0)).await?
		&& !busy(tx, bucket).await?)
}

pub async fn pending(pool: &crate::state::database::Pool, context: Context) -> Result<()> {
	let mut db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = db.transaction().await?;
	let rows = tx
		.query(
			"SELECT id,bucket_id,coordinator,policy_revision FROM bucket_policy_barrier WHERE state IN ('preparing','applying') ORDER BY created_at,id LIMIT 16",
			&[],
		)
		.await?;
	for row in rows {
		let id: Uuid = row.get(0);
		let bucket: Uuid = row.get(1);
		let revision: Uuid = row.get(3);
		ready(&tx, context, id).await?;
		if row.get::<_, Uuid>(2) != context.site {
			continue;
		}
		let unknown = tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM native_policy_attempt WHERE bucket_id=$1 AND state IN ('dispatched','unknown'))",
				&[&bucket],
			)
			.await?
			.get::<_, bool>(0);
		if unknown {
			tx.execute(
				"UPDATE bucket_policy_barrier SET reason='NativeOutcomeUnknown' WHERE id=$1 AND reason IS DISTINCT FROM 'NativeOutcomeUnknown'",
				&[&id],
			)
			.await?;
			continue;
		}
		let v = value(&tx, id, "abort").await?;
		let (sources, roster, desired) = hashes(&tx, bucket).await?;
		if sources != v.source_set_sha256 || roster != v.roster_sha256 || desired != v.desired_sha256 {
			let mut v = v;
			v.safe_reason = "SourceSetChanged".into();
			emit(&tx, context, v).await?;
			continue;
		}
		let blocked=tx.query_one("SELECT EXISTS(SELECT 1 FROM bucket_barrier_ready WHERE barrier_id=$1 AND state='busy') OR EXISTS(SELECT 1 FROM native_policy_application WHERE bucket_id=$2 AND desired_revision=$3 AND state='blocked')",&[&id,&bucket,&revision]).await?.get::<_,bool>(0);
		if blocked {
			let mut v = value(&tx, id, "abort").await?;
			v.safe_reason = "ApplyBlocked".into();
			emit(&tx, context, v).await?;
			continue;
		}
		if can_apply(&tx, bucket, revision).await? {
			let applied=tx.query_one("SELECT NOT EXISTS(SELECT 1 FROM bucket_source s WHERE s.bucket_id=$1 AND s.desired_enabled AND NOT EXISTS(SELECT 1 FROM native_policy_application a JOIN bucket_policy_barrier b ON b.id=$2 WHERE a.bucket_id=s.bucket_id AND a.source_id=s.source_id AND a.applied_revision=$3 AND a.state='applied' AND a.actual_checked_at>=b.created_at))",&[&bucket,&id,&revision]).await?.get::<_,bool>(0);
			if applied {
				emit(&tx, context, value(&tx, id, "release").await?).await?;
			}
		}
	}
	crate::state::commit(tx).await
}
