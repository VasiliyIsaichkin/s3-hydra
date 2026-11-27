use super::{Clock, PrimaryChange, config::clock_tuple};
use crate::state::{Result, StateError};
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;

pub async fn current<C: GenericClient + Sync>(db: &C, fallback: Uuid) -> Result<Uuid> {
	Ok(db
		.query_opt("SELECT site_id FROM primary_assignment WHERE singleton", &[])
		.await?
		.map_or(fallback, |r| r.get(0)))
}

pub async fn clock<C: GenericClient + Sync>(db: &C, fallback: Uuid) -> Result<Clock> {
	let row = db
		.query_opt(
			"SELECT (clock).utc_ms,(clock).logical_counter,(clock).site_id,(clock).action_id FROM primary_assignment WHERE singleton",
			&[],
		)
		.await?;
	Ok(row.map_or(
		Clock {
			utc_ms: 0,
			logical_counter: 0,
			site_id: fallback.as_bytes().to_vec(),
			action_id: fallback.as_bytes().to_vec(),
		},
		|r| Clock {
			utc_ms: r.get(0),
			logical_counter: r.get::<_, i64>(1) as u64,
			site_id: r.get::<_, Uuid>(2).as_bytes().to_vec(),
			action_id: r.get::<_, Uuid>(3).as_bytes().to_vec(),
		},
	))
}

pub async fn apply(tx: &Transaction<'_>, change: &PrimaryChange) -> Result<()> {
	apply_inner(tx, change, false).await
}
pub(crate) async fn apply_historical(tx: &Transaction<'_>, change: &PrimaryChange) -> Result<()> {
	apply_inner(tx, change, true).await
}
async fn apply_inner(tx: &Transaction<'_>, change: &PrimaryChange, historical: bool) -> Result<()> {
	let id = super::wire::uuid(&change.action_id).map_err(|_| StateError::Peer("PRIMARY_ACTION"))?;
	let primary = super::wire::uuid(&change.primary_site_id).map_err(|_| StateError::Peer("PRIMARY_SITE"))?;
	let (utc, counter, site, action) = clock_tuple(change.clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?)?;
	if action != id {
		return Err(StateError::Peer("PRIMARY_ACTION_CLOCK"));
	}
	let row = tx.query_opt("SELECT deleted,EXISTS(SELECT 1 FROM peer_local_state WHERE site_id=$1 AND enabled) OR EXISTS(SELECT 1 FROM peer_state WHERE remote_site_id=$1) FROM site WHERE id=$1", &[&primary]).await?;
	let Some(row) = row else { return Err(StateError::Peer("PRIMARY_ROSTER")) };
	let deleted: bool = row.get(0);
	if !historical && (deleted || !row.get::<_, bool>(1)) {
		return Err(StateError::Peer("PRIMARY_ROSTER"));
	}
	tx.execute(
		"INSERT INTO primary_change_history(action_id,primary_site,event_clock) VALUES($1,$2,ROW($3::bigint,$4::bigint,$5,$1)::action_clock) ON CONFLICT DO NOTHING",
		&[&id, &primary, &utc, &counter, &site],
	)
	.await?;
	let same: bool = tx
		.query_one(
			"SELECT primary_site=$2 AND event_clock=ROW($3::bigint,$4::bigint,$5,$1)::action_clock FROM primary_change_history WHERE action_id=$1",
			&[&id, &primary, &utc, &counter, &site],
		)
		.await?
		.get(0);
	if !same {
		return Err(StateError::Peer("PRIMARY_EQUIVOCATION"));
	}
	if deleted {
		return Ok(());
	}
	if tx.execute("UPDATE primary_assignment SET site_id=$1,clock=ROW($2::bigint,$3::bigint,$4,$5)::action_clock,record_version=record_version+1 WHERE singleton AND clock<ROW($2::bigint,$3::bigint,$4,$5)::action_clock",&[&primary,&utc,&counter,&site,&id]).await?==1 {
		tx.execute("UPDATE peer_local_state SET primary_site_id=$1 WHERE singleton",&[&primary]).await?;
		tx.execute("SELECT pg_notify('hydra_peer_inbox','')",&[]).await?;
	}
	Ok(())
}
