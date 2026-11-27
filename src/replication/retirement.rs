use super::{
	EventPayload, SiteRetirement,
	event_payload::Record,
	journal::{self, Context},
};
use crate::state::{Result, StateError};
use tokio_postgres::Transaction;
use uuid::Uuid;
pub(crate) async fn emit(tx: &Transaction<'_>, context: Context, old: Uuid, new: Uuid, operation: Uuid) -> Result<()> {
	let clock = super::clock::next(context.site, operation, None).map_err(|_| StateError::Configuration)?;
	let value = SiteRetirement {
		retired_site_id: old.as_bytes().to_vec(),
		replacement_site_id: new.as_bytes().to_vec(),
		clock: Some(clock.clone()),
		operation_id: operation.as_bytes().to_vec(),
	};
	apply(tx, &value).await?;
	journal::append(
		tx,
		context,
		Uuid::new_v4(),
		operation,
		"site_retirement",
		&EventPayload {
			record: Some(Record::SiteRetirement(value)),
		},
		&clock,
		None,
	)
	.await
}
pub(crate) async fn apply(tx: &Transaction<'_>, value: &SiteRetirement) -> Result<()> {
	let old = super::wire::uuid(&value.retired_site_id).map_err(|_| StateError::Peer("RETIREMENT_ID"))?;
	let new = super::wire::uuid(&value.replacement_site_id).map_err(|_| StateError::Peer("RETIREMENT_ID"))?;
	let operation = super::wire::uuid(&value.operation_id).map_err(|_| StateError::Peer("RETIREMENT_ID"))?;
	let (utc, counter, producer, action) = super::config::clock_tuple(value.clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?)?;
	if old == new || operation != action {
		return Err(StateError::Peer("RETIREMENT_SCOPE"));
	}
	let site = tx
		.query_opt("SELECT deleted FROM hydra.site WHERE id=$1 FOR UPDATE", &[&old])
		.await?
		.ok_or(StateError::Peer("PENDING_SITE"))?;
	tx.execute("INSERT INTO hydra.site_retirement_event(operation_id,retired_site,replacement_site,producer_site,event_clock) VALUES($1,$2,$3,$4,ROW($5::bigint,$6::bigint,$4,$1)::action_clock) ON CONFLICT DO NOTHING", &[&operation,&old,&new,&producer,&utc,&counter]).await?;
	let same:bool=tx.query_one("SELECT retired_site=$2 AND replacement_site=$3 AND producer_site=$4 AND event_clock=ROW($5::bigint,$6::bigint,$4,$1)::action_clock FROM hydra.site_retirement_event WHERE operation_id=$1", &[&operation,&old,&new,&producer,&utc,&counter]).await?.get(0);
	if !same {
		return Err(StateError::Peer("RETIREMENT_EQUIVOCATION"));
	}
	if !site.get::<_, bool>(0) {
		tx.execute("UPDATE hydra.site SET deleted=true,desired_revision=desired_revision+1 WHERE id=$1", &[&old])
			.await?;
		tx.execute("UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='IDENTITY_RETIRED',gate_revision=gate_revision+1,connector_owner=NULL,connector_until=NULL WHERE remote_site_id=$1", &[&old]).await?;
	}
	Ok(())
}
